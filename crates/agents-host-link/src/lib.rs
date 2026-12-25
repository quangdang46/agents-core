//! Physical host link (issue #3): one WebSocket
//! connection per enabled registration, hello/auth with the stored
//! credential, capability + pinned-identity checks, and forwarded
//! dotted RPCs with request-id correlation.
//!
//! Authority is intersected before forwarding: the caller session
//! must hold the permission the forwarded RPC requires (allowlist
//! below) and the link principal's grants reported by the
//! destination in `server_info` must also contain it, so the
//! effective grant is caller \u2229 link. The destination still
//! enforces its own principal grants on arrival; the local check
//! fails closed without sending a frame the destination would
//! refuse, and it is the grant half of multiplexed virtual
//! sessions (docs/connected-hosts.md), including destination-side
//! channel admission. A routed call
//! cannot select a second hop: `host.*` RPCs are not forwardable.
//! Transient connect failures retry with capped exponential backoff;
//! authentication, self, and changed-identity failures do not retry
//! (they stay in error until the registration changes). A keepalive
//! ping runs on the physical link; a link with no inbound frame
//! inside the keepalive timeout is dropped, pending calls fail with
//! outcome unknown, and the next call reconnects. SSH targets spawn
//! a fresh OpenSSH process per physical link (`ssh -W` stdio
//! forwarding to the destination daemon port, argv built by the
//! contract-tested kernel helpers; BatchMode, so no password prompt
//! can hang the link) and run the same WebSocket hello over the
//! pipe. When the destination advertises `hostMultiplexing`,
//! forwarded calls ride a virtual-session channel envelope scoped
//! to the effective grant set; older destinations get plain frames.
//! Relay is a later slice.
//!
//! This manager lives in its own crate below the daemon so both the
//! daemon RPC layer and the MCP adapter (`serverId` routing) share
//! one physical link per registration.

use agents_core::{HostRegistration, HostRegistry};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, Mutex};
use tokio_tungstenite::tungstenite::Message;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Deadline for a forwarded RPC whose destination handler answers
/// promptly. Long RPCs (see [`call_timeout`]) are exempt: their
/// response legitimately waits for a turn to settle or for
/// workspace archive/restore work, which routinely takes longer
/// than this.
const CALL_TIMEOUT: Duration = Duration::from_secs(30);

/// Per-RPC response deadline for a forwarded call. `None` for the
/// long RPCs — `agent.run`, `agent.queue.promote`, and
/// `agent.provider.switch` answer when the dispatched turn settles,
/// `agent.fork` and `agent.timeline.rewind` may first have to
/// interrupt/settle a running turn, `workspace.archive`,
/// `workspace.unarchive`, and `workspace.recovery.restore` cascade
/// into agent teardown, git worktree removal/recreation, and
/// native unarchive hooks, and `workspace.create` may cut a
/// native or plugin-managed worktree (the CLI already allows
/// these 600s routed to a local daemon) — so a fixed 30s deadline
/// would report `outcome unknown` for a call that is still
/// healthily in flight and invite a duplicate retry.
/// `workspace.git.status` is exempt for the same reason at a
/// smaller scale: the destination runs several git subprocesses
/// (each bounded at 30s there) and the CLI allows the routed
/// call 60s, so a 30s link deadline cut off healthy snapshots
/// of large repositories; the caller's own deadline bounds it.
/// `workspace.script.run` answers when the script settles
/// under its own 120s destination bound, so a 30s link
/// deadline would report outcome unknown for a healthy run
/// and invite a duplicate execution on retry.
/// `provider.list` catalog probes run under the destination's
/// catalog-refresh timeout (120s by default), so it is exempt
/// for the same reason.
/// The destination's other long RPCs are exempt too:
/// `agent.list`, `workspace.list`, and
/// `workspace.labels.list` refresh external state there
/// (merging records a secondary process created, changed, or
/// deleted, with `workspace.list` also deriving `forgeWeb`
/// per workspace), and `agent.create`, `agent.archive`, and
/// `agent.delete` do provider/process/filesystem startup or
/// teardown work and can queue behind an agent's operation
/// lock — all of which can run past 30s on a large or busy
/// destination, where a timeout would invite a duplicate
/// create/archive/delete retry. (`workspace.labels.list` is
/// not forwardable today; the exemption keeps this table
/// aligned with the destination long-RPC set if it becomes
/// forwardable.)
/// The remaining forwardable destination long RPCs are
/// exempt on the same alignment: the schedule mutations
/// (`schedule.create`/`update`/`pause`/`resume`/`delete`)
/// and `agent.detach` / `agent.attention.acknowledge` wait
/// on a cross-process flock at the destination,
/// `agent.mode.set` / `agent.model.set` apply to the
/// provider and persist the record, `agent.skills.get_status`
/// queues behind skills convergence work there, and
/// `plugin.list` / `plugin.logs` queue behind plugin
/// process state — on a busy destination that queueing can
/// stack past 30s, and a timeout would invite a duplicate
/// schedule create or a re-applied setting. The daemon
/// drift-tests this table against its long-RPC set over
/// every forwardable RPC ([`FORWARDED_RPC_PERMISSIONS`]),
/// so a forwardable RPC cannot silently gain or lose the
/// exemption when either side changes.
/// Those calls are bounded by the link instead: the keepalive
/// reader declares the link dead after `keepalive_timeout`
/// without an inbound frame (pongs count, so a live destination
/// with a long turn keeps answering), drops it, and fails every
/// pending call with outcome unknown; the writer deadline and
/// explicit invalidation bound the rest. Every other forwarded
/// RPC keeps the 30s deadline.
pub const NO_CALL_DEADLINE_RPCS: &[&str] = &[
    "agent.run",
    "agent.queue.promote",
    "agent.provider.switch",
    "agent.fork",
    "agent.timeline.rewind",
    "workspace.archive",
    "workspace.unarchive",
    "workspace.recovery.restore",
    "workspace.create",
    "workspace.git.status",
    "workspace.script.run",
    "provider.list",
    "agent.list",
    "workspace.list",
    "workspace.labels.list",
    "agent.archive",
    "agent.delete",
    "agent.create",
    // Flock-bound schedule mutations (`schedule.list` is a
    // prompt read and keeps the deadline).
    "schedule.create",
    "schedule.update",
    "schedule.pause",
    "schedule.resume",
    "schedule.delete",
    // Record-flock / provider-apply agent settings.
    "agent.detach",
    "agent.attention.acknowledge",
    "agent.mode.set",
    "agent.model.set",
    // Queue behind destination skills convergence / plugin
    // process state (the `agent.skills.*` / `plugin.*`
    // long-RPC classes there).
    "agent.skills.get_status",
    "plugin.list",
    "plugin.logs",
];

fn call_timeout(rpc: &str, prompt_deadline: Duration) -> Option<Duration> {
    if NO_CALL_DEADLINE_RPCS.contains(&rpc) {
        None
    } else {
        Some(prompt_deadline)
    }
}
/// Bounded outbound queue per link: a stalled destination must
/// fail calls fast instead of buffering frames without bound.
const MAX_QUEUED_FRAMES: usize = 64;
/// Bounded in-flight forwarded calls per link.
const MAX_PENDING_CALLS: usize = 256;
/// Writer deadline for one frame to a stalled destination.
const WRITE_TIMEOUT: Duration = Duration::from_secs(30);
/// Inbound flood bounds: before `server_info` a destination
/// may send only a handful of small frames; after hello,
/// unsolicited text (no pending request matches) is budgeted
/// per minute window. Correlated replies are exempt from that
/// window but every text frame — solicited or not — charges
/// its estimated parse expansion to the shared parse budget
/// before parsing (see [`charge_host_frame_parse`]): the
/// unsolicited window alone left a solicited 100 MiB
/// number-dense reply expanding past 1 GiB uncharged, times
/// every link reader. The parse guard alone still released
/// at handoff to the waiter, so solicited reply trees could
/// pile up retained past it (100 MiB frame x 256 pending);
/// they now charge the retained-reply budget below, held
/// until the consumer drops the reply.
const MAX_PRE_HELLO_FRAMES: u32 = 16;
const MAX_PRE_HELLO_BYTES: usize = 1024 * 1024;
const MAX_UNSOLICITED_BYTES_PER_MIN: usize = 16 * 1024 * 1024;

/// Charge one inbound text frame's parse expansion against
/// `budget` before parsing it. `None` = refused; the reader
/// drops the link (pending calls fail outcome-unknown, the
/// next call reconnects) rather than parse unbounded.
fn charge_host_frame_parse(
    budget: &Arc<agents_core::parse_budget::ParseBudget>,
    text: &str,
) -> Option<agents_core::parse_budget::ParseGuard> {
    budget.try_acquire_json(text.as_bytes())
}

/// Retained solicited-reply budget, per link. Aligned with
/// the existing per-link outbound transport budget
/// (`HostTransportBudget`, 256 MiB): a link may retain as
/// much reply tree as it may queue outbound. One maximum
/// 100 MiB string-heavy frame (a full timeline page is the
/// legit large reply; `agent.logs` pages cap at 1000
/// entries, so its tree tracks its raw size) charges
/// ~100 MiB of tree and fits with >2x headroom, as do two
/// concurrent maximum frames; the 256-pending pile-up past
/// that is refused per call instead of retained.
pub const MAX_RETAINED_REPLY_BYTES_PER_LINK: usize =
    agents_host::host_transport_budget::DEFAULT_HOST_TRANSPORT_BUDGET_LIMIT as usize;
/// Retained solicited-reply budget across every link in
/// the process. Aligned with the shared parse budget
/// (512 MiB): retained reply trees in total are bounded by
/// the same total the process already budgets for parse
/// expansion, and per-link caps alone would scale with
/// registration count. Two links can each hold their full
/// per-link budget; a third link's large replies refuse
/// until retained replies are consumed.
pub const MAX_RETAINED_REPLY_BYTES_GLOBAL: usize =
    agents_core::parse_budget::MAX_SHARED_PARSE_BYTES;

/// Byte account for retained replies. Reuses the parse
/// budget's try-acquire RAII account; the charge is the
/// estimated retained tree (see [`retained_reply_charge`]),
/// not parse expansion.
type RetainedReplyBudget = agents_core::parse_budget::ParseBudget;

/// Process-wide retained-reply account shared by every
/// manager/link in the process (daemon and embedded MCP
/// managers alike), like the shared parse budget.
fn shared_retained_reply_budget() -> Arc<RetainedReplyBudget> {
    static SHARED: std::sync::OnceLock<Arc<RetainedReplyBudget>> = std::sync::OnceLock::new();
    SHARED
        .get_or_init(|| RetainedReplyBudget::new(MAX_RETAINED_REPLY_BYTES_GLOBAL))
        .clone()
}

/// Estimated retained tree bytes of one solicited reply:
/// the parse charge (raw text + estimated `Value` tree)
/// minus the raw text, which drops at handoff. Charging
/// raw length instead would let number/object-dense trees
/// retain many times their charge; charging the full parse
/// charge would double-count text nobody retains and halve
/// the concurrent legit replies the budgets above admit.
fn retained_reply_charge(parse_charge: usize, text_len: usize) -> usize {
    parse_charge.saturating_sub(text_len).max(1)
}

/// RAII retained-reply charge against the per-link and
/// global budgets. Held by [`HostReply`] until the
/// consumer has consumed (serialized / normalized /
/// observed) and dropped it; dropping releases both
/// accounts on every path — waiter timeout/abort (the
/// oneshot payload drops), consumer drop, link close.
#[derive(Debug)]
pub struct RetainedReplyGuard {
    per_link: agents_core::parse_budget::ParseGuard,
    _global: agents_core::parse_budget::ParseGuard,
}

impl RetainedReplyGuard {
    /// Bytes charged against each budget for this reply.
    pub fn charged_bytes(&self) -> usize {
        self.per_link.charged_bytes()
    }
}

/// Charge one solicited reply against the per-link budget
/// first (local fairness), then the global budget. `None`
/// = refused; a per-link charge taken before a global
/// refusal releases as it drops. Try-acquire only: the
/// reader never queues a retained tree behind the budget.
fn try_retain_reply(
    per_link: &Arc<RetainedReplyBudget>,
    global: &Arc<RetainedReplyBudget>,
    charge: usize,
) -> Option<RetainedReplyGuard> {
    let per_link = per_link.try_acquire(charge)?;
    let global = global.try_acquire(charge)?;
    Some(RetainedReplyGuard {
        per_link,
        _global: global,
    })
}

/// One solicited reply payload plus its retained-byte
/// charge. Derefs to the payload for inspection; consumers
/// that move the payload onward use
/// [`HostReply::into_parts`] and hold the guard until the
/// payload has been consumed (the daemon holds it across
/// serialize+queue, MCP across normalize), so the budget
/// is released when the retained tree actually drops, not
/// at reader handoff.
#[derive(Debug)]
pub struct HostReply {
    value: Value,
    retained: RetainedReplyGuard,
}

impl HostReply {
    pub fn value(&self) -> &Value {
        &self.value
    }

    /// Split into payload and its retained charge. Hold
    /// the guard until the payload is consumed/dropped;
    /// dropping it early re-opens the uncharged-retention
    /// hole this type exists to close.
    pub fn into_parts(self) -> (Value, RetainedReplyGuard) {
        (self.value, self.retained)
    }
}

impl std::ops::Deref for HostReply {
    type Target = Value;

    fn deref(&self) -> &Value {
        &self.value
    }
}

/// Move the `payload` out of a correlated reply (unwrapping a
/// session envelope by value) instead of cloning it: a
/// maximum-size reply otherwise retained the raw text, the
/// parsed tree, and a second payload tree at once. Missing /
/// non-object payloads yield `Null`, as indexing did.
fn take_reply_payload(value: Value) -> Value {
    let inner = match value {
        Value::Object(mut map)
            if map.get("type").and_then(Value::as_str) == Some("session")
                && map.contains_key("message") =>
        {
            map.remove("message").unwrap_or(Value::Null)
        }
        other => other,
    };
    match inner {
        Value::Object(mut map) => map.remove("payload").unwrap_or(Value::Null),
        _ => Value::Null,
    }
}

#[derive(Default)]
struct UnsolicitedWindow {
    window_start: Option<std::time::Instant>,
    bytes: usize,
}

impl UnsolicitedWindow {
    /// Charge one unsolicited frame; false = budget exceeded,
    /// close the link.
    fn charge(&mut self, bytes: usize, now: std::time::Instant) -> bool {
        let start = *self.window_start.get_or_insert(now);
        if now.saturating_duration_since(start) >= Duration::from_secs(60) {
            self.window_start = Some(now);
            self.bytes = 0;
        }
        self.bytes = self.bytes.saturating_add(bytes);
        self.bytes <= MAX_UNSOLICITED_BYTES_PER_MIN
    }
}
/// Caps on destination-reported strings retained or echoed in
/// errors: `server_info` and rpc_error frames are destination
/// input under the 100 MiB frame limit, so an unbounded
/// permissions list / error message would be retained on the
/// link and cloned into every probe/error for its lifetime.
const MAX_DESTINATION_PERMISSIONS: usize = 64;
const MAX_DESTINATION_PERMISSION_BYTES: usize = 128;
const MAX_DESTINATION_SERVER_ID_BYTES: usize = 256;
const MAX_DESTINATION_ERROR_CODE_BYTES: usize = 128;
const MAX_DESTINATION_ERROR_MESSAGE_BYTES: usize = 2048;

/// Bound one destination-reported string for retention/echo:
/// control characters become spaces (log safety) and the result
/// is truncated on a char boundary with a marker.
fn bounded_destination_string(value: &str, max_bytes: usize) -> String {
    const MARKER: &str = "[truncated]";
    let mut out = String::with_capacity(value.len().min(max_bytes));
    for ch in value.chars() {
        let ch = if ch.is_control() { ' ' } else { ch };
        if out.len() + ch.len_utf8() > max_bytes {
            let keep = max_bytes.saturating_sub(MARKER.len());
            while out.len() > keep {
                out.pop();
            }
            out.push_str(MARKER);
            return out;
        }
        out.push(ch);
    }
    out
}

/// Destination link grants from `server_info.permissions`,
/// bounded and deduped. Unknown (future) permission names are
/// kept within the caps; they simply never intersect a caller
/// grant this build knows.
fn bounded_destination_permissions(info: &Value) -> Vec<String> {
    let mut permissions: Vec<String> = Vec::new();
    if let Some(items) = info["permissions"].as_array() {
        // Scan a bounded prefix: entries past it cannot be
        // retained anyway.
        for item in items.iter().take(MAX_DESTINATION_PERMISSIONS * 16) {
            let Some(permission) = item.as_str() else {
                continue;
            };
            if permission.is_empty()
                || permission.len() > MAX_DESTINATION_PERMISSION_BYTES
                || permission.chars().any(|c| c.is_control())
                || permissions.iter().any(|p| p == permission)
            {
                continue;
            }
            permissions.push(permission.to_string());
            if permissions.len() >= MAX_DESTINATION_PERMISSIONS {
                break;
            }
        }
    }
    permissions
}

/// Same explicit limits as the daemon side: the settled 100 MiB
/// message contract instead of tungstenite's 64/16 MiB defaults,
/// which would kill valid routed responses at the client.
fn websocket_config() -> tokio_tungstenite::tungstenite::protocol::WebSocketConfig {
    tokio_tungstenite::tungstenite::protocol::WebSocketConfig::default()
        .max_message_size(Some(agents_host::host_route::MAX_WEBSOCKET_MESSAGE_BYTES))
        .max_frame_size(Some(agents_host::host_route::MAX_WEBSOCKET_MESSAGE_BYTES))
}

/// Reconnect + keepalive tuning for one physical link. Defaults:
/// 4 connect attempts with 250ms→5s capped exponential backoff, a
/// ping every 30s, and the link is declared dead after 90s without
/// any inbound frame. Fields are public for construction, but
/// every policy is clamped by [`ReconnectPolicy::normalized`]
/// before use (`with_policy`, and `backoff_for_retry` itself):
/// an unclamped policy could retry effectively forever behind
/// the connect gate, sleep for years between attempts, panic
/// the keepalive task (`tokio::time::interval` refuses a zero
/// period), flood pings, declare every link dead on arrival
/// (zero timeout), never declare one dead (an unbounded
/// timeout is what long forwarded calls rely on to fail), or
/// kill idle links before the first ping could be sent
/// (interval at or past the timeout).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReconnectPolicy {
    pub max_attempts: u32,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub keepalive_interval: Duration,
    pub keepalive_timeout: Duration,
}

impl Default for ReconnectPolicy {
    fn default() -> Self {
        ReconnectPolicy {
            max_attempts: 4,
            initial_backoff: Duration::from_millis(250),
            max_backoff: Duration::from_secs(5),
            keepalive_interval: Duration::from_secs(30),
            keepalive_timeout: Duration::from_secs(90),
        }
    }
}

impl ReconnectPolicy {
    /// Clamp every field into the range the link machinery can
    /// honour: 1..=10 attempts, backoff within 10ms..=60s with
    /// the cap at least the initial delay, keepalive timeout
    /// within 500ms..=300s, and a ping interval within
    /// 10ms..=120s and at most half the timeout, so an idle
    /// link always gets pinged (and can pong) before it is
    /// declared dead. In-range policies pass through unchanged.
    pub fn normalized(self) -> Self {
        let initial_backoff = self
            .initial_backoff
            .clamp(Duration::from_millis(10), Duration::from_secs(60));
        let max_backoff = self
            .max_backoff
            .clamp(initial_backoff, Duration::from_secs(60));
        let keepalive_timeout = self
            .keepalive_timeout
            .clamp(Duration::from_millis(500), Duration::from_secs(300));
        let keepalive_interval = self
            .keepalive_interval
            .clamp(Duration::from_millis(10), Duration::from_secs(120))
            .min(keepalive_timeout / 2);
        ReconnectPolicy {
            max_attempts: self.max_attempts.clamp(1, 10),
            initial_backoff,
            max_backoff,
            keepalive_interval,
            keepalive_timeout,
        }
    }

    /// Delay before retry number `retry` (0 = first retry): initial
    /// backoff doubled per retry, capped at `max_backoff`. The
    /// policy is normalized first, so even a directly
    /// constructed extreme policy yields a bounded delay.
    pub fn backoff_for_retry(&self, retry: u32) -> Duration {
        let policy = self.normalized();
        let factor = 1u32.checked_shl(retry.min(16)).unwrap_or(u32::MAX);
        policy
            .initial_backoff
            .saturating_mul(factor)
            .min(policy.max_backoff)
    }
}

/// Percent-encode one routed-producer component
/// (docs/connected-hosts.md): unreserved bytes stay literal, every
/// other UTF-8 byte is `%XX`, so `:`/`%` inside a component can
/// never forge a component boundary.
pub fn percent_encode_component(component: &str) -> String {
    let mut out = String::with_capacity(component.len());
    for byte in component.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(byte as char)
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// Producer identity a destination assigns a routed session:
/// `route:<B principal>:<A serverId>:<A producer>`, each component
/// percent-encoded. The namespace belongs to the authenticated
/// link principal on B; a direct B consumer supplying the same
/// source key is a different producer.
pub fn qualified_routed_producer(
    link_principal: &str,
    origin_server_id: &str,
    origin_producer: &str,
) -> String {
    format!(
        "route:{}:{}:{}",
        percent_encode_component(link_principal),
        percent_encode_component(origin_server_id),
        percent_encode_component(origin_producer)
    )
}

/// Why a connect attempt failed. Only transient failures retry;
/// auth/self/identity failures stay in error until the registration
/// or the destination changes (docs/connected-hosts.md).
enum ConnectError {
    Retryable(String),
    Fatal(String),
}

impl ConnectError {
    fn message(self) -> String {
        match self {
            ConnectError::Retryable(m) | ConnectError::Fatal(m) => m,
        }
    }
}

/// Forwardable RPCs and the caller permission each requires. Anything
/// not listed is refused locally before it reaches the destination.
/// This is the canonical grant per RPC: destination-side
/// alternatives (e.g. `hub.execute` for schedule mutations, or
/// `workspace.read|hub.execute` for `schedule.list`) do not widen
/// forwarding — a routed schedule call needs `automation.manage`
/// in both the caller session and the link principal
/// (docs/permissions.md, docs/connected-hosts.md). The table is
/// the single source [`forwarded_rpc_permission`] derives from,
/// so the daemon can drift-test the deadline exemption
/// ([`NO_CALL_DEADLINE_RPCS`]) against its long-RPC set over
/// exactly this forwardable set.
pub const FORWARDED_RPC_PERMISSIONS: &[(&str, &str)] = &[
    ("agent.list", "workspace.read"),
    ("agent.queue.list", "workspace.read"),
    ("agent.logs", "workspace.read"),
    ("workspace.list", "workspace.read"),
    ("workspace.git.status", "workspace.read"),
    ("workspace.recovery.inspect", "workspace.read"),
    ("agent.create", "workspace.write"),
    ("agent.run", "workspace.write"),
    ("agent.prompt", "workspace.write"),
    ("agent.stop", "workspace.write"),
    ("agent.archive", "workspace.write"),
    ("agent.delete", "workspace.write"),
    ("agent.permission.respond", "workspace.write"),
    ("agent.provider.switch", "workspace.write"),
    ("agent.queue.withdraw", "workspace.write"),
    ("agent.queue.promote", "workspace.write"),
    ("agent.timeline.rewind", "workspace.write"),
    ("agent.fork", "workspace.write"),
    ("agent.detach", "workspace.write"),
    ("agent.attention.acknowledge", "workspace.write"),
    ("agent.mode.set", "workspace.write"),
    ("agent.model.set", "workspace.write"),
    ("workspace.create", "workspace.write"),
    // Arbitrary script execution: workspace.write in caller
    // and link alike, matching the destination gate (no
    // hub.execute alternative there either).
    ("workspace.script.run", "workspace.write"),
    // Destination gates archive/unarchive/recovery on
    // workspace.manage; forwarding on workspace.write let a
    // write-only caller attempt (and a write+manage link
    // principal silently supply) an operation the caller
    // itself could not perform locally.
    ("workspace.archive", "workspace.manage"),
    ("workspace.unarchive", "workspace.manage"),
    ("workspace.recovery.restore", "workspace.manage"),
    ("schedule.list", "automation.manage"),
    ("schedule.create", "automation.manage"),
    ("schedule.update", "automation.manage"),
    ("schedule.pause", "automation.manage"),
    ("schedule.resume", "automation.manage"),
    ("schedule.delete", "automation.manage"),
    // provider.list is the destination's daemon.read catalog
    // read (MCP list_providers); forwarding needs daemon.read
    // in caller and link alike, like the other daemon.read
    // reads here.
    ("server.info", "daemon.read"),
    ("plugin.list", "daemon.read"),
    ("plugin.logs", "daemon.read"),
    ("agent.skills.get_status", "daemon.read"),
    ("provider.list", "daemon.read"),
];

/// Caller permission a forwarded RPC requires, from
/// [`FORWARDED_RPC_PERMISSIONS`]; `None` = not forwardable.
pub fn forwarded_rpc_permission(rpc: &str) -> Option<&'static str> {
    FORWARDED_RPC_PERMISSIONS
        .iter()
        .find(|(name, _)| *name == rpc)
        .map(|(_, permission)| *permission)
}

/// Validate a forwarded call's envelope fields before any
/// connect/forward work: ids and the rpc name are echoed in
/// replies/errors, so they are bounded and control-free, and
/// `params` must be an object (or null/absent, meaning no
/// params) — a non-object used to be silently dropped and the
/// bare RPC forwarded, running an operation the caller did
/// not describe (e.g. `agent.list` with `params: "x"` still
/// listed, `workspace.create` with array params still
/// created at defaults). Errors are static text: the
/// offending value is never echoed.
fn validate_call_envelope(registration_id: &str, rpc: &str, params: &Value) -> Result<(), String> {
    fn bounded(value: &str, max: usize) -> bool {
        !value.is_empty() && value.len() <= max && !value.chars().any(|c| c.is_control())
    }
    if !bounded(registration_id, 256) {
        return Err(
            "invalid_request: registrationId must be 1..=256 bytes without control characters"
                .to_string(),
        );
    }
    if !bounded(rpc, 128) {
        return Err(
            "invalid_request: rpc must be 1..=128 bytes without control characters".to_string(),
        );
    }
    if !params.is_object() && !params.is_null() {
        return Err("invalid_request: host.call 'params' must be an object".to_string());
    }
    Ok(())
}

/// Build the forwarded RPC frame. `type`/`requestId` are
/// authoritative: envelope fields are stripped from the
/// caller params, so params cannot retarget the frame at a
/// non-allowlisted RPC (bypassing the permission check above) or
/// spoof request correlation / virtual-session attenuation.
/// Params are consumed by value and mutated in place: the
/// payload is client-controlled and can be frame-sized, so
/// cloning it into a second tree (beside the caller's body
/// and the serialized text) multiplied its retained bytes
/// outside every budget.
fn build_forwarded_message(rpc: &str, request_id: &str, params: Value) -> Value {
    let mut obj = match params {
        Value::Object(mut obj) => {
            for key in [
                "type",
                "requestId",
                "request_id",
                "sessionPermissions",
                "channelId",
                "originServerId",
                "originProducer",
            ] {
                obj.remove(key);
            }
            obj
        }
        _ => serde_json::Map::new(),
    };
    obj.insert("type".to_string(), Value::String(format!("{rpc}.request")));
    obj.insert(
        "requestId".to_string(),
        Value::String(request_id.to_string()),
    );
    Value::Object(obj)
}

/// Wrap a forwarded message in its virtual-session envelope,
/// moving the message tree in. Building this with `json!`
/// cloned the whole message (`to_value` on the interpolated
/// `Value`), a second frame-sized tree beside the params
/// and the serialized text, made before the transport
/// budget reservation that was supposed to bound it.
fn build_forwarded_frame(
    channel_id: &str,
    effective: Vec<String>,
    origin_server_id: &str,
    origin_producer: &str,
    message: Value,
) -> Value {
    let mut obj = serde_json::Map::new();
    obj.insert("type".to_string(), Value::String("session".to_string()));
    obj.insert(
        "channelId".to_string(),
        Value::String(channel_id.to_string()),
    );
    obj.insert(
        "sessionPermissions".to_string(),
        Value::Array(effective.into_iter().map(Value::String).collect()),
    );
    // Origin assertion inside the link principal's
    // namespace; B qualifies it, params cannot spoof it
    // (stripped in build_forwarded_message).
    obj.insert(
        "originServerId".to_string(),
        Value::String(origin_server_id.to_string()),
    );
    obj.insert(
        "originProducer".to_string(),
        Value::String(origin_producer.to_string()),
    );
    obj.insert("message".to_string(), message);
    Value::Object(obj)
}

/// Effective grants for a forwarded call: caller grants intersected
/// with the link principal's grants. Attenuation only — neither side
/// can widen the other. Sorted for stable reporting.
pub fn intersect_grants(
    caller_permissions: &HashSet<String>,
    link_permissions: &[String],
) -> Vec<String> {
    let mut effective: Vec<String> = link_permissions
        .iter()
        .filter(|permission| caller_permissions.contains(*permission))
        .cloned()
        .collect();
    effective.sort();
    effective.dedup();
    effective
}

/// Outbound transport budget behind a synchronous mutex.
/// Critical sections are a hashmap insert/remove and never
/// await, so a std mutex cannot wedge the executor — and,
/// unlike the previous tokio mutex, reserving/releasing has
/// no await point at which an aborted caller could strand a
/// reservation.
type TransportBudget = Arc<StdMutex<agents_host::host_transport_budget::HostTransportBudget>>;

/// RAII transport-budget reservation: dropping it releases
/// the bytes, on every path — writer completion, queue-full/
/// closed refusal (the refused frame comes back in the
/// `try_send` error and drops), frames still queued when the
/// writer exits, and caller abort at any await after
/// reserving. The previous bare reservation id was released
/// by awaiting the budget lock on each refusal path; an abort
/// while awaiting that lock leaked the reservation for the
/// link's lifetime, permanently shrinking the budget.
struct BudgetReservation {
    budget: TransportBudget,
    id: i64,
}

impl BudgetReservation {
    fn reserve(budget: &TransportBudget, bytes: i64) -> Result<Self, &'static str> {
        let id = budget
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .reserve(bytes)?;
        Ok(BudgetReservation {
            budget: budget.clone(),
            id,
        })
    }

    /// Reserve a forwarded frame's serialized bytes before
    /// the serialized copy exists. The frame tree is priced
    /// with a counting serializer (no allocation, traversal
    /// aborts past the budget's remaining capacity), so a
    /// frame that does not fit is refused without ever
    /// materializing its text — previously `to_string` ran
    /// first and the reservation only bounded the queue,
    /// while concurrent callers each held an unreserved
    /// frame-sized text beside their params/message trees.
    /// Returns the reservation and the exact serialized
    /// length it covers. The remaining-capacity snapshot
    /// only bounds the pricing walk; the reservation itself
    /// re-checks capacity under the lock, so a race that
    /// fills the budget in between still refuses.
    fn reserve_frame(
        budget: &TransportBudget,
        frame: &Value,
    ) -> Result<(Self, usize), &'static str> {
        let remaining = {
            let budget = budget.lock().unwrap_or_else(|e| e.into_inner());
            (budget.limit_bytes() - budget.buffered_bytes()).max(0)
        };
        let frame_len = agents_core::serialized_len_capped(frame, remaining as usize);
        if frame_len > remaining as usize {
            return Err(agents_host::host_transport_budget::HOST_TRANSPORT_BUDGET_LIMIT_MESSAGE);
        }
        let reservation = Self::reserve(budget, frame_len as i64)?;
        Ok((reservation, frame_len))
    }
}

impl Drop for BudgetReservation {
    fn drop(&mut self) {
        // A panicked holder must not wedge release: the budget
        // is plain counters, recovering the guard is safe.
        self.budget
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .release(self.id);
    }
}

/// One queued outbound frame. Data frames carry a transport-budget
/// reservation (escaped/serialized byte length) released when
/// the frame drops after the write attempt; control frames
/// (ping/pong/close) are exempt so keepalive and close are
/// never starved by a full data budget.
struct QueuedFrame {
    message: Message,
    reservation: Option<BudgetReservation>,
}

impl QueuedFrame {
    fn control(message: Message) -> Self {
        QueuedFrame {
            message,
            reservation: None,
        }
    }
}

/// Whether a failed control-frame (keepalive ping / pong reply)
/// `try_send` means the link is dead. A full outbound queue is
/// not death: 64 data frames queued behind a busy-but-progressing
/// writer is a healthy link under load, and killing it failed
/// every pending call outcome-unknown for a momentary burst.
/// The ping/pong coalesces away instead — the next tick (or the
/// peer's next ping) retries, and real death is still caught by
/// the reader keepalive timeout (no inbound frame) and the
/// writer's per-frame write timeout (peer not reading). Only a
/// closed queue — the writer task is gone — is fatal here.
fn control_send_is_fatal(result: &Result<(), mpsc::error::TrySendError<QueuedFrame>>) -> bool {
    matches!(result, Err(mpsc::error::TrySendError::Closed(_)))
}

struct Link {
    /// Registration target this link was established for. A
    /// cached link is only reused while the saved registration
    /// still matches it (remove/update/disable invalidate).
    target: agents_core::HostTarget,
    tx: mpsc::Sender<QueuedFrame>,
    /// Outbound byte budget for queued+writing data frames
    /// (256 MiB by default, the kernel `HostTransportBudget`
    /// limit). Overflow refuses the call with `resource_limit`;
    /// it does not kill the link. Reservations are RAII
    /// ([`BudgetReservation`]) over a synchronous mutex, so no
    /// abort path can leak one.
    budget: TransportBudget,
    /// Retained solicited-reply accounts (see
    /// [`MAX_RETAINED_REPLY_BYTES_PER_LINK`]): this link's
    /// own account plus the process-wide one. The reader
    /// charges both before handing a reply tree to its
    /// waiter; the guard travels with the reply.
    reply_budget: Arc<RetainedReplyBudget>,
    reply_budget_global: Arc<RetainedReplyBudget>,
    /// `alive`, `pending`, and the virtual-channel LRU under one
    /// synchronous lock: a call inserts its pending entry (with
    /// its channel) only while alive, and close marks dead +
    /// drains in the same critical section, so no entry can be
    /// inserted after the close drain and hang
    /// (settle-answered RPCs have no per-call deadline to save
    /// them). Channel admission/eviction and the destination's
    /// `{closed:true}` handling take the same lock, so a channel
    /// close fails exactly the pending calls admitted on that
    /// channel incarnation and drops its LRU entry atomically —
    /// never one without the other. Synchronous also lets the
    /// pending RAII guard remove its entry in `Drop` without
    /// `tokio::spawn`, which panics when the guard is dropped
    /// outside a runtime (or during runtime shutdown). Critical
    /// sections are short and never await, so a std mutex cannot
    /// wedge the executor.
    state: StdMutex<LinkState>,
    server_id: String,
    permissions: Vec<String>,
    /// Destination admits virtual-session channel envelopes.
    multiplexing: bool,
    /// SSH transport process for `ssh` targets; killed when the
    /// link dies so no orphan tunnel outlives its registration.
    transport_child: Arc<Mutex<Option<tokio::process::Child>>>,
    /// Close signal the writer selects on, so closing never
    /// queues behind a full outbound queue.
    close_tx: tokio::sync::watch::Sender<bool>,
}

/// One in-flight forwarded call. `channel_id`/`channel_generation`
/// name the virtual-session incarnation it rode (both unset for
/// plain forwarding), so a destination channel close fails
/// exactly its calls instead of leaving them to hang.
struct PendingEntry {
    tx: oneshot::Sender<Result<HostReply, String>>,
    channel_id: Option<String>,
    channel_generation: u64,
}

/// One virtual channel tracked locally, LRU order in
/// [`LinkState::channels`]. Destination caps channels per link;
/// without local tracking/close, distinct producers exhaust the
/// cap and every later producer fails forever. `generation`
/// distinguishes incarnations of the same channel id: the wire
/// `{closed:true}` frame carries no generation, so an ack for a
/// close we sent must not fail calls admitted after we
/// re-admitted the same id. `announced` records that an envelope
/// for this incarnation was actually queued, so a failed first
/// send can roll the entry back without untracking a channel
/// another call already announced.
struct ChannelEntry {
    id: String,
    generation: u64,
    announced: bool,
}

/// Cap on remembered eviction closes awaiting their
/// `{closed:true}` ack. Past it the oldest is forgotten and its
/// ack is treated as destination-initiated (conservative:
/// outcome-unknown for that channel's calls).
const MAX_OUTSTANDING_CHANNEL_CLOSES: usize = 256;

struct LinkState {
    alive: bool,
    pending: HashMap<String, PendingEntry>,
    channels: std::collections::VecDeque<ChannelEntry>,
    next_channel_generation: u64,
    /// Eviction closes we sent, `(channel_id, generation)`,
    /// awaiting the destination's `{closed:true}` ack.
    outstanding_channel_closes: std::collections::VecDeque<(String, u64)>,
}

impl LinkState {
    fn new() -> Self {
        LinkState {
            alive: true,
            pending: HashMap::new(),
            channels: std::collections::VecDeque::new(),
            next_channel_generation: 0,
            outstanding_channel_closes: std::collections::VecDeque::new(),
        }
    }
}

/// What channel admission did for one call, so the caller can
/// send the eviction close frame and roll back on send failure.
struct Admission {
    /// Idle channel evicted to make room; the caller must queue
    /// its `{close:true}` frame (recorded as outstanding).
    evicted: Option<(String, u64)>,
    channel_generation: u64,
    created_channel: bool,
}

/// Why a pending insert was refused.
enum PendingInsertError {
    /// Link already closed; the frame was never sent.
    Closed,
    /// `MAX_PENDING_CALLS` already in flight.
    Busy,
    /// Every tracked channel has a call in flight, so none may
    /// be evicted for a new channel. Refused before any frame
    /// is sent; the caller may retry once a channel idles.
    ChannelsBusy,
}

impl Link {
    /// Lock `state`, recovering from poison instead of panicking:
    /// a panic while holding it must not turn every later close /
    /// guard drop into a second panic.
    fn lock_state(&self) -> std::sync::MutexGuard<'_, LinkState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn is_alive(&self) -> bool {
        self.lock_state().alive
    }

    /// Insert a pending call iff the link is still alive, under
    /// the same lock close uses to mark dead + drain. Either the
    /// insert wins and close drains (fails) this entry, or close
    /// wins and the insert is refused before any frame is sent.
    #[cfg(test)]
    fn insert_pending(
        &self,
        request_id: String,
        tx: oneshot::Sender<Result<HostReply, String>>,
    ) -> Result<(), PendingInsertError> {
        self.insert_pending_on_channel(request_id, tx, None)
            .map(|_| ())
    }

    /// [`Self::insert_pending`] plus virtual-channel admission in
    /// the same critical section: the pending entry records its
    /// channel incarnation, an existing channel moves to the LRU
    /// back, and a new channel past the cap evicts the oldest
    /// *idle* channel (no pending call on it) — evicting a busy
    /// channel would make the destination abort its in-flight
    /// calls. If every tracked channel is busy the insert is
    /// refused (`ChannelsBusy`) with no LRU mutation, instead of
    /// evicting a live call or exceeding the destination cap.
    fn insert_pending_on_channel(
        &self,
        request_id: String,
        tx: oneshot::Sender<Result<HostReply, String>>,
        channel_id: Option<String>,
    ) -> Result<Admission, PendingInsertError> {
        let mut state = self.lock_state();
        if !state.alive {
            return Err(PendingInsertError::Closed);
        }
        if state.pending.len() >= MAX_PENDING_CALLS {
            return Err(PendingInsertError::Busy);
        }
        let mut admission = Admission {
            evicted: None,
            channel_generation: 0,
            created_channel: false,
        };
        if let Some(channel_id) = &channel_id {
            if let Some(pos) = state.channels.iter().position(|c| &c.id == channel_id) {
                let entry = state.channels.remove(pos).expect("position checked");
                admission.channel_generation = entry.generation;
                state.channels.push_back(entry);
            } else {
                if state.channels.len() >= MAX_LINK_CHANNELS {
                    let idle = state.channels.iter().position(|channel| {
                        !state
                            .pending
                            .values()
                            .any(|pending| pending.channel_id.as_deref() == Some(&channel.id))
                    });
                    let Some(idle) = idle else {
                        return Err(PendingInsertError::ChannelsBusy);
                    };
                    let evicted = state.channels.remove(idle).expect("position checked");
                    while state.outstanding_channel_closes.len() >= MAX_OUTSTANDING_CHANNEL_CLOSES {
                        state.outstanding_channel_closes.pop_front();
                    }
                    state
                        .outstanding_channel_closes
                        .push_back((evicted.id.clone(), evicted.generation));
                    admission.evicted = Some((evicted.id, evicted.generation));
                }
                state.next_channel_generation =
                    state.next_channel_generation.wrapping_add(1).max(1);
                admission.channel_generation = state.next_channel_generation;
                admission.created_channel = true;
                state.channels.push_back(ChannelEntry {
                    id: channel_id.clone(),
                    generation: admission.channel_generation,
                    announced: false,
                });
            }
        }
        state.pending.insert(
            request_id,
            PendingEntry {
                tx,
                channel_id,
                channel_generation: admission.channel_generation,
            },
        );
        Ok(admission)
    }

    fn remove_pending(&self, request_id: &str) {
        // Drop the sender after releasing the lock: dropping it
        // wakes the waiting call, which must not run (or contend)
        // under `state`.
        let removed = self.lock_state().pending.remove(request_id);
        drop(removed);
    }

    fn pending_contains(&self, request_id: &str) -> bool {
        self.lock_state().pending.contains_key(request_id)
    }

    /// Take the pending entry for a reply. An envelope naming a
    /// different channel than the call rode is not that call's
    /// reply (stale incarnation or destination confusion): leave
    /// the entry pending for its real reply / channel close.
    fn take_pending_for_channel(
        &self,
        request_id: &str,
        envelope_channel: Option<&str>,
    ) -> Option<oneshot::Sender<Result<HostReply, String>>> {
        let mut state = self.lock_state();
        match state.pending.get(request_id) {
            Some(entry)
                if envelope_channel.is_some()
                    && entry.channel_id.is_some()
                    && entry.channel_id.as_deref() != envelope_channel =>
            {
                None
            }
            Some(_) => state.pending.remove(request_id).map(|entry| entry.tx),
            None => None,
        }
    }

    /// Record that an envelope for this channel incarnation was
    /// queued, so a concurrent failed first send cannot roll the
    /// LRU entry back from under it.
    fn mark_channel_announced(&self, channel_id: &str, generation: u64) {
        let mut state = self.lock_state();
        if let Some(entry) = state
            .channels
            .iter_mut()
            .find(|c| c.id == channel_id && c.generation == generation)
        {
            entry.announced = true;
        }
    }

    /// Undo one call's admission after a send failure: drop its
    /// pending entry, drop a channel entry it created that no
    /// call announced and none is using, and — when the eviction
    /// close frame itself never queued (`restore_evicted`) —
    /// forget the outstanding close and restore the evicted
    /// channel at the LRU front, since the destination still
    /// holds it. A close frame that did queue stands: its ack
    /// is handled by [`Self::handle_channel_closed`].
    fn rollback_admission(
        &self,
        request_id: &str,
        channel_id: Option<&str>,
        admission: &Admission,
        restore_evicted: bool,
    ) {
        let removed = {
            let mut state = self.lock_state();
            let removed = state.pending.remove(request_id);
            if admission.created_channel {
                if let Some(channel_id) = channel_id {
                    let in_use = state
                        .pending
                        .values()
                        .any(|pending| pending.channel_id.as_deref() == Some(channel_id));
                    if !in_use {
                        if let Some(pos) = state.channels.iter().position(|c| {
                            c.id == channel_id
                                && c.generation == admission.channel_generation
                                && !c.announced
                        }) {
                            state.channels.remove(pos);
                        }
                    }
                }
            }
            if restore_evicted {
                if let Some((evicted_id, evicted_generation)) = &admission.evicted {
                    if let Some(pos) =
                        state
                            .outstanding_channel_closes
                            .iter()
                            .position(|(id, generation)| {
                                id == evicted_id && generation == evicted_generation
                            })
                    {
                        state.outstanding_channel_closes.remove(pos);
                    }
                    if !state.channels.iter().any(|c| &c.id == evicted_id)
                        && state.channels.len() < MAX_LINK_CHANNELS
                    {
                        state.channels.push_front(ChannelEntry {
                            id: evicted_id.clone(),
                            generation: *evicted_generation,
                            announced: true,
                        });
                    }
                }
            }
            removed
        };
        drop(removed);
    }

    /// Destination reported `{type:"session",channelId,
    /// closed:true}`: that virtual session is gone (outbound
    /// budget, grant/source change, forwarder exit, or the ack
    /// for an eviction close we sent). Fail its pending calls
    /// outcome-unknown — settle-answered RPCs have no deadline
    /// to save them — and drop the LRU entry so the next call
    /// re-admits fresh. Generation safety: an ack matching an
    /// outstanding eviction close fails only calls from that
    /// incarnation or older and keeps a re-admitted entry; a
    /// destination-initiated close (no outstanding match) fails
    /// every pending call on the channel. Returns the senders
    /// to fail after releasing the lock.
    fn handle_channel_closed(
        &self,
        channel_id: &str,
    ) -> Vec<oneshot::Sender<Result<HostReply, String>>> {
        let mut state = self.lock_state();
        let ack_generation = state
            .outstanding_channel_closes
            .iter()
            .position(|(id, _)| id == channel_id)
            .and_then(|pos| state.outstanding_channel_closes.remove(pos))
            .map(|(_, generation)| generation);
        let doomed: Vec<String> = state
            .pending
            .iter()
            .filter(|(_, entry)| {
                entry.channel_id.as_deref() == Some(channel_id)
                    && ack_generation
                        .is_none_or(|generation| entry.channel_generation <= generation)
            })
            .map(|(request_id, _)| request_id.clone())
            .collect();
        let mut failed = Vec::with_capacity(doomed.len());
        for request_id in doomed {
            if let Some(entry) = state.pending.remove(&request_id) {
                failed.push(entry.tx);
            }
        }
        if let Some(pos) = state.channels.iter().position(|c| c.id == channel_id) {
            let keep_readmitted = ack_generation
                .is_some_and(|generation| state.channels[pos].generation > generation);
            if !keep_readmitted {
                state.channels.remove(pos);
            }
        }
        failed
    }

    /// Mark dead and drain pending atomically; the caller sends
    /// the outcome-unknown errors after releasing the lock.
    fn close_state(&self) -> Vec<oneshot::Sender<Result<HostReply, String>>> {
        let mut state = self.lock_state();
        state.alive = false;
        state.channels.clear();
        state.outstanding_channel_closes.clear();
        state.pending.drain().map(|(_, entry)| entry.tx).collect()
    }

    /// Synchronous close for RAII guard drops, where awaiting is
    /// impossible: mark dead + drain, signal the writer, kill
    /// the transport group, fail pending calls. Idempotent, so
    /// a guard dropped after (or during) the async
    /// `close_link` is harmless. Marking dead is what stops
    /// keepalive; the close signal makes the writer send the
    /// WebSocket close frame and exit, and the reader exits on
    /// the resulting socket close / keepalive timeout.
    fn close_sync(&self, reason: &str) {
        let pending = self.close_state();
        let _ = self.close_tx.send(true);
        kill_transport_sync(&self.transport_child);
        for tx in pending {
            let _ = tx.send(Err(reason.to_string()));
        }
    }
}

/// RAII: a cancelled caller must not leak its pending entry
/// (it would count against `MAX_PENDING_CALLS` forever).
/// Removal is synchronous — no `tokio::spawn` in `Drop`, so
/// dropping the guard outside a runtime or during runtime
/// shutdown cannot panic.
struct PendingGuard {
    link: Arc<Link>,
    request_id: String,
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        self.link.remove_pending(&self.request_id);
    }
}

const MAX_LINK_CHANNELS: usize = 48;

/// How long `kill_transport` waits to reap the group-killed
/// transport leader before giving up on the reap.
const TRANSPORT_REAP_TIMEOUT: Duration = Duration::from_secs(2);

/// Reap `child`, bounded: a leader stuck in uninterruptible
/// sleep (or otherwise never exiting despite the group
/// SIGKILL) must not wedge link close / connect cleanup
/// behind an unbounded `wait`. On timeout the caller drops
/// the child, handing the reap to tokio's orphan queue
/// (`kill_on_drop` is set at spawn). Returns whether the
/// child was reaped.
async fn reap_transport_child(child: &mut tokio::process::Child, timeout: Duration) -> bool {
    tokio::time::timeout(timeout, child.wait()).await.is_ok()
}

/// Send the hello frame, bounded by the connect deadline: a
/// destination (or ssh pipe) that completed the WebSocket
/// handshake but stopped reading must not wedge the connect
/// — and every caller queued behind the connect gate —
/// behind an unbounded write. The `server_info` wait that
/// follows has always been bounded; the write was not.
async fn send_hello<S>(write: &mut S, hello: String, timeout: Duration) -> Result<(), ConnectError>
where
    S: futures_util::Sink<Message> + Unpin,
    S::Error: std::fmt::Display,
{
    match tokio::time::timeout(timeout, write.send(Message::Text(hello.into()))).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(ConnectError::Retryable(format!("host hello failed: {e}"))),
        Err(_) => Err(ConnectError::Retryable("host hello timed out".to_string())),
    }
}

async fn kill_transport(child: &Arc<Mutex<Option<tokio::process::Child>>>) {
    if let Some(mut child) = child.lock().await.take() {
        // Group kill: ssh may have spawned a ProxyCommand
        // grandchild; killing only the leader orphans it.
        agents_core::subprocess::kill_tokio_child_group(&mut child);
        reap_transport_child(&mut child, TRANSPORT_REAP_TIMEOUT).await;
    }
}

/// Synchronous transport kill for RAII guard drops: SIGKILL
/// the whole process group now, without awaiting the reap
/// (dropping the `Child` hands reaping to tokio's orphan
/// queue; `kill_on_drop` is also set at spawn). `try_lock`
/// contention can only mean the async `kill_transport` is
/// already in progress — it holds the lock across its wait,
/// after taking the child and group-killing it — so the
/// transport is already dying and there is nothing to add.
/// The only other lock holder is the brief ssh exited-check
/// before a link exists, which never awaits while holding it.
fn kill_transport_sync(child: &Arc<Mutex<Option<tokio::process::Child>>>) {
    if let Ok(mut guard) = child.try_lock() {
        if let Some(mut child) = guard.take() {
            agents_core::subprocess::kill_tokio_child_group(&mut child);
        }
    }
}

/// RAII: a caller aborted after hello but before the link is
/// inserted into the manager's map must not leak it. The
/// writer/keepalive/reader tasks hold `Arc<Link>`, so without
/// this guard the link would ping forever, unreachable by
/// `invalidate`/`disconnect_all` (they only drain the map),
/// and its SSH transport would never be killed. Dropping an
/// un-disarmed guard closes the link synchronously; the
/// guard is disarmed once the map owns the link (or the
/// registration-changed path has closed it explicitly).
struct ConnectGuard {
    link: Option<Arc<Link>>,
}

impl ConnectGuard {
    fn new(link: Arc<Link>) -> Self {
        ConnectGuard { link: Some(link) }
    }

    fn disarm(&mut self) {
        self.link = None;
    }
}

impl Drop for ConnectGuard {
    fn drop(&mut self) {
        if let Some(link) = self.link.take() {
            link.close_sync("host connect aborted (outcome unknown)");
        }
    }
}

/// RAII for the SSH transport before a link exists to own it
/// (handshake, hello, identity pin): a caller aborted in
/// that window drops the future that would have reaped the
/// child, and `kill_on_drop` alone would orphan a
/// ProxyCommand grandchild. Dropping an un-disarmed guard
/// group-kills synchronously; disarmed when ownership passes
/// to the next stage (`finish_connect`, then the `Link`).
struct TransportGuard {
    child: Option<Arc<Mutex<Option<tokio::process::Child>>>>,
}

impl TransportGuard {
    fn new(child: Arc<Mutex<Option<tokio::process::Child>>>) -> Self {
        TransportGuard { child: Some(child) }
    }

    fn disarm(&mut self) {
        self.child = None;
    }
}

impl Drop for TransportGuard {
    fn drop(&mut self) {
        if let Some(child) = self.child.take() {
            kill_transport_sync(&child);
        }
    }
}

/// Test-only gate that parks `link_for` between a completed
/// connect (hello done, link tasks spawned) and the
/// recheck-and-insert publish, so a test can abort the caller in
/// exactly that window.
#[cfg(test)]
struct ConnectRegistrationGate {
    reached: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

pub struct HostLinkManager {
    registry: Arc<HostRegistry>,
    self_server_id: String,
    /// Std mutexes, never held across an await: `invalidate`
    /// must remove + close a link synchronously, with no
    /// await point an abort can land on between the registry
    /// commit that triggered it and the link actually dying.
    links: StdMutex<HashMap<String, Arc<Link>>>,
    /// One connect gate per registration so concurrent callers share
    /// a single physical link instead of racing duplicate connects.
    connect_gates: StdMutex<HashMap<String, Arc<Mutex<()>>>>,
    policy: ReconnectPolicy,
    /// OpenSSH program for `ssh` targets. A field (not a shell
    /// string) so tests can substitute a fake transport process.
    ssh_program: String,
    /// Per-link outbound budget limit; injectable for tests.
    transport_budget_limit: i64,
    /// Per-link retained-reply budget limit; injectable
    /// for tests (see [`MAX_RETAINED_REPLY_BYTES_PER_LINK`]).
    reply_budget_limit_per_link: usize,
    /// Global retained-reply account: the process-wide
    /// shared account by default, replaceable in tests so
    /// a small injected global does not leak charges into
    /// (or observe charges from) parallel tests.
    reply_budget_global: Arc<RetainedReplyBudget>,
    /// Prompt-RPC response deadline; injectable for tests.
    /// Long RPCs ignore it (see `call_timeout`).
    call_timeout: Duration,
    /// Bumped by `disconnect_all`: a connect in flight across
    /// it must not insert a live link after shutdown.
    disconnect_epoch: std::sync::atomic::AtomicU64,
    /// See [`ConnectRegistrationGate`]; test-only.
    #[cfg(test)]
    connect_registration_gate: StdMutex<Option<Arc<ConnectRegistrationGate>>>,
    /// Parks `insert_link_if_current` between its registry
    /// snapshot and the links-lock publish, once, so a test
    /// can move the registry in exactly that window.
    #[cfg(test)]
    insert_snapshot_gate: StdMutex<Option<Arc<ConnectRegistrationGate>>>,
}

/// The ssh child (and any ProxyCommand it runs) must not
/// inherit daemon/operator secrets. Named keys are removed
/// unconditionally so the strip is recorded on the command
/// whether or not the parent carries them (testable without
/// mutating process-global env); pattern keys enumerate the
/// inherited set.
fn strip_ssh_child_env(command: &mut tokio::process::Command) {
    for key in agents_core::SECRET_ENV_KEYS
        .iter()
        .chain(agents_core::PROVIDER_API_KEY_ENV_KEYS)
    {
        command.env_remove(key);
    }
    for (key, _) in std::env::vars_os() {
        let key = key.to_string_lossy();
        if agents_core::is_secret_env_key(&key)
            || agents_core::PROVIDER_API_KEY_ENV_KEYS.contains(&key.as_ref())
        {
            command.env_remove(key.as_ref());
        }
    }
}

impl HostLinkManager {
    pub fn new(registry: Arc<HostRegistry>, self_server_id: String) -> Self {
        Self::with_policy(registry, self_server_id, ReconnectPolicy::default())
    }

    pub fn with_policy(
        registry: Arc<HostRegistry>,
        self_server_id: String,
        policy: ReconnectPolicy,
    ) -> Self {
        HostLinkManager {
            registry,
            self_server_id,
            links: StdMutex::new(HashMap::new()),
            connect_gates: StdMutex::new(HashMap::new()),
            policy: policy.normalized(),
            ssh_program: "ssh".to_string(),
            transport_budget_limit:
                agents_host::host_transport_budget::DEFAULT_HOST_TRANSPORT_BUDGET_LIMIT,
            reply_budget_limit_per_link: MAX_RETAINED_REPLY_BYTES_PER_LINK,
            reply_budget_global: shared_retained_reply_budget(),
            call_timeout: CALL_TIMEOUT,
            disconnect_epoch: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            connect_registration_gate: StdMutex::new(None),
            #[cfg(test)]
            insert_snapshot_gate: StdMutex::new(None),
        }
    }

    /// Park at the test gate, if one is installed. Called by
    /// `link_for` after connect, before the publish recheck.
    #[cfg(test)]
    async fn await_connect_registration_gate(&self) {
        let gate = self
            .connect_registration_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        if let Some(gate) = gate {
            gate.reached.notify_one();
            gate.release.notified().await;
        }
    }

    /// One-shot park between the publish snapshot and the
    /// links lock; the gate is consumed so snapshot retries
    /// proceed without a second release.
    #[cfg(test)]
    async fn await_insert_snapshot_gate(&self) {
        let gate = self
            .insert_snapshot_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(gate) = gate {
            gate.reached.notify_one();
            gate.release.notified().await;
        }
    }

    pub fn with_ssh_program(mut self, program: impl Into<String>) -> Self {
        self.ssh_program = program.into();
        self
    }

    /// Override the per-link outbound byte budget (default
    /// 256 MiB). Exists so tests can inject a small budget.
    pub fn with_transport_budget_limit(mut self, limit: i64) -> Self {
        self.transport_budget_limit = limit;
        self
    }

    /// Override the retained-reply budget limits (defaults
    /// [`MAX_RETAINED_REPLY_BYTES_PER_LINK`] per link and
    /// the process-wide [`MAX_RETAINED_REPLY_BYTES_GLOBAL`]
    /// account). Exists so tests can inject small budgets;
    /// the global override is a fresh account owned by this
    /// manager, so injected charges stay isolated.
    pub fn with_reply_budget_limits(mut self, per_link: usize, global: usize) -> Self {
        self.reply_budget_limit_per_link = per_link;
        self.reply_budget_global = RetainedReplyBudget::new(global);
        self
    }

    async fn connect(&self, registration: &HostRegistration) -> Result<Arc<Link>, ConnectError> {
        if !registration.enabled {
            return Err(ConnectError::Fatal(format!(
                "host '{}' is disabled",
                registration.source_key
            )));
        }
        match registration.target.kind.as_str() {
            "direct" => {
                // Fail closed: the hello carries the registration
                // credential/password verbatim, so plaintext ws://
                // to a non-loopback host would leak it on the wire.
                // wss:// uses rustls with WebPKI roots (no
                // self-signed/private-CA acceptance: the credential
                // is sent in hello, before any identity pin check,
                // so accept-any would leak it to a MITM). Loopback
                // ws:// and ssh targets stay available
                // (docs/connected-hosts.md).
                if registration
                    .target
                    .url
                    .to_ascii_lowercase()
                    .starts_with("ws://")
                    && registration.target.credential.is_some()
                    && !agents_host::loopback::url_host_is_loopback(&registration.target.url)
                {
                    return Err(ConnectError::Fatal(format!(
                        "host '{}' would send its credential over plaintext ws:// to a non-loopback host; use wss://, an ssh target, or a loopback address",
                        registration.source_key
                    )));
                }
                let (ws, _) = tokio::time::timeout(
                    CONNECT_TIMEOUT,
                    tokio_tungstenite::connect_async_with_config(
                        &registration.target.url,
                        Some(websocket_config()),
                        false,
                    ),
                )
                .await
                .map_err(|_| ConnectError::Retryable("host connect timed out".to_string()))?
                .map_err(|e| ConnectError::Retryable(format!("host connect failed: {e}")))?;
                self.finish_connect(registration, ws, None).await
            }
            "ssh" => {
                // Kernel contract: parse the URI, build the OpenSSH
                // argv (`-W 127.0.0.1:<daemonPort>`, BatchMode).
                // A fresh SSH process per physical link; it reaches
                // an already running daemon, never starts one.
                let target =
                    agents_host::ssh_transport::parse_ssh_transport_uri(&registration.target.url)
                        .map_err(ConnectError::Fatal)?;
                let daemon_port = target["daemonPort"].as_i64().unwrap_or(6767);
                let args = agents_host::ssh_transport::build_ssh_tunnel_args(&target)
                    .map_err(ConnectError::Fatal)?;
                // Trusted resolution only, fail closed: a bare
                // spawn would let a relative/empty `PATH` entry or
                // the daemon cwd choose the `ssh` binary, and the
                // child gets a sanitized `PATH` so its own helpers
                // (ProxyCommand) resolve the same way. No trusted
                // executable means no spawn at all — never a
                // fallback to the unresolved name.
                let ssh_program =
                    agents_core::subprocess::resolve_trusted_program(&self.ssh_program)
                        .ok_or_else(|| {
                            ConnectError::Fatal(format!(
                                "ssh transport program '{}' is not a trusted executable; refusing to spawn it via PATH/cwd lookup",
                                self.ssh_program
                            ))
                        })?;
                let mut child = agents_core::subprocess::spawn_retrying_etxtbsy(|| {
                    let mut command = tokio::process::Command::new(&ssh_program);
                    command.args(&args);
                    command.env("PATH", agents_core::subprocess::sanitized_path());
                    strip_ssh_child_env(&mut command);
                    command
                        .stdin(std::process::Stdio::piped())
                        .stdout(std::process::Stdio::piped())
                        .stderr(std::process::Stdio::null())
                        .kill_on_drop(true);
                    #[cfg(unix)]
                    command.process_group(0);
                    agents_core::subprocess::die_with_parent(&mut command);
                    command
                })
                .await
                .map_err(|e| {
                    ConnectError::Fatal(format!(
                        "failed to spawn ssh transport '{}': {e}",
                        self.ssh_program
                    ))
                })?;
                let stdout = child.stdout.take().expect("ssh stdout piped");
                let stdin = child.stdin.take().expect("ssh stdin piped");
                let stream = tokio::io::join(stdout, stdin);
                let child = Arc::new(Mutex::new(Some(child)));
                // Aborted mid-handshake: group-kill the ssh
                // transport instead of orphaning any
                // ProxyCommand grandchild. Disarmed when
                // `finish_connect` takes ownership.
                let mut transport_guard = TransportGuard::new(child.clone());
                let ws = tokio::time::timeout(
                    CONNECT_TIMEOUT,
                    tokio_tungstenite::client_async_with_config(
                        format!("ws://127.0.0.1:{daemon_port}/"),
                        stream,
                        Some(websocket_config()),
                    ),
                )
                .await
                .map_err(|_| ConnectError::Retryable("host ssh connect timed out".to_string()))
                .and_then(|result| {
                    result.map_err(|e| {
                        ConnectError::Retryable(format!("host ssh connect failed: {e}"))
                    })
                });
                match ws {
                    Ok((ws, _)) => {
                        transport_guard.disarm();
                        self.finish_connect(registration, ws, Some(child)).await
                    }
                    Err(error) => {
                        // An ssh process that already exited (auth
                        // failure under BatchMode, unknown host key)
                        // will not succeed on retry; surface it as
                        // fatal instead of burning the backoff budget.
                        let exited = {
                            let mut guard = child.lock().await;
                            match guard.as_mut() {
                                Some(c) => c.try_wait().ok().flatten(),
                                None => None,
                            }
                        };
                        kill_transport(&child).await;
                        match exited {
                            Some(status) => Err(ConnectError::Fatal(format!(
                                "ssh transport exited before hello: {status}"
                            ))),
                            None => Err(error),
                        }
                    }
                }
            }
            other => Err(ConnectError::Fatal(format!(
                "host target kind '{other}' is not supported yet"
            ))),
        }
    }

    async fn finish_connect<S>(
        &self,
        registration: &HostRegistration,
        ws: tokio_tungstenite::WebSocketStream<S>,
        transport_child: Option<Arc<Mutex<Option<tokio::process::Child>>>>,
    ) -> Result<Arc<Link>, ConnectError>
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        let child_for_cleanup = transport_child.clone();
        // Aborted mid-hello/pin: the error-path reap below
        // never runs, so the guard group-kills synchronously
        // on drop. Disarmed on success, when the `Link` owns
        // the transport; on error it drops after the reap as
        // a no-op (the child is already taken).
        let mut transport_guard = transport_child.clone().map(TransportGuard::new);
        let result = self
            .finish_connect_inner(registration, ws, transport_child)
            .await;
        if result.is_ok() {
            if let Some(guard) = transport_guard.as_mut() {
                guard.disarm();
            }
        } else if let Some(child) = child_for_cleanup {
            // Every error path (hello send/timeout/rejection,
            // identity pin, capability) reaps the ssh transport
            // group instead of leaving it running against a
            // link that never came up.
            kill_transport(&child).await;
        }
        result
    }

    async fn finish_connect_inner<S>(
        &self,
        registration: &HostRegistration,
        ws: tokio_tungstenite::WebSocketStream<S>,
        transport_child: Option<Arc<Mutex<Option<tokio::process::Child>>>>,
    ) -> Result<Arc<Link>, ConnectError>
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        let transport_child = transport_child.unwrap_or_else(|| Arc::new(Mutex::new(None)));
        let (mut write, mut read) = ws.split();
        let auth = match (
            registration.target.auth_kind.as_deref(),
            &registration.target.credential,
        ) {
            (Some("password"), Some(secret)) => {
                json!({ "kind": "password", "password": secret })
            }
            (Some("localCredential"), Some(secret)) => {
                json!({ "kind": "localCredential", "token": secret })
            }
            (_, Some(secret)) => json!({ "kind": "credential", "token": secret }),
            (_, None) => Value::Null,
        };
        let hello = json!({
            "type": "hello",
            "clientId": format!("host-link-{}", self.self_server_id),
            "clientType": "host-link",
            "protocolVersion": 1,
            // The link forwards explicit behaviors and inclusive
            // lists as sent; it is not an older client whose
            // agent-sender steer means queue.
            "capabilities": ["agent_active_turn_behaviors", "background_agents", "evolvable_hello_rejection", "projected_subagent_timeline"],
            "auth": auth,
        });
        send_hello(&mut write, hello.to_string(), CONNECT_TIMEOUT).await?;
        // Wait for server_info (session-wrapped) or rejection/close.
        let info = tokio::time::timeout(CONNECT_TIMEOUT, async {
            let mut pre_hello_frames: u32 = 0;
            let mut pre_hello_bytes: usize = 0;
            while let Some(frame) = read.next().await {
                {
                    // Every frame kind counts pre-hello: binary/
                    // ping/pong floods bypassed the text-only cap.
                    let frame_bytes = match &frame {
                        Ok(Message::Text(text)) => text.len(),
                        Ok(Message::Binary(data)) => data.len(),
                        Ok(Message::Ping(data) | Message::Pong(data)) => data.len() + 64,
                        _ => 64,
                    };
                    pre_hello_frames += 1;
                    pre_hello_bytes = pre_hello_bytes.saturating_add(frame_bytes);
                    if pre_hello_frames > MAX_PRE_HELLO_FRAMES
                        || pre_hello_bytes > MAX_PRE_HELLO_BYTES
                    {
                        return Err(ConnectError::Fatal(
                            "host flooded frames before server_info".to_string(),
                        ));
                    }
                }
                match frame {
                    Ok(Message::Text(text)) => {
                        let value: Value = serde_json::from_str(&text).map_err(|e| {
                            ConnectError::Fatal(format!("host sent invalid JSON: {e}"))
                        })?;
                        if value["type"] == "session"
                            && value["message"]["payload"]["status"] == "server_info"
                        {
                            return Ok(value["message"]["payload"].clone());
                        }
                        if value["type"] == "hello.rejected" {
                            return Err(ConnectError::Fatal(format!(
                                "host rejected hello: {}",
                                bounded_destination_string(
                                    value["reason"]
                                        .as_str()
                                        .or_else(|| value["payload"]["reason"].as_str())
                                        .unwrap_or("unknown"),
                                    MAX_DESTINATION_ERROR_MESSAGE_BYTES,
                                )
                            )));
                        }
                    }
                    Ok(Message::Close(frame)) => {
                        let reason = frame
                            .as_ref()
                            .map(|f| {
                                bounded_destination_string(
                                    &f.reason,
                                    MAX_DESTINATION_ERROR_MESSAGE_BYTES,
                                )
                            })
                            .unwrap_or_default();
                        return Err(ConnectError::Retryable(format!(
                            "host closed during hello: {reason}"
                        )));
                    }
                    Ok(_) => continue,
                    Err(e) => {
                        return Err(ConnectError::Retryable(format!("host read failed: {e}")))
                    }
                }
            }
            Err(ConnectError::Retryable(
                "host closed during hello".to_string(),
            ))
        })
        .await
        .map_err(|_| ConnectError::Retryable("host hello timed out".to_string()))??;
        let server_id = info["serverId"]
            .as_str()
            .filter(|id| {
                !id.is_empty()
                    && id.len() <= MAX_DESTINATION_SERVER_ID_BYTES
                    && !id.chars().any(|c| c.is_control())
            })
            .ok_or_else(|| {
                ConnectError::Fatal("host server_info has no usable serverId".to_string())
            })?
            .to_string();
        if server_id == self.self_server_id {
            return Err(ConnectError::Fatal(
                "host registration points at this daemon (self)".to_string(),
            ));
        }
        // Capability check: destination must speak dotted RPCs. An
        // older destination retries with backoff so it comes online
        // once updated (docs/connected-hosts.md).
        if info["features"]["dottedRpc"] != true {
            return Err(ConnectError::Retryable(
                "host does not advertise dottedRpc; update the destination daemon".to_string(),
            ));
        }
        // Pin or verify identity. A changed identity is fatal until
        // the user explicitly replaces it.
        self.registry
            .pin_server_id_if_target_async(
                registration.registration_id.clone(),
                server_id.clone(),
                registration.target.clone(),
            )
            .await
            .map_err(|e| ConnectError::Fatal(e.to_string()))?;
        let permissions = bounded_destination_permissions(&info);
        let multiplexing = info["features"]["hostMultiplexing"] == true;
        let (tx, mut rx) = mpsc::channel::<QueuedFrame>(MAX_QUEUED_FRAMES);
        let budget = Arc::new(StdMutex::new(
            agents_host::host_transport_budget::HostTransportBudget::new(
                self.transport_budget_limit,
            ),
        ));
        let (close_tx, mut close_rx) = tokio::sync::watch::channel(false);
        let link = Arc::new(Link {
            target: registration.target.clone(),
            tx,
            budget,
            reply_budget: RetainedReplyBudget::new(self.reply_budget_limit_per_link),
            reply_budget_global: self.reply_budget_global.clone(),
            state: StdMutex::new(LinkState::new()),
            server_id,
            permissions,
            multiplexing,
            transport_child,
            close_tx,
        });
        let writer_link = link.clone();
        tokio::spawn(async move {
            loop {
                let frame = tokio::select! {
                    biased;
                    _ = close_rx.changed() => {
                        if *close_rx.borrow() {
                            let _ = tokio::time::timeout(
                                WRITE_TIMEOUT,
                                write.send(Message::Close(None)),
                            )
                            .await;
                            break;
                        }
                        continue;
                    }
                    frame = rx.recv() => match frame {
                        Some(frame) => frame,
                        None => break,
                    },
                };
                let QueuedFrame {
                    message,
                    reservation,
                } = frame;
                let result = tokio::time::timeout(WRITE_TIMEOUT, write.send(message)).await;
                // Release after the write attempt, success or not:
                // the bytes are no longer buffered by this link.
                // Dropping the RAII reservation is synchronous;
                // frames still queued when this writer exits
                // release the same way when `rx` drops.
                drop(reservation);
                match result {
                    Ok(Ok(())) => {}
                    _ => break,
                }
            }
            HostLinkManager::close_link(&writer_link, "host link lost (outcome unknown)").await;
        });
        // Keepalive: ping on an interval so a silently dead peer is
        // noticed by the reader timeout below instead of hanging a
        // later call. Stops when the link is marked dead.
        let keepalive_link = link.clone();
        let keepalive_interval = self.policy.keepalive_interval;
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(keepalive_interval);
            ticker.tick().await; // first tick is immediate; skip it
            loop {
                ticker.tick().await;
                if !keepalive_link.is_alive() {
                    break;
                }
                // Full queue: skip this ping (see
                // `control_send_is_fatal`); only a closed
                // queue — writer gone — kills the link.
                if control_send_is_fatal(
                    &keepalive_link
                        .tx
                        .try_send(QueuedFrame::control(Message::Ping(Vec::new().into()))),
                ) {
                    HostLinkManager::close_link(
                        &keepalive_link,
                        "host link lost (outcome unknown)",
                    )
                    .await;
                    break;
                }
            }
        });
        let reader_link = link.clone();
        let keepalive_timeout = self.policy.keepalive_timeout;
        let parse_budget = agents_core::parse_budget::shared_parse_budget();
        tokio::spawn(async move {
            let mut unsolicited = UnsolicitedWindow::default();
            loop {
                // Any inbound frame (text, pong, binary) proves the
                // peer is alive and re-arms the timeout.
                let frame = match tokio::time::timeout(keepalive_timeout, read.next()).await {
                    Ok(Some(Ok(frame))) => frame,
                    _ => break,
                };
                match frame {
                    Message::Text(text) => {
                        let text_len = text.len();
                        // Charge parse expansion before parsing,
                        // solicited replies included; refusal
                        // drops the link outcome-unknown rather
                        // than expand past the shared budget.
                        // The parse guard releases after handoff
                        // below, but a solicited payload first
                        // charges the retained-reply budget
                        // (per-link + global), whose guard
                        // travels with the tree until the
                        // consumer drops it — handoff is not
                        // where retention ends.
                        let Some(parse_guard) = charge_host_frame_parse(&parse_budget, &text)
                        else {
                            break;
                        };
                        let Ok(value) = serde_json::from_str::<Value>(&text) else {
                            if !unsolicited.charge(text_len, std::time::Instant::now()) {
                                break;
                            }
                            continue;
                        };
                        // Destination closed one virtual channel
                        // (`{type:"session",channelId,closed:true}`,
                        // e.g. its outbound budget tripped): fail
                        // that channel's pending calls
                        // outcome-unknown and drop its LRU entry
                        // so the next call re-admits fresh.
                        // Ignoring this frame left settle-answered
                        // calls hanging with no deadline and the
                        // dead channel tracked as admitted. The
                        // physical link and sibling channels stay
                        // up. A malformed channelId closes nothing.
                        if value["type"] == "session" && value["closed"] == true {
                            if !unsolicited.charge(text_len, std::time::Instant::now()) {
                                break;
                            }
                            if let Some(channel_id) = value["channelId"].as_str().filter(|id| {
                                !id.is_empty()
                                    && id.len() <= 8192
                                    && !id.chars().any(|c| c.is_control())
                            }) {
                                let reason = bounded_destination_string(
                                    value["reason"].as_str().unwrap_or(""),
                                    256,
                                );
                                let message = if reason.is_empty() {
                                    "host channel closed (outcome unknown)".to_string()
                                } else {
                                    format!("host channel closed (outcome unknown): {reason}")
                                };
                                for tx in reader_link.handle_channel_closed(channel_id) {
                                    let _ = tx.send(Err(message.clone()));
                                }
                            }
                            continue;
                        }
                        // Virtual-session channel envelope: the
                        // correlated reply is the inner message.
                        // Borrow it and check the pending map
                        // before moving anything: an unsolicited
                        // or duplicate destination frame (up to
                        // the 100 MiB frame limit) must not make
                        // the reader retain a payload nobody waits
                        // for. The borrow ends before the payload
                        // is moved out by value (no clone).
                        let pending = {
                            let envelope_channel = if value["type"] == "session" {
                                value["channelId"].as_str()
                            } else {
                                None
                            };
                            let inner =
                                if value["type"] == "session" && value.get("message").is_some() {
                                    &value["message"]
                                } else {
                                    &value
                                };
                            let Some(request_id) = inner["requestId"].as_str() else {
                                if !unsolicited.charge(text_len, std::time::Instant::now()) {
                                    break;
                                }
                                continue;
                            };
                            match reader_link.take_pending_for_channel(request_id, envelope_channel)
                            {
                                None => None,
                                Some(tx) => {
                                    let rpc_error = if inner["type"] == "rpc_error" {
                                        Some(format!(
                                            "{}: {}",
                                            bounded_destination_string(
                                                inner["error"]["code"]
                                                    .as_str()
                                                    .unwrap_or("rpc_error"),
                                                MAX_DESTINATION_ERROR_CODE_BYTES,
                                            ),
                                            bounded_destination_string(
                                                inner["error"]["message"].as_str().unwrap_or(""),
                                                MAX_DESTINATION_ERROR_MESSAGE_BYTES,
                                            )
                                        ))
                                    } else {
                                        None
                                    };
                                    Some((tx, rpc_error))
                                }
                            }
                        };
                        match pending {
                            None => {
                                if !unsolicited.charge(text_len, std::time::Instant::now()) {
                                    break;
                                }
                            }
                            Some((tx, Some(error))) => {
                                // Bounded code/message strings
                                // only; no retained tree, no
                                // retained-reply charge.
                                let _ = tx.send(Err(error));
                            }
                            Some((tx, None)) => {
                                // Charge the retained tree
                                // before handoff. Refusal
                                // discards this reply only —
                                // typed `resource_limit`, and
                                // outcome unknown because the
                                // destination already ran the
                                // RPC; claiming it never ran
                                // would invite a duplicate
                                // mutation on retry. The link
                                // and sibling calls stay up,
                                // unlike a parse-budget refusal.
                                // A waiter already gone
                                // (timeout/abort) drops the
                                // payload and guard with the
                                // failed send, releasing both
                                // accounts.
                                let charge =
                                    retained_reply_charge(parse_guard.charged_bytes(), text_len);
                                match try_retain_reply(
                                    &reader_link.reply_budget,
                                    &reader_link.reply_budget_global,
                                    charge,
                                ) {
                                    Some(retained) => {
                                        let _ = tx.send(Ok(HostReply {
                                            value: take_reply_payload(value),
                                            retained,
                                        }));
                                    }
                                    None => {
                                        let _ = tx.send(Err(format!(
                                            "{}: host reply retained-byte budget exceeded \
                                             ({charge} bytes charged against the per-link/global \
                                             retained-reply budget); reply discarded \
                                             (outcome unknown)",
                                            agents_host::host_transport_budget::HOST_TRANSPORT_BUDGET_LIMIT_CODE
                                        )));
                                    }
                                }
                            }
                        }
                    }
                    // Answer pings explicitly: with a split sink/stream
                    // tungstenite's auto-pong only flushes on the next
                    // outbound write, which an idle link may not have.
                    Message::Ping(payload) => {
                        if !unsolicited.charge(payload.len() + 64, std::time::Instant::now()) {
                            break;
                        }
                        // Same coalesce rule as keepalive: a
                        // full queue drops this pong (the peer
                        // pings again), only a closed queue
                        // ends the reader.
                        if control_send_is_fatal(
                            &reader_link
                                .tx
                                .try_send(QueuedFrame::control(Message::Pong(payload))),
                        ) {
                            break;
                        }
                    }
                    Message::Close(_) => break,
                    Message::Binary(data) => {
                        if !unsolicited.charge(data.len(), std::time::Instant::now()) {
                            break;
                        }
                    }
                    Message::Pong(data) => {
                        if !unsolicited.charge(data.len() + 64, std::time::Instant::now()) {
                            break;
                        }
                    }
                    _ => continue,
                }
            }
            HostLinkManager::close_link(&reader_link, "host link lost (outcome unknown)").await;
        });
        Ok(link)
    }

    /// Drop the cached link for a registration (host
    /// remove/update/disable): mark it dead, close the socket,
    /// kill any SSH transport, and fail pending calls. The next
    /// call reconnects from the saved registration — or fails if
    /// it is gone/disabled. Also drops the connect gate when the
    /// map holds its sole strong reference.
    ///
    /// Abort-safe: the body has no await point. Removal,
    /// close-state (dead + pending drain), close signal, and
    /// the synchronous transport group-kill all happen before
    /// this future can be dropped at an await, so an aborted
    /// caller cannot leave the link up or its transport
    /// orphaned. (The async close path additionally awaited
    /// the transport reap; here the group-kill is synchronous
    /// and tokio's orphan queue reaps the child.)
    pub async fn invalidate(&self, registration_id: &str) {
        let link = self
            .links
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(registration_id);
        if let Some(link) = link {
            link.close_sync("host registration changed (outcome unknown)");
        }
        let mut gates = self
            .connect_gates
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(gate) = gates.get(registration_id) {
            // Prune only when the map holds the sole strong ref.
            // `try_lock` succeeding is not enough: a caller may
            // have cloned the gate and be about to lock it, and
            // removing the entry then lets the next caller mint a
            // second gate — two concurrent connects for one
            // registration.
            if Arc::strong_count(gate) == 1 {
                gates.remove(registration_id);
            }
        }
    }

    /// The single close path for every death cause (writer,
    /// keepalive, reader, invalidate, disconnect_all):
    /// idempotent — mark dead + drain pending atomically,
    /// signal writer, kill transport, fail the drained calls
    /// with outcome-unknown. A death that only flipped
    /// `alive` left pending calls hanging until the reader
    /// keepalive timeout.
    async fn close_link(link: &Arc<Link>, reason: &str) {
        // Mark dead + drain first, atomically: a call racing
        // this close either inserted before (and is drained
        // here) or is refused by `insert_pending` afterwards.
        // The old order (flip `alive`, drain later, under
        // separate locks) let a call insert after the drain
        // and hang on a dead link.
        let pending = link.close_state();
        // Signal, not a queued frame: a full outbound queue
        // must not starve the close.
        let _ = link.close_tx.send(true);
        kill_transport(&link.transport_child).await;
        for tx in pending {
            let _ = tx.send(Err(reason.to_string()));
        }
    }

    /// Cached link, only while the saved registration still
    /// exists, is enabled, and still points at the same target.
    /// A registration edited behind this manager's back (CLI,
    /// another process) therefore never rides a stale link.
    async fn cached_link(&self, registration_id: &str) -> Option<Arc<Link>> {
        let link = self
            .links
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(registration_id)
            .cloned()?;
        if !link.is_alive() {
            return None;
        }
        match self
            .registry
            .get_internal_async(registration_id.to_string())
            .await
        {
            Ok(Some(registration))
                if registration.enabled && registration.target == link.target =>
            {
                Some(link)
            }
            _ => None,
        }
    }

    /// Publish a freshly connected link only if it is still
    /// current at insert time: the disconnect epoch still
    /// equals the one captured when the connect started, and
    /// the saved registration still exists, is enabled, and
    /// still points at the link's target.
    ///
    /// The registry recheck runs as a snapshot taken off
    /// the links lock (blocking pool), then revalidated
    /// under the lock against the registry generation and
    /// the `hosts.json` fingerprint — the links lock itself
    /// is held only for the epoch check, one `stat`, and
    /// the map insert. Holding it across the registry read
    /// stalled every links operation (revocation included)
    /// behind a registry mutation queued on the
    /// cross-process flock (up to 10s on the registry
    /// mutex). Atomicity against the two drain paths is
    /// preserved: `disconnect_all` bumps the epoch before
    /// it drains under this lock, so the under-lock epoch
    /// check either sees the bump or the insert lands first
    /// and the drain takes this link too. A registry commit
    /// bumps the generation and rename-replaces the file
    /// before the caller's `invalidate` drains under this
    /// lock, so revalidation either sees the commit (and
    /// the retry re-snapshots the new state) or the publish
    /// lands first and the drain that follows removes it.
    /// External edits move the fingerprint the same way.
    /// Retries are bounded; under continuous registry churn
    /// the publish falls back to the under-lock sync
    /// recheck. Returns whether the link was published; the
    /// caller closes it on `false`.
    async fn insert_link_if_current(
        &self,
        registration_id: &str,
        link: &Arc<Link>,
        epoch: u64,
    ) -> bool {
        for _ in 0..3 {
            let snapshot = match self
                .registry
                .get_internal_snapshot_async(registration_id.to_string())
                .await
            {
                Ok(snapshot) => snapshot,
                Err(_) => return false,
            };
            #[cfg(test)]
            self.await_insert_snapshot_gate().await;
            let mut links = self
                .links
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if self
                .disconnect_epoch
                .load(std::sync::atomic::Ordering::SeqCst)
                != epoch
            {
                return false;
            }
            if snapshot.stable
                && self.registry.generation() == snapshot.generation
                && self.registry.file_fingerprint() == snapshot.fingerprint
            {
                return match snapshot.registration {
                    Some(registration)
                        if registration.enabled && registration.target == link.target =>
                    {
                        links.insert(registration_id.to_string(), link.clone());
                        true
                    }
                    _ => false,
                };
            }
            // The registry moved under the snapshot: drop
            // the lock and re-snapshot the new state.
        }
        let mut links = self
            .links
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self
            .disconnect_epoch
            .load(std::sync::atomic::Ordering::SeqCst)
            != epoch
        {
            return false;
        }
        match self.registry.get_internal(registration_id) {
            Ok(Some(registration))
                if registration.enabled && registration.target == link.target => {}
            _ => return false,
        }
        links.insert(registration_id.to_string(), link.clone());
        true
    }

    async fn link_for(&self, registration_id: &str) -> Result<Arc<Link>, String> {
        let epoch = self
            .disconnect_epoch
            .load(std::sync::atomic::Ordering::SeqCst);
        if let Some(link) = self.cached_link(registration_id).await {
            return Ok(link);
        }
        // Only existing registrations get a connect gate, and the
        // gate map is bounded by the registration cap: probing
        // arbitrary ids cannot grow it without bound.
        let registration = self
            .registry
            .get_internal_async(registration_id.to_string())
            .await
            .map_err(|e| e.to_string())?
            .ok_or_else(|| format!("no host registration '{registration_id}'"))?;
        if !registration.enabled {
            self.invalidate(registration_id).await;
            return Err(format!("host '{}' is disabled", registration.source_key));
        }
        // Gate-prune snapshot, read off-executor before the gate
        // map lock (no file IO under it). A registration added
        // after this snapshot is not pruned against; the
        // strong-count check in the prune still protects any
        // gate a caller has cloned.
        let existing_ids: HashSet<String> = self
            .registry
            .list_async()
            .await
            .map(|hosts| hosts.into_iter().map(|h| h.registration_id).collect())
            .unwrap_or_default();
        let gate = {
            let mut gates = self
                .connect_gates
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if !gates.contains_key(registration_id)
                && gates.len() >= agents_core::MAX_HOST_REGISTRATIONS
            {
                // Prune gates for registrations that no longer
                // exist (and are not mid-connect) before refusing.
                gates.retain(|id, gate| existing_ids.contains(id) || Arc::strong_count(gate) > 1);
                if gates.len() >= agents_core::MAX_HOST_REGISTRATIONS {
                    return Err("too many host connect gates".to_string());
                }
            }
            gates
                .entry(registration_id.to_string())
                .or_insert_with(|| Arc::new(Mutex::new(())))
                .clone()
        };
        let _guard = gate.lock().await;
        if let Some(link) = self.cached_link(registration_id).await {
            return Ok(link);
        }
        let stale = self
            .links
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(registration_id);
        if let Some(stale) = stale {
            Self::close_link(&stale, "host link replaced (outcome unknown)").await;
        }
        // Re-read under the gate: the registration may have been
        // removed/disabled/retargeted while this caller waited.
        let registration = self
            .registry
            .get_internal_async(registration_id.to_string())
            .await
            .map_err(|e| e.to_string())?
            .ok_or_else(|| format!("no host registration '{registration_id}'"))?;
        if !registration.enabled {
            return Err(format!("host '{}' is disabled", registration.source_key));
        }
        let max_attempts = self.policy.max_attempts.max(1);
        let mut attempt = 0;
        loop {
            attempt += 1;
            match self.connect(&registration).await {
                Ok(link) => {
                    // The link's writer/keepalive/reader tasks
                    // are already running, but the map does not
                    // own it yet: a caller aborted before the
                    // insert below would leak a link
                    // `invalidate` / `disconnect_all` cannot
                    // reach. The guard closes it synchronously
                    // on drop and is disarmed only after the
                    // insert.
                    let mut connect_guard = ConnectGuard::new(link.clone());
                    #[cfg(test)]
                    self.await_connect_registration_gate().await;
                    // Removed/disabled/retargeted mid-connect,
                    // or a disconnect across the connect: do
                    // not cache a link that no longer matches
                    // its registration / epoch. The publish
                    // revalidates its registry snapshot under
                    // the links lock (see
                    // `insert_link_if_current`).
                    if self
                        .insert_link_if_current(registration_id, &link, epoch)
                        .await
                    {
                        connect_guard.disarm();
                        return Ok(link);
                    }
                    Self::close_link(
                        &link,
                        "host registration changed during connect (outcome unknown)",
                    )
                    .await;
                    connect_guard.disarm();
                    return Err(format!(
                        "host registration '{registration_id}' changed during connect"
                    ));
                }
                Err(ConnectError::Retryable(message)) if attempt < max_attempts => {
                    tokio::time::sleep(self.policy.backoff_for_retry(attempt - 1)).await;
                    let _ = message;
                }
                Err(error) => return Err(error.message()),
            }
        }
    }

    /// Connect (or reuse) and report destination identity + link grants.
    pub async fn probe(&self, registration_id: &str) -> Result<Value, String> {
        validate_call_envelope(registration_id, "host.probe", &Value::Null)?;
        let mut link = self.link_for(registration_id).await?;
        // Recheck alive at report time: the link can die
        // between `link_for`'s cached-link check (or a fresh
        // connect) and here, and reporting `connected` for a
        // just-died link sends callers at a dead host. Retry
        // once — `link_for` refuses the dead cached link and
        // reconnects — then fail rather than report a second
        // corpse as connected.
        if !link.is_alive() {
            link = self.link_for(registration_id).await?;
            if !link.is_alive() {
                return Err("host link lost (outcome unknown)".to_string());
            }
        }
        Ok(json!({
            "registrationId": registration_id,
            "serverId": link.server_id,
            "permissions": link.permissions,
            "status": "connected",
            "multiplexing": link.multiplexing,
        }))
    }

    /// Forward one allowlisted dotted RPC. Caller must hold the RPC's
    /// permission; the destination enforces the link principal's.
    /// The reply carries its retained-byte charge
    /// ([`HostReply`]): hold it until the payload is consumed.
    /// A reply that does not fit the retained-reply budget
    /// fails `resource_limit` with outcome unknown (the
    /// destination already ran the RPC) and the link stays up.
    pub async fn call(
        &self,
        registration_id: &str,
        rpc: &str,
        params: Value,
        caller_permissions: &HashSet<String>,
        caller_producer: &str,
    ) -> Result<HostReply, String> {
        self.call_gated(
            registration_id,
            rpc,
            params,
            caller_permissions,
            caller_producer,
            None,
        )
        .await
    }

    /// [`Self::call`] behind the issuing session's authority
    /// epoch (the daemon `host.call` path): the snapshot was
    /// captured atomically with the caller grants, and is
    /// rechecked synchronously after the connect wait,
    /// before the frame is serialized, and immediately
    /// before it is queued (`try_send`). Eviction/
    /// attenuation aborts the handler task, but an abort
    /// only lands at an await point — a handler already past
    /// its last await runs the synchronous admission →
    /// serialize → `try_send` segment to completion, so
    /// without the predicate a forwarded mutation could
    /// still queue after its session was evicted. A refusal
    /// queues nothing and never closes the (shared,
    /// producer+grant-scoped) virtual channel: other calls
    /// on it are not this call's to end. `None` is the
    /// unguarded local/MCP path.
    pub async fn call_gated(
        &self,
        registration_id: &str,
        rpc: &str,
        params: Value,
        caller_permissions: &HashSet<String>,
        caller_producer: &str,
        authority: Option<agents_core::AuthorityEpochSnapshot>,
    ) -> Result<HostReply, String> {
        let authority_current = || {
            authority
                .as_ref()
                .is_none_or(|snapshot| snapshot.is_current())
        };
        let authority_changed = || {
            "permission_denied: session authority changed before the forwarded call was sent"
                .to_string()
        };
        // Already stale at entry: refuse before connecting
        // a link on the dead session's behalf.
        if !authority_current() {
            return Err(authority_changed());
        }
        validate_call_envelope(registration_id, rpc, &params)?;
        let required = forwarded_rpc_permission(rpc)
            .ok_or_else(|| format!("RPC '{rpc}' is not forwardable to a connected host"))?;
        if !caller_permissions.contains(required) {
            return Err(format!(
                "permission_denied: caller lacks '{required}' required by '{rpc}'"
            ));
        }
        // Destination caps originServerId/originProducer at
        // 1..=128 bytes with no controls and rejects the
        // envelope with an uncorrelated invalid_channel frame:
        // the pending call would hang (forever for
        // settle-answered RPCs). Fail locally instead.
        for (field, value) in [
            ("originServerId", self.self_server_id.as_str()),
            ("originProducer", caller_producer),
        ] {
            if value.is_empty() || value.len() > 128 || value.chars().any(|c| c.is_control()) {
                return Err(format!(
                    "invalid_request: {field} must be 1..=128 bytes without control characters"
                ));
            }
        }
        let link = self.link_for(registration_id).await?;
        // The connect wait above is the long await an
        // eviction can land in: refuse before admission, so
        // a stale call neither evicts an idle channel nor
        // queues anything. Rechecked again before serialize
        // and before `try_send` below (the synchronous
        // segment an abort cannot interrupt).
        if !authority_current() {
            return Err(authority_changed());
        }
        // Grant intersection: the link principal's authority bounds
        // every routed scope sharing this physical link. A caller
        // grant the link does not hold never reaches the wire.
        let effective = intersect_grants(caller_permissions, &link.permissions);
        if !effective.iter().any(|permission| permission == required) {
            return Err(format!(
                "permission_denied: link principal lacks '{required}' required by '{rpc}'                  (effective grants: {})",
                if effective.is_empty() {
                    "none".to_string()
                } else {
                    effective.join(", ")
                }
            ));
        }
        if !link.multiplexing {
            let mut link_sorted = link.permissions.clone();
            link_sorted.sort();
            link_sorted.dedup();
            if effective != link_sorted {
                return Err(
                    "permission_denied: destination does not support host multiplexing; \
                     plain forwarding would widen caller grants to the full link principal"
                        .to_string(),
                );
            }
        }
        let request_id = uuid::Uuid::new_v4().to_string();
        let (tx, rx) = oneshot::channel();
        // Multiplexed destinations admit one virtual session per
        // (producer, effective grant set) on this physical link;
        // the channel envelope carries the attenuated grants so
        // the destination scopes the session to caller ∩ link,
        // never wider. Producers sharing a link never share a
        // virtual session, so their source-key namespaces and
        // subscriptions stay isolated on B.
        let channel_id = link.multiplexing.then(|| {
            let readable = format!(
                "routed:{}:{}",
                percent_encode_component(caller_producer),
                effective.join(",")
            );
            if readable.len() <= 256 {
                readable
            } else {
                // Destination caps channelId at 256 bytes; a
                // percent-encoded producer plus a long grant
                // list exceeds it and the uncorrelated reject
                // would hang the call. Digest the identity
                // instead — deterministic per (producer,
                // grant set), no truncation collisions.
                format!(
                    "routed:sha256:{}",
                    agents_core::creation_request_hash(&[caller_producer, &effective.join(","),])
                )
            }
        });
        // Build the frame by moving params (no payload clone)
        // and reserve its serialized bytes against the
        // 256 MiB transport budget before admission,
        // eviction, or serialization: overflow is a
        // `resource_limit` refusal for this call only, with
        // nothing admitted, evicted, queued, or copied — the
        // link stays alive for calls that fit once the queue
        // drains. The reservation is RAII over a synchronous
        // mutex and every path below up to `try_send` is
        // synchronous, so aborting this call at any later
        // await (or while it waits for its reply, once the
        // queued frame owns the reservation) cannot leak it.
        // Epoch predicate before pricing (a maximum-size
        // frame is real work to spend on a dead session),
        // before serializing, and again immediately before
        // `try_send` below: no await separates that last
        // check from the queueing, so an eviction that
        // already bumped the epoch refuses instead of
        // landing the mutation.
        if !authority_current() {
            return Err(authority_changed());
        }
        let message = build_forwarded_message(rpc, &request_id, params);
        let frame = match &channel_id {
            Some(channel_id) => build_forwarded_frame(
                channel_id,
                effective,
                &self.self_server_id,
                caller_producer,
                message,
            ),
            None => message,
        };
        let (reservation, frame_len) = match BudgetReservation::reserve_frame(&link.budget, &frame)
        {
            Ok(reserved) => reserved,
            Err(message) => {
                return Err(format!(
                    "{}: {message}",
                    agents_host::host_transport_budget::HOST_TRANSPORT_BUDGET_LIMIT_CODE
                ));
            }
        };
        // Atomic with close and with channel-close handling (see
        // `Link::insert_pending_on_channel`): the link may have
        // died after `link_for` returned it, and inserting into a
        // drained pending map would hang this call — forever for
        // settle-answered RPCs. Admission tracks channels LRU
        // and evicts the oldest *idle* one before the destination
        // cap (64/link) exhausts, so a long-lived link serving
        // many producers does not fail every new producer forever;
        // if every tracked channel is busy this call is refused
        // instead of aborting another producer's in-flight call.
        let admission = match link.insert_pending_on_channel(
            request_id.clone(),
            tx,
            channel_id.clone(),
        ) {
            Ok(admission) => admission,
            Err(PendingInsertError::Closed) => {
                return Err("host link lost before send (outcome unknown)".to_string());
            }
            Err(PendingInsertError::Busy) => {
                return Err(format!(
                    "host link busy: {MAX_PENDING_CALLS} forwarded calls already in flight"
                ));
            }
            Err(PendingInsertError::ChannelsBusy) => {
                return Err(format!(
                    "{}: host link channels busy: all {MAX_LINK_CHANNELS} virtual channels have calls in flight; retry once one idles",
                    agents_host::host_transport_budget::HOST_TRANSPORT_BUDGET_LIMIT_CODE
                ));
            }
        };
        let _pending_guard = PendingGuard {
            link: link.clone(),
            request_id: request_id.clone(),
        };
        if !authority_current() {
            // Refused before the eviction close queued:
            // restore the evicted channel, queue nothing,
            // and leave this call's own (shared) channel
            // exactly as it was.
            link.rollback_admission(&request_id, channel_id.as_deref(), &admission, true);
            return Err(authority_changed());
        }
        if let Some((oldest, _generation)) = &admission.evicted {
            let close_frame = json!({
                "type": "session",
                "channelId": oldest,
                "close": true,
            });
            if link
                .tx
                .try_send(QueuedFrame::control(Message::Text(
                    close_frame.to_string().into(),
                )))
                .is_err()
            {
                // The eviction close never queued: restore the
                // evicted channel (the destination still holds
                // it) and roll this admission back.
                link.rollback_admission(&request_id, channel_id.as_deref(), &admission, true);
                return Err(format!(
                    "{}: host link outbound queue full ({MAX_QUEUED_FRAMES} frames)",
                    agents_host::host_transport_budget::HOST_TRANSPORT_BUDGET_LIMIT_CODE
                ));
            }
        }
        // The destination may have closed this channel while the
        // eviction frame queued: its pending entry is already
        // failed outcome-unknown, so do not queue an envelope
        // that would silently re-admit a channel nobody tracks.
        if !link.pending_contains(&request_id) {
            link.rollback_admission(&request_id, channel_id.as_deref(), &admission, false);
            return Err(if channel_id.is_some() {
                "host channel closed (outcome unknown)".to_string()
            } else {
                "host link lost before send (outcome unknown)".to_string()
            });
        }
        if !authority_current() {
            drop(reservation);
            link.rollback_admission(&request_id, channel_id.as_deref(), &admission, false);
            return Err(authority_changed());
        }
        // Serialize only now, under the reservation taken
        // above; drop the tree as soon as the text exists so
        // the two never sit retained together past this
        // synchronous segment.
        let frame_text = frame.to_string();
        debug_assert_eq!(frame_text.len(), frame_len);
        drop(frame);
        // Channel may have closed while the frame was built:
        // never queue an envelope for a failed call. Dropping
        // the reservation releases it synchronously.
        if !link.pending_contains(&request_id) {
            drop(reservation);
            link.rollback_admission(&request_id, channel_id.as_deref(), &admission, false);
            return Err("host channel closed (outcome unknown)".to_string());
        }
        if !authority_current() {
            drop(reservation);
            link.rollback_admission(&request_id, channel_id.as_deref(), &admission, false);
            return Err(authority_changed());
        }
        match link.tx.try_send(QueuedFrame {
            message: Message::Text(frame_text.into()),
            reservation: Some(reservation),
        }) {
            Ok(()) => {
                if let Some(channel_id) = &channel_id {
                    link.mark_channel_announced(channel_id, admission.channel_generation);
                }
            }
            Err(mpsc::error::TrySendError::Full(frame)) => {
                // Queue-count bound hit, same contract as the byte
                // budget: refuse this call, keep the link. The
                // refused frame drops here, releasing its
                // reservation with no await to abort at.
                drop(frame);
                link.rollback_admission(&request_id, channel_id.as_deref(), &admission, false);
                return Err(format!(
                    "{}: host link outbound queue full ({MAX_QUEUED_FRAMES} frames)",
                    agents_host::host_transport_budget::HOST_TRANSPORT_BUDGET_LIMIT_CODE
                ));
            }
            Err(mpsc::error::TrySendError::Closed(frame)) => {
                drop(frame);
                link.rollback_admission(&request_id, channel_id.as_deref(), &admission, false);
                // Writer is gone: run the single close path so
                // every other pending call fails now too, instead
                // of only flipping `alive` and leaving them to
                // the reader keepalive timeout.
                Self::close_link(&link, "host link lost (outcome unknown)").await;
                return Err("host link lost before send (outcome unknown)".to_string());
            }
        }
        // Long RPCs wait without a per-call deadline:
        // the keepalive reader fails this pending call if the
        // link actually dies, so a healthy long turn is never
        // misreported as a timeout (see `call_timeout`).
        match call_timeout(rpc, self.call_timeout) {
            Some(deadline) => match tokio::time::timeout(deadline, rx).await {
                Ok(Ok(result)) => result,
                Ok(Err(_)) => Err("host link lost (outcome unknown)".to_string()),
                Err(_) => {
                    link.remove_pending(&request_id);
                    Err(format!("host RPC '{rpc}' timed out (outcome unknown)"))
                }
            },
            None => match rx.await {
                Ok(result) => result,
                Err(_) => Err("host link lost (outcome unknown)".to_string()),
            },
        }
    }

    pub async fn disconnect_all(&self) {
        self.disconnect_epoch
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let links: Vec<Arc<Link>> = self
            .links
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .drain()
            .map(|(_, l)| l)
            .collect();
        for link in links {
            Self::close_link(&link, "host link disconnected (outcome unknown)").await;
        }
    }

    /// Resolve a learned destination `serverId` (pinned on first
    /// connection, see `probe`) to its registration id. Consumers
    /// select hosts by `serverId`; management uses `registrationId`.
    /// Unknown ids are an error — never a silent local fallback.
    pub fn resolve_registration_id(&self, server_id: &str) -> Result<String, String> {
        if server_id == self.self_server_id {
            return Err("serverId selects this daemon; omit it for local calls".to_string());
        }
        let hosts = self.registry.list().map_err(|e| e.to_string())?;
        Self::registration_id_for_server_id(hosts, server_id)
    }

    /// [`Self::resolve_registration_id`] with the registry read
    /// on the blocking pool, for async callers.
    pub async fn resolve_registration_id_async(&self, server_id: &str) -> Result<String, String> {
        if server_id == self.self_server_id {
            return Err("serverId selects this daemon; omit it for local calls".to_string());
        }
        let hosts = self
            .registry
            .list_async()
            .await
            .map_err(|e| e.to_string())?;
        Self::registration_id_for_server_id(hosts, server_id)
    }

    fn registration_id_for_server_id(
        hosts: Vec<agents_core::HostView>,
        server_id: &str,
    ) -> Result<String, String> {
        hosts
            .into_iter()
            .find(|h| h.server_id.as_deref() == Some(server_id))
            .map(|h| h.registration_id)
            .ok_or_else(|| {
                format!(
                    "no connected host with serverId '{server_id}'; \
                     register and probe it first (host.probe pins the identity), \
                     then discover ids with list_hosts"
                )
            })
    }

    /// Forward one allowlisted RPC to the host selected by learned
    /// `serverId`. Same authority intersection as [`Self::call`].
    pub async fn call_by_server_id(
        &self,
        server_id: &str,
        rpc: &str,
        params: Value,
        caller_permissions: &HashSet<String>,
        caller_producer: &str,
    ) -> Result<HostReply, String> {
        // Same envelope bounds as `call` (serverId is echoed
        // in the unknown-host error), checked before the
        // registry read.
        validate_call_envelope(server_id, rpc, &params)
            .map_err(|e| e.replace("registrationId", "serverId"))?;
        let registration_id = self.resolve_registration_id_async(server_id).await?;
        self.call(
            &registration_id,
            rpc,
            params,
            caller_permissions,
            caller_producer,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agents_core::{HostRegistry, HostTarget};

    #[test]
    fn ssh_child_env_strip_records_removals() {
        let mut command = tokio::process::Command::new("ssh");
        strip_ssh_child_env(&mut command);
        for key in ["PASEO_PASSWORD", "GH_TOKEN", "OPENAI_API_KEY"] {
            assert!(
                command
                    .as_std()
                    .get_envs()
                    .any(|(k, v)| k == key && v.is_none()),
                "{key} removal not recorded"
            );
        }
    }

    fn manager(home: &std::path::Path) -> HostLinkManager {
        HostLinkManager::new(Arc::new(HostRegistry::new(home)), "self-server".to_string())
    }

    #[test]
    fn resolve_by_pinned_server_id() {
        let home = tempfile::tempdir().unwrap();
        let registry = HostRegistry::new(home.path());
        let view = registry
            .add(
                "producer",
                "dest",
                None,
                HostTarget {
                    kind: "direct".into(),
                    url: "ws://127.0.0.1:9".into(),
                    credential: None,
                    auth_kind: None,
                    extra: Default::default(),
                },
                false,
            )
            .unwrap();
        let links = manager(home.path());
        // Not probed yet: identity not learned, resolution fails
        // explicitly instead of falling back to local.
        assert!(links.resolve_registration_id("dest-server").is_err());
        registry
            .pin_server_id(&view.registration_id, "dest-server", false)
            .unwrap();
        assert_eq!(
            links.resolve_registration_id("dest-server").unwrap(),
            view.registration_id
        );
        assert!(links.resolve_registration_id("unknown").is_err());
        assert!(links.resolve_registration_id("self-server").is_err());
    }

    /// Bare link for state/guard tests: no writer/reader tasks,
    /// the outbound receiver is dropped.
    fn test_link() -> Arc<Link> {
        let (tx, _rx) = mpsc::channel(1);
        Arc::new(Link {
            target: HostTarget {
                kind: "direct".into(),
                url: "ws://127.0.0.1:9".into(),
                credential: None,
                auth_kind: None,
                extra: Default::default(),
            },
            tx,
            budget: Arc::new(StdMutex::new(
                agents_host::host_transport_budget::HostTransportBudget::new(
                    agents_host::host_transport_budget::DEFAULT_HOST_TRANSPORT_BUDGET_LIMIT,
                ),
            )),
            reply_budget: RetainedReplyBudget::new(MAX_RETAINED_REPLY_BYTES_PER_LINK),
            reply_budget_global: RetainedReplyBudget::new(MAX_RETAINED_REPLY_BYTES_GLOBAL),
            state: StdMutex::new(LinkState::new()),
            server_id: "dest-server".to_string(),
            permissions: vec!["workspace.read".to_string()],
            multiplexing: false,
            transport_child: Arc::new(Mutex::new(None)),
            close_tx: tokio::sync::watch::channel(false).0,
        })
    }

    #[test]
    fn pending_guard_drop_outside_runtime_removes_entry() {
        // Plain #[test]: no tokio runtime on this thread. The
        // old guard called tokio::spawn in Drop and panicked
        // here (and during runtime shutdown).
        let link = test_link();
        let (tx, _rx) = oneshot::channel();
        assert!(link.insert_pending("req-1".to_string(), tx).is_ok());
        let guard = PendingGuard {
            link: link.clone(),
            request_id: "req-1".to_string(),
        };
        drop(guard);
        assert!(link.lock_state().pending.is_empty());
        assert!(link.is_alive());
    }

    #[tokio::test]
    async fn pending_insert_after_close_is_refused_and_close_drains_inserted() {
        // Regression: pending used to be inserted under a
        // separate lock from `alive`, so a call racing close
        // could insert after the close drain and hang on a dead
        // link (forever for settle-answered RPCs).
        let link = test_link();
        let (tx, rx) = oneshot::channel();
        assert!(link.insert_pending("req-1".to_string(), tx).is_ok());
        HostLinkManager::close_link(&link, "host link lost (outcome unknown)").await;
        // Inserted before close: drained and failed.
        assert_eq!(
            rx.await.unwrap().unwrap_err(),
            "host link lost (outcome unknown)"
        );
        // Inserted after close: refused before any frame is sent.
        let (tx, _rx) = oneshot::channel();
        assert!(matches!(
            link.insert_pending("req-2".to_string(), tx),
            Err(PendingInsertError::Closed)
        ));
        assert!(!link.is_alive());
        assert!(link.lock_state().pending.is_empty());
        // Idempotent: a second close drains nothing, panics nowhere.
        HostLinkManager::close_link(&link, "host link lost (outcome unknown)").await;
    }

    #[tokio::test]
    async fn insert_link_if_current_rechecks_epoch_and_target_under_lock() {
        // Planted assembled fake for the publish window: the
        // connect finished and its pre-insert checks passed,
        // then disconnect/registry-change drained past before
        // the insert. Publishing must recheck epoch + target
        // under the links lock and refuse, not resurrect a
        // link shutdown/revocation can no longer reach.
        let home = tempfile::tempdir().unwrap();
        let registry = Arc::new(HostRegistry::new(home.path()));
        let target = |url: &str| HostTarget {
            kind: "direct".into(),
            url: url.into(),
            credential: None,
            auth_kind: None,
            extra: Default::default(),
        };
        let view = registry
            .add("producer", "dest", None, target("ws://127.0.0.1:9"), false)
            .unwrap();
        let links = HostLinkManager::new(registry.clone(), "self-server".to_string());
        let link = test_link();
        // Current epoch + matching target publishes.
        assert!(
            links
                .insert_link_if_current(&view.registration_id, &link, 0)
                .await
        );
        assert!(links
            .links
            .lock()
            .unwrap()
            .contains_key(&view.registration_id));
        // Disconnect bumps the epoch and drains; a publish
        // still carrying the pre-disconnect epoch refuses.
        links.disconnect_all().await;
        assert!(links.links.lock().unwrap().is_empty());
        assert!(
            !links
                .insert_link_if_current(&view.registration_id, &link, 0)
                .await
        );
        assert!(links.links.lock().unwrap().is_empty());
        let epoch = links
            .disconnect_epoch
            .load(std::sync::atomic::Ordering::SeqCst);
        // Disabled mid-connect refuses at the current epoch.
        registry
            .update(&view.registration_id, None, Some(false), false)
            .unwrap();
        assert!(
            !links
                .insert_link_if_current(&view.registration_id, &link, epoch)
                .await
        );
        registry
            .update(&view.registration_id, None, Some(true), false)
            .unwrap();
        // Retargeted mid-connect refuses: the link points at
        // the old target.
        registry
            .add("producer", "dest", None, target("ws://127.0.0.1:10"), true)
            .unwrap();
        assert!(
            !links
                .insert_link_if_current(&view.registration_id, &link, epoch)
                .await
        );
        assert!(links.links.lock().unwrap().is_empty());
        // Removed mid-connect refuses.
        registry.remove(&view.registration_id).unwrap();
        assert!(
            !links
                .insert_link_if_current(&view.registration_id, &link, epoch)
                .await
        );
        assert!(links.links.lock().unwrap().is_empty());
    }

    /// A registry mutation queued on the `hosts.json` flock
    /// holds the registry instance mutex for up to 10s. The
    /// publish recheck must not hold the links lock across
    /// that wait: `invalidate` (revocation) needs only the
    /// links lock and must land promptly while an unrelated
    /// insert is still waiting on the registry.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn insert_does_not_block_invalidate_behind_registry_flock_wait() {
        let home = tempfile::tempdir().unwrap();
        let registry = Arc::new(HostRegistry::new(home.path()));
        let target = |url: &str| HostTarget {
            kind: "direct".into(),
            url: url.into(),
            credential: None,
            auth_kind: None,
            extra: Default::default(),
        };
        let view_a = registry
            .add(
                "producer",
                "dest-a",
                None,
                target("ws://127.0.0.1:9"),
                false,
            )
            .unwrap();
        let view_b = registry
            .add(
                "producer",
                "dest-b",
                None,
                target("ws://127.0.0.1:9"),
                false,
            )
            .unwrap();
        let links = Arc::new(HostLinkManager::new(
            registry.clone(),
            "self-server".to_string(),
        ));
        // B is already published; invalidate(B) is the
        // unrelated links-lock-only operation.
        assert!(
            links
                .insert_link_if_current(&view_b.registration_id, &test_link(), 0)
                .await
        );
        // Hold the hosts flock externally so the mutation
        // below queues on it, holding the registry mutex.
        let external = agents_fs::file_lock::FileLock::acquire(
            &agents_fs::file_lock::lock_path_for(&home.path().join("hosts.json")),
            Duration::from_secs(1),
        )
        .unwrap();
        let mutation = {
            let registry = registry.clone();
            let id = view_a.registration_id.clone();
            std::thread::spawn(move || {
                registry.update(&id, Some(Some("renamed".into())), None, false)
            })
        };
        // A probe mutation blocks on the registry mutex or
        // the flock (a remove of an absent id writes nothing
        // but still takes both), so a probe that does not
        // return proves a mutation is queued on the flock.
        // Reads cannot probe this anymore: the registry read
        // fast path serves them without the mutex.
        let mut queued = false;
        let mut probe = None;
        for _ in 0..40 {
            let (probe_tx, probe_rx) = std::sync::mpsc::channel();
            let registry = registry.clone();
            let handle = std::thread::spawn(move || {
                let removed = registry.remove("probe-nonexistent");
                let _ = probe_tx.send(removed);
            });
            if probe_rx.recv_timeout(Duration::from_millis(100)).is_err() {
                queued = true;
                probe = Some((handle, probe_rx));
                break;
            }
            handle.join().unwrap();
        }
        assert!(queued, "mutation never queued on the hosts flock");
        // Publish A: its snapshot read serves the last
        // committed state via the fast path, off the links
        // lock, and publish revalidates under the lock.
        let (insert_tx, insert_rx) = oneshot::channel();
        {
            let links = links.clone();
            let id = view_a.registration_id.clone();
            let link = test_link();
            tokio::spawn(async move {
                let published = links.insert_link_if_current(&id, &link, 0).await;
                let _ = insert_tx.send(published);
            });
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        // The unrelated op must complete promptly, not after
        // the flock window. Spawned so the timeout can fire
        // even while the task's poll blocks on the lock.
        let mut invalidating = {
            let links = links.clone();
            let id = view_b.registration_id.clone();
            tokio::spawn(async move { links.invalidate(&id).await })
        };
        tokio::time::timeout(Duration::from_secs(2), &mut invalidating)
            .await
            .expect("invalidate stalled behind insert's registry wait")
            .unwrap();
        assert!(!links
            .links
            .lock()
            .unwrap()
            .contains_key(&view_b.registration_id));
        // Release the flock: the label-only mutation commits
        // and the insert publishes A.
        drop(external);
        mutation.join().unwrap().unwrap();
        if let Some((handle, probe_rx)) = probe {
            assert!(
                !probe_rx
                    .recv_timeout(Duration::from_secs(5))
                    .expect("probe mutation never completed after flock release")
                    .unwrap(),
                "probe remove of an absent id removed something"
            );
            handle.join().unwrap();
        }
        assert!(tokio::time::timeout(Duration::from_secs(5), insert_rx)
            .await
            .unwrap()
            .unwrap());
        assert!(links
            .links
            .lock()
            .unwrap()
            .contains_key(&view_a.registration_id));
    }

    /// The snapshot publish must not resurrect a link whose
    /// registration was revoked between the snapshot and
    /// the links lock: the commit bumps the registry
    /// generation, revalidation under the lock sees the
    /// move, and the retry re-snapshots the revoked state
    /// and refuses — even though `invalidate` already
    /// drained past an empty map.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn insert_refuses_when_registry_changes_between_snapshot_and_publish() {
        let home = tempfile::tempdir().unwrap();
        let registry = Arc::new(HostRegistry::new(home.path()));
        let view = registry
            .add(
                "producer",
                "dest",
                None,
                HostTarget {
                    kind: "direct".into(),
                    url: "ws://127.0.0.1:9".into(),
                    credential: None,
                    auth_kind: None,
                    extra: Default::default(),
                },
                false,
            )
            .unwrap();
        let links = Arc::new(HostLinkManager::new(
            registry.clone(),
            "self-server".to_string(),
        ));
        let gate = Arc::new(ConnectRegistrationGate {
            reached: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        *links.insert_snapshot_gate.lock().unwrap() = Some(gate.clone());
        let (insert_tx, insert_rx) = oneshot::channel();
        {
            let links = links.clone();
            let id = view.registration_id.clone();
            let link = test_link();
            tokio::spawn(async move {
                let published = links.insert_link_if_current(&id, &link, 0).await;
                let _ = insert_tx.send(published);
            });
        }
        // Snapshot taken: enabled, target matches. Now the
        // registration is disabled and invalidated before
        // the publish takes the links lock.
        gate.reached.notified().await;
        registry
            .update(&view.registration_id, None, Some(false), false)
            .unwrap();
        links.invalidate(&view.registration_id).await;
        gate.release.notify_one();
        assert!(
            !tokio::time::timeout(Duration::from_secs(5), insert_rx)
                .await
                .unwrap()
                .unwrap(),
            "publish rode a stale snapshot past a revocation"
        );
        assert!(links.links.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn concurrent_pending_inserts_racing_close_never_leak_or_hang() {
        let link = test_link();
        let mut inserters = Vec::new();
        for i in 0..64 {
            let link = link.clone();
            inserters.push(tokio::spawn(async move {
                let (tx, rx) = oneshot::channel();
                let accepted = link.insert_pending(format!("req-{i}"), tx).is_ok();
                (accepted, rx)
            }));
        }
        let closing = {
            let link = link.clone();
            tokio::spawn(async move {
                HostLinkManager::close_link(&link, "host link lost (outcome unknown)").await;
            })
        };
        closing.await.unwrap();
        for inserter in inserters {
            let (_accepted, rx) = inserter.await.unwrap();
            // Accepted entries were drained by close with the
            // outcome-unknown error; refused inserts dropped
            // their sender. Either way the waiter resolves —
            // none is left pending on the dead link.
            let resolved = tokio::time::timeout(Duration::from_secs(5), rx)
                .await
                .expect("pending waiter hung after close");
            assert!(resolved.is_err() || resolved.unwrap().is_err());
        }
        assert!(link.lock_state().pending.is_empty());
    }

    #[tokio::test]
    async fn plaintext_ws_credential_to_remote_host_is_refused() {
        let home = tempfile::tempdir().unwrap();
        let registry = HostRegistry::new(home.path());
        let view = registry
            .add(
                "producer",
                "remote",
                None,
                HostTarget {
                    kind: "direct".into(),
                    url: "ws://192.0.2.10:6767".into(),
                    credential: Some("secret".into()),
                    auth_kind: Some("credential".into()),
                    extra: Default::default(),
                },
                true,
            )
            .unwrap();
        let links = manager(home.path());
        let err = links.probe(&view.registration_id).await.unwrap_err();
        assert!(err.contains("plaintext ws://"), "unexpected error: {err}");
    }

    #[tokio::test]
    async fn wss_credential_is_not_refused_as_plaintext() {
        // TLS client compiled in (rustls/WebPKI): a wss:// target
        // with a credential attempts the connection instead of
        // the plaintext refusal. Port 9 loopback refuses fast.
        let home = tempfile::tempdir().unwrap();
        let registry = HostRegistry::new(home.path());
        let view = registry
            .add(
                "producer",
                "remote",
                None,
                HostTarget {
                    kind: "direct".into(),
                    url: "wss://127.0.0.1:9".into(),
                    credential: Some("secret".into()),
                    auth_kind: Some("credential".into()),
                    extra: Default::default(),
                },
                true,
            )
            .unwrap();
        let links = manager(home.path());
        let err = links.probe(&view.registration_id).await.unwrap_err();
        assert!(!err.contains("plaintext"), "unexpected error: {err}");
    }

    #[test]
    fn unsolicited_window_budget_and_reset() {
        let mut w = UnsolicitedWindow::default();
        let t0 = std::time::Instant::now();
        assert!(w.charge(MAX_UNSOLICITED_BYTES_PER_MIN, t0));
        assert!(!w.charge(1, t0));
        assert!(w.charge(1, t0 + Duration::from_secs(61)));
    }

    #[test]
    fn websocket_config_matches_settled_message_limit() {
        let config = websocket_config();
        assert_eq!(
            config.max_message_size,
            Some(agents_host::host_route::MAX_WEBSOCKET_MESSAGE_BYTES)
        );
        assert_eq!(
            config.max_frame_size,
            Some(agents_host::host_route::MAX_WEBSOCKET_MESSAGE_BYTES)
        );
        assert_eq!((MAX_QUEUED_FRAMES, MAX_PENDING_CALLS), (64, 256));
    }

    #[test]
    fn solicited_reply_parse_charge_counts_expansion() {
        // A correlated reply is charged like any frame: a
        // number-dense payload charges its expansion and a
        // second concurrent one is refused (reader drops the
        // link), while a string-heavy reply of the same raw
        // size charges ~2x raw and fits.
        let budget = agents_core::parse_budget::ParseBudget::new(16 * 1024 * 1024);
        let mut dense = String::from("{\"requestId\":\"r1\",\"payload\":[");
        while dense.len() < 256 * 1024 {
            dense.push_str("0,");
        }
        dense.push_str("0]}");
        let first = charge_host_frame_parse(&budget, &dense).expect("first reply fits");
        assert!(first.charged_bytes() > dense.len() * 16);
        assert!(
            charge_host_frame_parse(&budget, &dense).is_none(),
            "second concurrent dense reply refused"
        );
        let text = format!(
            "{{\"requestId\":\"r2\",\"payload\":\"{}\"}}",
            "x".repeat(dense.len())
        );
        let text_guard =
            charge_host_frame_parse(&budget, &text).expect("string-heavy reply fits beside");
        assert!(text_guard.charged_bytes() < text.len() * 3);
        drop(text_guard);
        drop(first);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn reply_payload_moves_out_of_envelope_and_plain_frames() {
        assert_eq!(
            take_reply_payload(json!({
                "type": "session",
                "channelId": "c1",
                "message": { "requestId": "r1", "payload": { "ok": true } }
            })),
            json!({ "ok": true })
        );
        assert_eq!(
            take_reply_payload(json!({ "requestId": "r1", "payload": [1, 2] })),
            json!([1, 2])
        );
        assert_eq!(
            take_reply_payload(json!({ "requestId": "r1" })),
            Value::Null
        );
    }

    #[test]
    fn backoff_doubles_and_caps() {
        let policy = ReconnectPolicy::default();
        assert_eq!(policy.backoff_for_retry(0), Duration::from_millis(250));
        assert_eq!(policy.backoff_for_retry(1), Duration::from_millis(500));
        assert_eq!(policy.backoff_for_retry(2), Duration::from_secs(1));
        assert_eq!(policy.backoff_for_retry(3), Duration::from_secs(2));
        assert_eq!(policy.backoff_for_retry(4), Duration::from_secs(4));
        assert_eq!(policy.backoff_for_retry(5), Duration::from_secs(5));
        assert_eq!(policy.backoff_for_retry(30), Duration::from_secs(5));
    }

    #[test]
    fn reconnect_policy_is_clamped_before_use() {
        // Defaults and in-range policies pass through unchanged.
        assert_eq!(
            ReconnectPolicy::default().normalized(),
            ReconnectPolicy::default()
        );
        let fast = ReconnectPolicy {
            max_attempts: 4,
            initial_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(50),
            keepalive_interval: Duration::from_millis(20),
            keepalive_timeout: Duration::from_secs(5),
        };
        assert_eq!(fast.normalized(), fast);

        // Zeroes: no retry-forever, no zero-period interval
        // panic, no link dead on arrival, no busy backoff.
        let zeroed = ReconnectPolicy {
            max_attempts: 0,
            initial_backoff: Duration::ZERO,
            max_backoff: Duration::ZERO,
            keepalive_interval: Duration::ZERO,
            keepalive_timeout: Duration::ZERO,
        }
        .normalized();
        assert_eq!(zeroed.max_attempts, 1);
        assert_eq!(zeroed.initial_backoff, Duration::from_millis(10));
        assert_eq!(zeroed.max_backoff, Duration::from_millis(10));
        assert_eq!(zeroed.keepalive_interval, Duration::from_millis(10));
        assert_eq!(zeroed.keepalive_timeout, Duration::from_millis(500));
        assert_eq!(zeroed.backoff_for_retry(0), Duration::from_millis(10));

        // Extremes: attempts, sleeps, and dead-detection are
        // all bounded, and the ping interval stays at most
        // half the timeout so an idle link is pinged before
        // it is declared dead.
        let extreme = ReconnectPolicy {
            max_attempts: u32::MAX,
            initial_backoff: Duration::from_secs(86_400),
            max_backoff: Duration::from_secs(86_400),
            keepalive_interval: Duration::from_secs(86_400),
            keepalive_timeout: Duration::from_secs(86_400),
        }
        .normalized();
        assert_eq!(extreme.max_attempts, 10);
        assert_eq!(extreme.initial_backoff, Duration::from_secs(60));
        assert_eq!(extreme.max_backoff, Duration::from_secs(60));
        assert_eq!(extreme.keepalive_timeout, Duration::from_secs(300));
        assert!(extreme.keepalive_interval <= extreme.keepalive_timeout / 2);
        assert_eq!(extreme.backoff_for_retry(30), Duration::from_secs(60));

        // Inconsistent: cap below initial, interval past the
        // timeout. The cap rises to the initial delay and the
        // interval drops to half the timeout.
        let inconsistent = ReconnectPolicy {
            max_attempts: 4,
            initial_backoff: Duration::from_secs(2),
            max_backoff: Duration::from_millis(50),
            keepalive_interval: Duration::from_secs(30),
            keepalive_timeout: Duration::from_secs(5),
        }
        .normalized();
        assert_eq!(inconsistent.max_backoff, Duration::from_secs(2));
        assert_eq!(inconsistent.keepalive_interval, Duration::from_millis(2500));

        // `with_policy` stores the clamped policy, not the raw
        // one the caller handed in.
        let home = tempfile::tempdir().unwrap();
        let links = HostLinkManager::with_policy(
            Arc::new(HostRegistry::new(home.path())),
            "self-server".to_string(),
            ReconnectPolicy {
                max_attempts: 0,
                keepalive_interval: Duration::ZERO,
                keepalive_timeout: Duration::ZERO,
                ..ReconnectPolicy::default()
            },
        );
        assert_eq!(links.policy.max_attempts, 1);
        assert_eq!(links.policy.keepalive_interval, Duration::from_millis(10));
        assert_eq!(links.policy.keepalive_timeout, Duration::from_millis(500));
    }

    #[tokio::test]
    async fn hello_write_is_bounded_by_connect_deadline() {
        // A sink that never becomes ready (destination stopped
        // reading after the handshake) settles as a retryable
        // hello timeout instead of wedging the connect.
        let mut pending = futures_util::sink::unfold((), |(), _msg: Message| {
            std::future::pending::<Result<(), String>>()
        });
        let err = send_hello(
            &mut pending,
            "{\"type\":\"hello\"}".to_string(),
            Duration::from_millis(50),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, ConnectError::Retryable(ref m) if m.contains("hello timed out")),
            "unexpected: {}",
            err.message()
        );
        // A ready sink still sends.
        let mut drain = futures_util::sink::drain();
        assert!(send_hello(
            &mut drain,
            "{\"type\":\"hello\"}".to_string(),
            Duration::from_secs(5),
        )
        .await
        .is_ok());
    }

    #[test]
    fn long_rpcs_have_no_call_deadline() {
        for rpc in [
            "agent.run",
            "agent.queue.promote",
            "agent.provider.switch",
            "agent.fork",
            "agent.timeline.rewind",
            "workspace.archive",
            "workspace.unarchive",
            "workspace.recovery.restore",
            // Worktree-cutting create (CLI allows 600s) and
            // git status (CLI allows 60s; destination git
            // subprocesses are each bounded at 30s there).
            "workspace.create",
            "workspace.git.status",
            // Script settles under its 120s destination bound.
            "workspace.script.run",
            // Catalog probes settle under the destination's
            // catalog-refresh timeout (120s default).
            "provider.list",
            // Destination long RPCs: the list reads refresh
            // external state (secondary-process record merge,
            // forgeWeb derivation), and create/archive/delete
            // do provider/process/filesystem startup or
            // teardown and can queue on an operation lock.
            // workspace.labels.list is not forwardable today;
            // exempt so the table stays aligned if it becomes
            // forwardable.
            "agent.list",
            "workspace.list",
            "workspace.labels.list",
            "agent.archive",
            "agent.delete",
            "agent.create",
            // Remaining forwardable destination long RPCs:
            // flock-bound schedule mutations, record-flock /
            // provider-apply agent settings, and reads that
            // queue behind skills convergence / plugin
            // process state. The daemon drift test pins this
            // set to its long-RPC classification; this list
            // pins the names themselves.
            "schedule.create",
            "schedule.update",
            "schedule.pause",
            "schedule.resume",
            "schedule.delete",
            "agent.detach",
            "agent.attention.acknowledge",
            "agent.mode.set",
            "agent.model.set",
            "agent.skills.get_status",
            "plugin.list",
            "plugin.logs",
        ] {
            assert_eq!(call_timeout(rpc, CALL_TIMEOUT), None, "{rpc}");
        }
        // Every other forwardable RPC is a prompt RPC at the
        // destination and keeps the 30s deadline.
        for rpc in [
            "agent.prompt",
            "agent.stop",
            "agent.queue.list",
            "agent.queue.withdraw",
            "agent.logs",
            "agent.permission.respond",
            "workspace.recovery.inspect",
            "schedule.list",
            "server.info",
        ] {
            assert_eq!(call_timeout(rpc, CALL_TIMEOUT), Some(CALL_TIMEOUT), "{rpc}");
        }
        assert_eq!(CALL_TIMEOUT, Duration::from_secs(30));
        // Tables stay duplicate-free, and every exempt RPC
        // is forwardable except the aligned labels.list.
        let exempt: HashSet<&str> = NO_CALL_DEADLINE_RPCS.iter().copied().collect();
        assert_eq!(exempt.len(), NO_CALL_DEADLINE_RPCS.len());
        let forwardable: HashSet<&str> = FORWARDED_RPC_PERMISSIONS
            .iter()
            .map(|(rpc, _)| *rpc)
            .collect();
        assert_eq!(forwardable.len(), FORWARDED_RPC_PERMISSIONS.len());
        for rpc in exempt {
            assert!(
                forwardable.contains(rpc) || rpc == "workspace.labels.list",
                "{rpc} exempt but not forwardable"
            );
        }
    }

    #[derive(Clone, Copy, PartialEq)]
    enum FakeMode {
        DropFirst,
        RejectHello,
        Keepalive,
        Multiplex,
        /// Multiplexing, but the first channel envelope is
        /// answered with `{closed:true,reason:"outbound_budget"}`
        /// instead of an RPC reply; later envelopes reply
        /// normally (the next call re-admits the channel).
        MultiplexCloseFirstChannel,
        /// No multiplexing, link principal wider than a narrow
        /// caller: plain forwarding must fail closed.
        PlainWideLink,
        /// Every RPC reply is delayed past the injected prompt
        /// deadline; settle-answered RPCs must still succeed.
        SlowReply,
        /// RPCs are never answered: the call stays pending
        /// until cancelled or the link closes.
        HangReply,
        /// Plain forwarding; the reply payload carries a
        /// `blob` string of the call's `replyBytes` param
        /// length (string-heavy, like a timeline page), so
        /// retained-reply budget tests control reply size.
        LargeReply,
    }

    /// Minimal destination daemon: hello -> server_info, plus the
    /// failure/keepalive behavior under test. Events report ping /
    /// pong frames the fake peer observes.
    async fn fake_host(
        mode: FakeMode,
    ) -> (
        String,
        Arc<std::sync::atomic::AtomicUsize>,
        mpsc::UnboundedReceiver<&'static str>,
    ) {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let connections = Arc::new(AtomicUsize::new(0));
        let (events_tx, events_rx) = mpsc::unbounded_channel();
        let counter = connections.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let seen = counter.fetch_add(1, Ordering::SeqCst) + 1;
                let events = events_tx.clone();
                tokio::spawn(async move {
                    let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
                        return;
                    };
                    if mode == FakeMode::DropFirst && seen == 1 {
                        return; // transient failure: drop before hello
                    }
                    // Read hello.
                    let _ = ws.next().await;
                    if mode == FakeMode::RejectHello {
                        let _ = ws
                            .send(Message::Text(
                                json!({"type":"hello.rejected","reason":"bad credential"})
                                    .to_string()
                                    .into(),
                            ))
                            .await;
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        return;
                    }
                    let info = json!({
                        "type": "session",
                        "message": {"payload": {
                            "status": "server_info",
                            "serverId": "dest-server",
                            "features": {
                                "dottedRpc": true,
                                "hostMultiplexing": matches!(mode, FakeMode::Multiplex | FakeMode::MultiplexCloseFirstChannel),
                            },
                            "permissions": if matches!(mode, FakeMode::PlainWideLink | FakeMode::SlowReply | FakeMode::HangReply) {
                                json!(["workspace.read", "workspace.write"])
                            } else {
                                json!(["workspace.read"])
                            },
                        }}
                    });
                    if ws
                        .send(Message::Text(info.to_string().into()))
                        .await
                        .is_err()
                    {
                        return;
                    }
                    if mode == FakeMode::Keepalive {
                        let _ = ws.send(Message::Ping(b"probe".to_vec().into())).await;
                    }
                    let mut channel_envelopes = 0usize;
                    while let Some(Ok(frame)) = ws.next().await {
                        match frame {
                            Message::Ping(payload) => {
                                let _ = events.send("ping");
                                let _ = ws.send(Message::Pong(payload)).await;
                            }
                            Message::Pong(_) => {
                                let _ = events.send("pong");
                            }
                            Message::Text(text) => {
                                if let Ok(value) = serde_json::from_str::<Value>(&text) {
                                    if value["type"] == "session"
                                        && value.get("channelId").is_some()
                                        && value["close"] == true
                                    {
                                        // Explicit channel release:
                                        // ack like the daemon does.
                                        let _ = events.send("channel-close");
                                        let ack = json!({
                                            "type": "session",
                                            "channelId": value["channelId"],
                                            "closed": true,
                                        });
                                        let _ =
                                            ws.send(Message::Text(ack.to_string().into())).await;
                                    } else if value["type"] == "session"
                                        && value.get("channelId").is_some()
                                    {
                                        channel_envelopes += 1;
                                        // Assert the admitted scope is
                                        // exactly the attenuated grant set.
                                        assert_eq!(
                                            value["sessionPermissions"],
                                            json!(["workspace.read"])
                                        );
                                        assert_eq!(
                                            value["channelId"],
                                            "routed:agent%3Acaller-1:workspace.read"
                                        );
                                        assert_eq!(value["originProducer"], "agent:caller-1");
                                        assert!(value["originServerId"].is_string());
                                        let _ = events.send("channel");
                                        if mode == FakeMode::MultiplexCloseFirstChannel
                                            && channel_envelopes == 1
                                        {
                                            // Destination closes the
                                            // channel instead of
                                            // replying (outbound
                                            // budget tripped).
                                            let closed = json!({
                                                "type": "session",
                                                "channelId": value["channelId"],
                                                "closed": true,
                                                "reason": "outbound_budget",
                                            });
                                            let _ = ws
                                                .send(Message::Text(closed.to_string().into()))
                                                .await;
                                            continue;
                                        }
                                        let response = json!({
                                            "type": "session",
                                            "channelId": value["channelId"],
                                            "message": {
                                                "type": "agent.list.response",
                                                "requestId": value["message"]["requestId"],
                                                "payload": {"agents": []},
                                            },
                                        });
                                        let _ = ws
                                            .send(Message::Text(response.to_string().into()))
                                            .await;
                                    } else if let Some(request_id) = value["requestId"].as_str() {
                                        let _ = events.send("rpc");
                                        if mode == FakeMode::HangReply {
                                            continue;
                                        }
                                        if mode == FakeMode::SlowReply {
                                            tokio::time::sleep(Duration::from_millis(300)).await;
                                        }
                                        let payload = if mode == FakeMode::LargeReply {
                                            let bytes =
                                                value["replyBytes"].as_u64().unwrap_or(0) as usize;
                                            json!({"agents": [], "blob": "x".repeat(bytes)})
                                        } else {
                                            json!({"agents": []})
                                        };
                                        let response = json!({
                                            "type": "agent.list.response",
                                            "requestId": request_id,
                                            "payload": payload,
                                        });
                                        let _ = ws
                                            .send(Message::Text(response.to_string().into()))
                                            .await;
                                    }
                                }
                            }
                            Message::Close(_) => break,
                            _ => {}
                        }
                    }
                    // Socket closed (close frame or drop): lets
                    // tests assert an aborted/unregistered link
                    // actually tore the connection down.
                    let _ = events.send("closed");
                });
            }
        });
        (url, connections, events_rx)
    }

    fn fast_manager(home: &std::path::Path, url: String) -> (HostLinkManager, String) {
        let registry = Arc::new(HostRegistry::new(home));
        let view = registry
            .add(
                "producer",
                "dest",
                None,
                HostTarget {
                    kind: "direct".into(),
                    url,
                    credential: None,
                    auth_kind: None,
                    extra: Default::default(),
                },
                false,
            )
            .unwrap();
        let policy = ReconnectPolicy {
            max_attempts: 4,
            initial_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(50),
            keepalive_interval: Duration::from_millis(20),
            keepalive_timeout: Duration::from_secs(5),
        };
        (
            HostLinkManager::with_policy(registry, "self-server".to_string(), policy),
            view.registration_id,
        )
    }

    #[tokio::test]
    async fn transient_connect_failure_retries_with_backoff() {
        use std::sync::atomic::Ordering;
        let home = tempfile::tempdir().unwrap();
        let (url, connections, _events) = fake_host(FakeMode::DropFirst).await;
        let (links, registration_id) = fast_manager(home.path(), url);
        let probe = links.probe(&registration_id).await.unwrap();
        assert_eq!(probe["serverId"], "dest-server");
        assert_eq!(connections.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn invalidate_disable_and_remove_drop_cached_link() {
        use std::sync::atomic::Ordering;
        let home = tempfile::tempdir().unwrap();
        let (url, connections, _events) = fake_host(FakeMode::Keepalive).await;
        let (links, registration_id) = fast_manager(home.path(), url);
        links.probe(&registration_id).await.unwrap();
        assert_eq!(connections.load(Ordering::SeqCst), 1);
        // Cached: a second probe reuses the link.
        links.probe(&registration_id).await.unwrap();
        assert_eq!(connections.load(Ordering::SeqCst), 1);
        // Invalidate (host update): next probe reconnects.
        links.invalidate(&registration_id).await;
        links.probe(&registration_id).await.unwrap();
        assert_eq!(connections.load(Ordering::SeqCst), 2);
        // Disable behind the manager's back: the cached link must
        // not be reused even without an explicit invalidate.
        let registry = HostRegistry::new(home.path());
        registry
            .update(&registration_id, None, Some(false), false)
            .unwrap();
        let err = links.probe(&registration_id).await.unwrap_err();
        assert!(err.contains("disabled"), "unexpected error: {err}");
        assert_eq!(connections.load(Ordering::SeqCst), 2);
        // Re-enable, reconnect, then remove: probe fails as
        // unknown instead of riding the cached link.
        registry
            .update(&registration_id, None, Some(true), false)
            .unwrap();
        links.probe(&registration_id).await.unwrap();
        assert_eq!(connections.load(Ordering::SeqCst), 3);
        assert!(registry.remove(&registration_id).unwrap());
        let err = links.probe(&registration_id).await.unwrap_err();
        assert!(err.contains("no host registration"), "unexpected: {err}");
        assert_eq!(connections.load(Ordering::SeqCst), 3);
        links.disconnect_all().await;
    }

    #[tokio::test]
    async fn connect_gates_only_for_existing_registrations() {
        let home = tempfile::tempdir().unwrap();
        let links = manager(home.path());
        for i in 0..200 {
            assert!(links.probe(&format!("missing-{i}")).await.is_err());
        }
        assert!(
            links.connect_gates.lock().unwrap().is_empty(),
            "unknown ids must not create gates"
        );
        assert!(links.links.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn invalidate_prunes_gate_only_at_sole_strong_ref() {
        let home = tempfile::tempdir().unwrap();
        let links = manager(home.path());
        let gate = Arc::new(Mutex::new(()));
        links
            .connect_gates
            .lock()
            .unwrap()
            .insert("reg".to_string(), gate.clone());
        // A caller holds a clone (about to lock): pruning now
        // would let the next caller mint a second gate.
        links.invalidate("reg").await;
        assert!(links.connect_gates.lock().unwrap().contains_key("reg"));
        drop(gate);
        links.invalidate("reg").await;
        assert!(!links.connect_gates.lock().unwrap().contains_key("reg"));
    }

    /// Invalidate has no await point: aborting its task while
    /// it waits on the links map lock cannot leave the link
    /// up, its pending calls hanging, or its transport
    /// orphaned — once the lock frees it closes synchronously.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn invalidate_abort_while_lock_contended_still_closes_link_and_transport() {
        let home = tempfile::tempdir().unwrap();
        let links = Arc::new(manager(home.path()));
        let mut command = tokio::process::Command::new("/bin/sh");
        command
            .args(["-c", "sleep 60"])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .process_group(0);
        let child = Arc::new(Mutex::new(Some(command.spawn().unwrap())));
        let mut link = test_link();
        Arc::get_mut(&mut link).unwrap().transport_child = child.clone();
        let (tx, rx) = oneshot::channel();
        assert!(link.insert_pending("req-1".to_string(), tx).is_ok());
        links
            .links
            .lock()
            .unwrap()
            .insert("reg".to_string(), link.clone());
        // Contend the links lock so invalidate blocks inside
        // its first poll, then abort it there. The lock is
        // held on a std thread, not across an await in this
        // task: holding a std mutex across `.await` is exactly
        // what this test must not model.
        let (acquired_tx, acquired_rx) = oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let holder = {
            let links = links.clone();
            std::thread::spawn(move || {
                let _guard = links.links.lock().unwrap();
                let _ = acquired_tx.send(());
                let _ = release_rx.recv();
            })
        };
        acquired_rx.await.unwrap();
        let task = {
            let links = links.clone();
            tokio::spawn(async move { links.invalidate("reg").await })
        };
        tokio::time::sleep(Duration::from_millis(100)).await;
        task.abort();
        release_tx.send(()).unwrap();
        tokio::task::spawn_blocking(move || holder.join())
            .await
            .unwrap()
            .unwrap();
        let _ = task.await;
        assert!(!link.is_alive(), "aborted invalidate left the link up");
        assert!(links.links.lock().unwrap().is_empty());
        assert_eq!(
            rx.await.unwrap().unwrap_err(),
            "host registration changed (outcome unknown)"
        );
        assert!(
            child.lock().await.is_none(),
            "aborted invalidate orphaned the transport child"
        );
    }

    #[test]
    fn destination_permissions_and_error_strings_are_capped() {
        let mut items: Vec<Value> = (0..200).map(|i| json!(format!("perm.{i}"))).collect();
        items.push(json!("x".repeat(MAX_DESTINATION_PERMISSION_BYTES + 1)));
        items.push(json!("bad\nperm"));
        items.push(json!("perm.0"));
        let permissions = bounded_destination_permissions(&json!({ "permissions": items }));
        assert_eq!(permissions.len(), MAX_DESTINATION_PERMISSIONS);
        assert!(permissions.iter().all(|p| p.len() <= 128));
        let capped = bounded_destination_string(&"y".repeat(5000), 128);
        assert!(capped.len() <= 128 && capped.ends_with("[truncated]"));
        assert_eq!(bounded_destination_string("a\nb", 128), "a b");
    }

    #[tokio::test]
    async fn hello_rejection_does_not_retry() {
        use std::sync::atomic::Ordering;
        let home = tempfile::tempdir().unwrap();
        let (url, connections, _events) = fake_host(FakeMode::RejectHello).await;
        let (links, registration_id) = fast_manager(home.path(), url);
        let err = links.probe(&registration_id).await.unwrap_err();
        assert!(err.contains("bad credential"), "unexpected error: {err}");
        // Give a wrong retry loop a chance to show itself.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(connections.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn control_send_full_queue_coalesces_closed_queue_is_fatal() {
        let (tx, rx) = mpsc::channel::<QueuedFrame>(1);
        // Fill the queue: a keepalive ping / pong reply that
        // cannot queue behind busy data frames must coalesce
        // away, not kill a healthy link.
        tx.try_send(QueuedFrame::control(Message::Ping(Vec::new().into())))
            .unwrap();
        let full = tx.try_send(QueuedFrame::control(Message::Ping(Vec::new().into())));
        assert!(matches!(full, Err(mpsc::error::TrySendError::Full(_))));
        assert!(
            !control_send_is_fatal(&full),
            "full queue killed a healthy link"
        );
        // Writer gone (receiver dropped): fatal.
        drop(rx);
        let closed = tx.try_send(QueuedFrame::control(Message::Ping(Vec::new().into())));
        assert!(control_send_is_fatal(&closed));
        // A queued control frame is never fatal.
        let (tx, _rx) = mpsc::channel::<QueuedFrame>(1);
        let ok = tx.try_send(QueuedFrame::control(Message::Ping(Vec::new().into())));
        assert!(!control_send_is_fatal(&ok));
    }

    #[tokio::test]
    async fn probe_reconnects_instead_of_reporting_just_died_link_connected() {
        use std::sync::atomic::Ordering;
        let home = tempfile::tempdir().unwrap();
        let (url, connections, _events) = fake_host(FakeMode::Keepalive).await;
        let (links, registration_id) = fast_manager(home.path(), url);
        links.probe(&registration_id).await.unwrap();
        assert_eq!(connections.load(Ordering::SeqCst), 1);
        // The cached link just died (marked dead, still in
        // the map): probe must reconnect and report the new
        // link, never `connected` for the corpse.
        let dead = links
            .links
            .lock()
            .unwrap()
            .get(&registration_id)
            .cloned()
            .expect("cached link");
        dead.close_state();
        assert!(!dead.is_alive());
        let probe = links.probe(&registration_id).await.unwrap();
        assert_eq!(probe["status"], "connected");
        assert_eq!(probe["serverId"], "dest-server");
        assert_eq!(
            connections.load(Ordering::SeqCst),
            2,
            "probe did not reconnect past the dead link"
        );
        links.disconnect_all().await;
    }

    #[tokio::test]
    async fn keepalive_ping_and_pong_reply() {
        let home = tempfile::tempdir().unwrap();
        let (url, _connections, mut events) = fake_host(FakeMode::Keepalive).await;
        let (links, registration_id) = fast_manager(home.path(), url);
        links.probe(&registration_id).await.unwrap();
        // Peer ping must be answered with pong, and our keepalive
        // timer must ping the peer, both promptly.
        let mut saw_ping = false;
        let mut saw_pong = false;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !(saw_ping && saw_pong) {
            let event = tokio::time::timeout_at(deadline, events.recv())
                .await
                .expect("keepalive event timed out")
                .expect("event channel closed");
            match event {
                "ping" => saw_ping = true,
                "pong" => saw_pong = true,
                _ => {}
            }
        }
        links.disconnect_all().await;
    }

    #[tokio::test]
    async fn aborted_connect_after_hello_closes_unregistered_link() {
        // Regression: the link tasks spawn inside connect, but
        // the link only enters the map after a registry
        // re-read. A caller aborted in that window leaked the
        // link — keepalive pinging forever, unreachable by
        // invalidate/disconnect_all, SSH transport unkilled.
        // The test gate parks link_for in exactly that window
        // (hello done, tasks running, not yet registered).
        use std::sync::atomic::Ordering;
        let home = tempfile::tempdir().unwrap();
        let (url, connections, mut events) = fake_host(FakeMode::Keepalive).await;
        let (links, registration_id) = fast_manager(home.path(), url);
        let links = Arc::new(links);
        let gate = Arc::new(ConnectRegistrationGate {
            reached: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        *links.connect_registration_gate.lock().unwrap() = Some(gate.clone());
        let probe = {
            let links = links.clone();
            let registration_id = registration_id.clone();
            tokio::spawn(async move { links.probe(&registration_id).await })
        };
        tokio::time::timeout(Duration::from_secs(5), gate.reached.notified())
            .await
            .expect("connect never reached the registration window");
        // Keepalive is already pinging the destination while
        // the link is still unregistered.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let event = tokio::time::timeout_at(deadline, events.recv())
                .await
                .expect("keepalive ping timed out")
                .expect("event channel closed");
            if event == "ping" {
                break;
            }
        }
        assert!(links.links.lock().unwrap().is_empty());
        probe.abort();
        assert!(probe.await.unwrap_err().is_cancelled());
        *links.connect_registration_gate.lock().unwrap() = None;
        // The destination socket must close promptly; without
        // the guard it stayed open and pinging indefinitely.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let event = tokio::time::timeout_at(deadline, events.recv())
                .await
                .expect("destination socket never closed after abort")
                .expect("event channel closed");
            if event == "closed" {
                break;
            }
        }
        assert!(links.links.lock().unwrap().is_empty());
        // Keepalive stopped: no further frames from the
        // aborted link (interval is 20ms in fast_manager).
        assert!(
            tokio::time::timeout(Duration::from_millis(200), events.recv())
                .await
                .is_err(),
            "aborted link kept sending after close"
        );
        // The next call builds a fresh link instead of riding
        // (or being wedged by) the aborted one.
        let probe = links.probe(&registration_id).await.unwrap();
        assert_eq!(probe["serverId"], "dest-server");
        assert_eq!(connections.load(Ordering::SeqCst), 2);
        links.disconnect_all().await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn connect_guard_drop_kills_transport_group_synchronously() {
        // The guard's Drop cannot await: it must mark the link
        // dead, signal close, and group-kill the SSH transport
        // (leader + ProxyCommand-style grandchild) inline. A
        // disarmed guard (map insert done) leaves the link up.
        let disarmed = test_link();
        let mut guard = ConnectGuard::new(disarmed.clone());
        guard.disarm();
        drop(guard);
        assert!(disarmed.is_alive());

        let home = tempfile::tempdir().unwrap();
        let pid_path = home.path().join("grandchild.pid");
        let mut command = tokio::process::Command::new("/bin/sh");
        command
            .args([
                "-c",
                &format!("sleep 60 & echo $! > {}; wait", pid_path.display()),
            ])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .process_group(0);
        let child = Arc::new(Mutex::new(Some(command.spawn().unwrap())));
        let mut grandchild_pid = 0i32;
        for _ in 0..100 {
            if let Ok(text) = std::fs::read_to_string(&pid_path) {
                if let Ok(pid) = text.trim().parse() {
                    grandchild_pid = pid;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(grandchild_pid > 0, "grandchild started");
        let mut link = test_link();
        Arc::get_mut(&mut link).unwrap().transport_child = child.clone();
        let close_rx = link.close_tx.subscribe();
        drop(ConnectGuard::new(link.clone()));
        assert!(!link.is_alive(), "guard drop must mark the link dead");
        assert!(*close_rx.borrow(), "guard drop must signal close");
        assert!(
            child.lock().await.is_none(),
            "guard drop must take the transport child"
        );
        let mut dead = false;
        for _ in 0..100 {
            if !std::path::Path::new(&format!("/proc/{grandchild_pid}")).exists() {
                dead = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(dead, "grandchild {grandchild_pid} orphaned by guard drop");
    }

    #[tokio::test]
    async fn ssh_target_tunnels_through_spawned_process() {
        // Fake destination daemon on a real TCP port, reached only
        // through a fake `ssh` program that proxies its stdio to
        // that port and records its argv. This proves the -W pipe
        // wiring and the kernel-built argv without a real SSH host.
        let home = tempfile::tempdir().unwrap();
        let (url, _connections, _events) = fake_host(FakeMode::Keepalive).await;
        let dest = url.trim_start_matches("ws://").to_string();
        let argv_path = home.path().join("ssh-argv.txt");
        let script_path = home.path().join("fake-ssh.py");
        let (dest_host, dest_port) = dest.rsplit_once(':').unwrap();
        let script = r#"
import os, socket, sys, threading
open(ARGV_PATH, 'w').write('\n'.join(sys.argv[1:]) + '\nPASEO_PASSWORD=' + ('present' if 'PASEO_PASSWORD' in os.environ else 'absent') + '\nGH_TOKEN=' + ('present' if 'GH_TOKEN' in os.environ else 'absent'))
sock = socket.create_connection((DEST_HOST, DEST_PORT))
def pump(src, dst):
    try:
        while True:
            data = src.read1(65536) if hasattr(src, 'read1') else src.recv(65536)
            if not data:
                break
            if hasattr(dst, 'sendall'):
                dst.sendall(data)
            else:
                dst.write(data)
                dst.flush()
    except Exception:
        pass
threading.Thread(target=pump, args=(sys.stdin.buffer, sock), daemon=True).start()
pump(sock, sys.stdout.buffer)
"#
        .replace(
            "ARGV_PATH",
            &format!("{:?}", argv_path.display().to_string()),
        )
        .replace("DEST_HOST", &format!("{dest_host:?}"))
        .replace("DEST_PORT", dest_port);
        std::fs::write(&script_path, script).unwrap();
        let registry = Arc::new(HostRegistry::new(home.path()));
        let view = registry
            .add(
                "producer",
                "ssh-dest",
                None,
                HostTarget {
                    kind: "ssh".into(),
                    url: "ssh://user@example.com:2222?daemonPort=7000".into(),
                    credential: None,
                    auth_kind: None,
                    extra: Default::default(),
                },
                false,
            )
            .unwrap();
        let policy = ReconnectPolicy {
            max_attempts: 1,
            initial_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(50),
            keepalive_interval: Duration::from_secs(30),
            keepalive_timeout: Duration::from_secs(5),
        };
        // The program field is a single argv[0]; wrap the fake in
        // an executable script so no shell interpolation is involved
        // in the production spawn path.
        // Write-temp-then-rename so the exec path is never open for
        // writing (ETXTBSY) when parallel tests fork.
        let wrapper = home.path().join("fake-ssh");
        let wrapper_tmp = home.path().join("fake-ssh.tmp");
        std::fs::write(
            &wrapper_tmp,
            format!("#!/bin/sh\nexec python3 {} \"$@\"\n", script_path.display()),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&wrapper_tmp, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        std::fs::rename(&wrapper_tmp, &wrapper).unwrap();
        let links = HostLinkManager::with_policy(registry, "self-server".to_string(), policy)
            .with_ssh_program(wrapper.display().to_string());
        // No process-global set_var: the strip records
        // unconditional removals (unit-asserted below), and
        // the fake ssh reports both secrets absent either way.
        let probe = links.probe(&view.registration_id).await.unwrap();
        assert_eq!(probe["serverId"], "dest-server");
        let argv = std::fs::read_to_string(&argv_path).unwrap();
        assert!(argv.contains("-W\n127.0.0.1:7000"), "argv: {argv}");
        assert!(argv.contains("-p\n2222"), "argv: {argv}");
        assert!(argv.contains("BatchMode=yes"), "argv: {argv}");
        assert!(argv.contains("user@example.com"), "argv: {argv}");
        assert!(argv.contains("PASEO_PASSWORD=absent"), "argv: {argv}");
        assert!(argv.contains("GH_TOKEN=absent"), "argv: {argv}");
        links.disconnect_all().await;
    }

    #[tokio::test]
    async fn forwarded_call_intersects_caller_and_link_grants() {
        // Fake destination grants the link principal only
        // workspace.read. A caller holding workspace.write still
        // cannot forward a write RPC over this link, and the frame
        // never reaches the destination; a read RPC in the
        // intersection forwards normally.
        let home = tempfile::tempdir().unwrap();
        let (url, _connections, mut events) = fake_host(FakeMode::Keepalive).await;
        let (links, registration_id) = fast_manager(home.path(), url);
        let caller: HashSet<String> = ["workspace.read", "workspace.write"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let err = links
            .call(
                &registration_id,
                "agent.create",
                json!({}),
                &caller,
                "local",
            )
            .await
            .unwrap_err();
        assert!(err.starts_with("permission_denied"), "unexpected: {err}");
        assert!(err.contains("workspace.write"), "unexpected: {err}");
        let result = links
            .call(
                &registration_id,
                "agent.list",
                json!({}),
                &caller,
                "agent:caller-1",
            )
            .await
            .unwrap();
        assert_eq!(result["agents"], json!([]));
        // Exactly one RPC frame reached the destination: the read.
        let mut rpc_frames = 0;
        while let Ok(event) = events.try_recv() {
            if event == "rpc" {
                rpc_frames += 1;
            }
        }
        assert_eq!(rpc_frames, 1);
        links.disconnect_all().await;
    }

    #[tokio::test]
    async fn settle_answered_call_outlives_prompt_deadline() {
        // Destination answers every RPC after 300ms; the prompt
        // deadline is injected at 50ms. A prompt RPC times out,
        // a settle-answered RPC (agent.run waits for the turn)
        // still delivers its late reply instead of reporting
        // outcome unknown and inviting a duplicate retry.
        let home = tempfile::tempdir().unwrap();
        let (url, _connections, _events) = fake_host(FakeMode::SlowReply).await;
        let (mut links, registration_id) = fast_manager(home.path(), url);
        links.call_timeout = Duration::from_millis(50);
        let caller: HashSet<String> = ["workspace.read", "workspace.write"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let err = links
            .call(
                &registration_id,
                "agent.prompt",
                json!({}),
                &caller,
                "local",
            )
            .await
            .unwrap_err();
        assert!(err.contains("timed out"), "unexpected: {err}");
        let result = links
            .call(&registration_id, "agent.run", json!({}), &caller, "local")
            .await
            .unwrap();
        assert_eq!(result["agents"], json!([]));
        // Workspace create (worktree work, CLI allows 600s),
        // git status (CLI allows 60s), the external-state-
        // refreshing list reads, and agent create/archive/
        // delete (startup/teardown, operation-lock queueing)
        // are likewise exempt from the 30s prompt deadline.
        // (workspace.labels.list is exempt in `call_timeout`
        // but not forwardable, so it cannot ride this call.)
        for rpc in [
            "workspace.create",
            "workspace.git.status",
            "agent.list",
            "workspace.list",
            "agent.create",
            "agent.archive",
            "agent.delete",
        ] {
            let result = links
                .call(&registration_id, rpc, json!({}), &caller, "local")
                .await
                .unwrap();
            assert_eq!(result["agents"], json!([]), "{rpc}");
        }
        links.disconnect_all().await;
    }

    #[tokio::test]
    async fn cancelled_forwarded_call_frees_pending_entry() {
        // Aborting an in-flight forwarded call drops its
        // PendingGuard; the entry must be gone once the abort
        // settles, not leaked against MAX_PENDING_CALLS.
        let home = tempfile::tempdir().unwrap();
        let (url, _connections, _events) = fake_host(FakeMode::HangReply).await;
        let (links, registration_id) = fast_manager(home.path(), url);
        let links = Arc::new(links);
        let caller: HashSet<String> = ["workspace.read", "workspace.write"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let call = {
            let links = links.clone();
            let registration_id = registration_id.clone();
            tokio::spawn(async move {
                links
                    .call(&registration_id, "agent.run", json!({}), &caller, "local")
                    .await
            })
        };
        let mut link = None;
        for _ in 0..100 {
            if let Some(found) = links.links.lock().unwrap().get(&registration_id).cloned() {
                if !found.lock_state().pending.is_empty() {
                    link = Some(found);
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let link = link.expect("forwarded call never became pending");
        assert_eq!(link.lock_state().pending.len(), 1);
        call.abort();
        assert!(call.await.unwrap_err().is_cancelled());
        assert!(
            link.lock_state().pending.is_empty(),
            "cancelled forwarded call leaked its pending entry"
        );
        links.disconnect_all().await;
    }

    #[tokio::test]
    async fn multiplexing_destination_gets_channel_envelope() {
        let home = tempfile::tempdir().unwrap();
        let (url, _connections, mut events) = fake_host(FakeMode::Multiplex).await;
        let (links, registration_id) = fast_manager(home.path(), url);
        let caller: HashSet<String> = ["workspace.read", "workspace.write"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let result = links
            .call(
                &registration_id,
                "agent.list",
                json!({}),
                &caller,
                "agent:caller-1",
            )
            .await
            .unwrap();
        assert_eq!(result["agents"], json!([]));
        let mut saw_channel = false;
        while let Ok(event) = events.try_recv() {
            if event == "channel" {
                saw_channel = true;
            }
        }
        assert!(saw_channel, "call must ride a virtual channel");
        links.disconnect_all().await;
    }

    #[tokio::test]
    async fn gated_call_refuses_stale_epoch_without_closing_shared_channel() {
        // Epoch captured with the caller grants, then the
        // session is evicted/attenuated (epoch bump) before
        // the forwarded call queues: nothing is sent, and
        // the shared producer+grant channel established by
        // the first call is not closed under other callers —
        // a fresh-epoch call still rides it.
        use std::sync::atomic::{AtomicU64, Ordering};
        let home = tempfile::tempdir().unwrap();
        let (url, _connections, mut events) = fake_host(FakeMode::Multiplex).await;
        let (links, registration_id) = fast_manager(home.path(), url);
        let caller: HashSet<String> = ["workspace.read"].iter().map(|s| s.to_string()).collect();
        let epoch = Arc::new(AtomicU64::new(1));
        let snapshot = agents_core::AuthorityEpochSnapshot::capture(epoch.clone());
        links
            .call_gated(
                &registration_id,
                "agent.list",
                json!({}),
                &caller,
                "agent:caller-1",
                Some(snapshot.clone()),
            )
            .await
            .unwrap();
        while events.try_recv().is_ok() {}
        epoch.fetch_add(1, Ordering::SeqCst);
        let err = links
            .call_gated(
                &registration_id,
                "agent.list",
                json!({}),
                &caller,
                "agent:caller-1",
                Some(snapshot),
            )
            .await
            .unwrap_err();
        assert!(err.starts_with("permission_denied:"), "unexpected: {err}");
        // No envelope, no channel close reached the peer.
        tokio::time::sleep(Duration::from_millis(50)).await;
        while let Ok(event) = events.try_recv() {
            assert!(
                event != "channel" && event != "channel-close" && event != "rpc",
                "stale gated call sent a frame: {event}"
            );
        }
        // Fresh epoch: same channel, call succeeds.
        let fresh = agents_core::AuthorityEpochSnapshot::capture(epoch.clone());
        let result = links
            .call_gated(
                &registration_id,
                "agent.list",
                json!({}),
                &caller,
                "agent:caller-1",
                Some(fresh),
            )
            .await
            .unwrap();
        assert_eq!(result["agents"], json!([]));
        links.disconnect_all().await;
    }

    #[tokio::test]
    async fn destination_channel_close_fails_pending_and_next_call_readmits() {
        // Fake destination closes the virtual channel instead of
        // replying to the first call: that call must fail
        // outcome-unknown promptly (not hang to a deadline), the
        // physical link stays up, and the next call re-admits
        // the channel fresh and succeeds on the same connection.
        use std::sync::atomic::Ordering;
        let home = tempfile::tempdir().unwrap();
        let (url, connections, _events) = fake_host(FakeMode::MultiplexCloseFirstChannel).await;
        let (links, registration_id) = fast_manager(home.path(), url);
        let caller: HashSet<String> = ["workspace.read"].iter().map(|s| s.to_string()).collect();
        let err = tokio::time::timeout(
            Duration::from_secs(5),
            links.call(
                &registration_id,
                "agent.list",
                json!({}),
                &caller,
                "agent:caller-1",
            ),
        )
        .await
        .expect("channel-closed call hung")
        .unwrap_err();
        assert!(err.contains("outcome unknown"), "unexpected: {err}");
        assert!(err.contains("outbound_budget"), "unexpected: {err}");
        let result = links
            .call(
                &registration_id,
                "agent.list",
                json!({}),
                &caller,
                "agent:caller-1",
            )
            .await
            .unwrap();
        assert_eq!(result["agents"], json!([]));
        assert_eq!(connections.load(Ordering::SeqCst), 1, "link must stay up");
        links.disconnect_all().await;
    }

    #[test]
    fn channel_eviction_only_idle_and_refuses_when_all_busy() {
        // Fill the LRU with busy channels: a new channel is
        // refused with no eviction (evicting a busy channel
        // would abort its in-flight call destination-side).
        // Once one channel idles, admission evicts that idle
        // channel — not the busier, older ones.
        let link = test_link();
        let mut receivers = Vec::new();
        for i in 0..MAX_LINK_CHANNELS {
            let (tx, rx) = oneshot::channel();
            receivers.push(rx);
            let admission = link
                .insert_pending_on_channel(format!("req-{i}"), tx, Some(format!("chan-{i}")))
                .unwrap_or_else(|_| panic!("admit chan-{i}"));
            assert!(admission.evicted.is_none());
        }
        let (tx, _rx) = oneshot::channel();
        assert!(matches!(
            link.insert_pending_on_channel("req-new".to_string(), tx, Some("chan-new".into())),
            Err(PendingInsertError::ChannelsBusy)
        ));
        {
            let state = link.lock_state();
            assert_eq!(state.channels.len(), MAX_LINK_CHANNELS);
            assert_eq!(state.channels.front().unwrap().id, "chan-0");
            assert!(!state.pending.contains_key("req-new"));
            assert!(state.outstanding_channel_closes.is_empty());
        }
        // Idle chan-2 (its call finished); the next admission
        // evicts exactly it and records the outstanding close.
        link.remove_pending("req-2");
        let (tx, _rx) = oneshot::channel();
        let admission = link
            .insert_pending_on_channel("req-new".to_string(), tx, Some("chan-new".into()))
            .unwrap_or_else(|_| panic!("admit after idle"));
        assert_eq!(
            admission.evicted.as_ref().map(|(id, _)| id.as_str()),
            Some("chan-2")
        );
        let state = link.lock_state();
        assert_eq!(state.channels.len(), MAX_LINK_CHANNELS);
        assert!(state.channels.iter().any(|c| c.id == "chan-0"));
        assert!(!state.channels.iter().any(|c| c.id == "chan-2"));
        assert!(state.channels.iter().any(|c| c.id == "chan-new"));
        assert_eq!(state.outstanding_channel_closes.len(), 1);
    }

    #[test]
    fn channel_close_generation_safety_and_destination_initiated() {
        // Eviction ack for an old incarnation must not fail a
        // call admitted after the same channel id re-admitted,
        // nor drop its LRU entry. A destination-initiated close
        // (no outstanding eviction) fails the channel's pending
        // call and drops the entry.
        let link = test_link();
        // Admit chan-a, finish its call, then fill/evict it:
        // simpler to drive the state directly via admission of
        // enough idle channels.
        let (tx, _rx) = oneshot::channel();
        let first = link
            .insert_pending_on_channel("req-a1".into(), tx, Some("chan-a".into()))
            .unwrap_or_else(|_| panic!("admit chan-a"));
        link.remove_pending("req-a1");
        for i in 0..MAX_LINK_CHANNELS {
            let (tx, _rx) = oneshot::channel();
            let request = format!("req-fill-{i}");
            link.insert_pending_on_channel(request.clone(), tx, Some(format!("chan-{i}")))
                .unwrap_or_else(|_| panic!("fill {i}"));
            link.remove_pending(&request);
        }
        // The last fill evicted idle chan-a (oldest); its close
        // ack is outstanding for `first`'s generation.
        assert!(link
            .lock_state()
            .outstanding_channel_closes
            .iter()
            .any(|(id, generation)| id == "chan-a" && *generation == first.channel_generation));
        // Re-admit chan-a (evicting another idle channel) with a
        // live pending call, then deliver the stale ack.
        let (tx, mut rx) = oneshot::channel();
        let second = link
            .insert_pending_on_channel("req-a2".into(), tx, Some("chan-a".into()))
            .unwrap_or_else(|_| panic!("re-admit chan-a"));
        assert!(second.channel_generation > first.channel_generation);
        let failed = link.handle_channel_closed("chan-a");
        assert!(failed.is_empty(), "stale ack failed the new incarnation");
        assert!(link.pending_contains("req-a2"));
        assert!(link
            .lock_state()
            .channels
            .iter()
            .any(|c| { c.id == "chan-a" && c.generation == second.channel_generation }));
        // Destination-initiated close now fails it and drops LRU.
        let failed = link.handle_channel_closed("chan-a");
        assert_eq!(failed.len(), 1);
        for tx in failed {
            let _ = tx.send(Err("host channel closed (outcome unknown)".to_string()));
        }
        assert_eq!(
            rx.try_recv().unwrap().unwrap_err(),
            "host channel closed (outcome unknown)"
        );
        assert!(!link.pending_contains("req-a2"));
        assert!(!link.lock_state().channels.iter().any(|c| c.id == "chan-a"));
        // Closing an unknown channel is a no-op.
        assert!(link.handle_channel_closed("chan-unknown").is_empty());
    }

    #[tokio::test]
    async fn ssh_program_must_resolve_trusted_or_fail_closed() {
        // A bare name that does not resolve to a trusted
        // executable is never spawned via PATH/cwd lookup.
        let home = tempfile::tempdir().unwrap();
        let registry = Arc::new(HostRegistry::new(home.path()));
        let view = registry
            .add(
                "producer",
                "ssh-dest",
                None,
                HostTarget {
                    kind: "ssh".into(),
                    url: "ssh://user@example.com".into(),
                    credential: None,
                    auth_kind: None,
                    extra: Default::default(),
                },
                false,
            )
            .unwrap();
        let policy = ReconnectPolicy {
            max_attempts: 1,
            initial_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(50),
            keepalive_interval: Duration::from_secs(30),
            keepalive_timeout: Duration::from_secs(5),
        };
        let links = HostLinkManager::with_policy(registry, "self-server".to_string(), policy)
            .with_ssh_program("definitely-not-a-real-ssh-xyz");
        let err = links.probe(&view.registration_id).await.unwrap_err();
        assert!(
            err.contains("not a trusted executable"),
            "unexpected: {err}"
        );
    }

    #[tokio::test]
    async fn plain_forwarding_fails_closed_when_caller_narrower_than_link() {
        // Destination without hostMultiplexing, link principal
        // read+write. A caller holding only one of those grants
        // must not borrow the rest through a plain frame on the
        // physical session — the call is refused locally and zero
        // RPC frames reach the destination. A caller covering the
        // whole link grant set widens nothing and forwards plain.
        let home = tempfile::tempdir().unwrap();
        let (url, _connections, mut events) = fake_host(FakeMode::PlainWideLink).await;
        let (links, registration_id) = fast_manager(home.path(), url);
        let probe = links.probe(&registration_id).await.unwrap();
        assert_eq!(probe["multiplexing"], false);
        for (rpc, grants) in [
            ("agent.list", vec!["workspace.read"]),
            ("workspace.create", vec!["workspace.write"]),
        ] {
            let caller: HashSet<String> = grants.iter().map(|s| s.to_string()).collect();
            let err = links
                .call(&registration_id, rpc, json!({}), &caller, "agent:caller-1")
                .await
                .unwrap_err();
            assert!(err.starts_with("permission_denied"), "{rpc}: {err}");
            assert!(err.contains("host multiplexing"), "{rpc}: {err}");
        }
        // agent.subscribe is never forwardable, plain or otherwise.
        let caller: HashSet<String> = ["workspace.read", "workspace.write"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let err = links
            .call(
                &registration_id,
                "agent.subscribe",
                json!({}),
                &caller,
                "agent:caller-1",
            )
            .await
            .unwrap_err();
        assert!(err.contains("not forwardable"), "unexpected: {err}");
        let mut rpc_frames = 0;
        while let Ok(event) = events.try_recv() {
            if event == "rpc" || event == "channel" {
                rpc_frames += 1;
            }
        }
        assert_eq!(rpc_frames, 0, "refused calls must not reach the wire");
        // Caller covering every link grant: plain frame is safe.
        let result = links
            .call(
                &registration_id,
                "agent.list",
                json!({}),
                &caller,
                "agent:caller-1",
            )
            .await
            .unwrap();
        assert_eq!(result["agents"], json!([]));
        links.disconnect_all().await;
    }

    #[test]
    fn routed_producer_qualification_cannot_collide() {
        // Separator/escape bytes inside a component encode away, so
        // distinct (principal, server, producer) triples never map
        // to one producer string.
        assert_eq!(
            qualified_routed_producer("link:1", "srv/a", "agent:x%3Ay"),
            "route:link%3A1:srv%2Fa:agent%3Ax%253Ay"
        );
        assert_ne!(
            qualified_routed_producer("p", "a:b", "c"),
            qualified_routed_producer("p", "a", "b:c")
        );
        assert_ne!(
            qualified_routed_producer("p:q", "a", "b"),
            qualified_routed_producer("p", "q:a", "b")
        );
        assert_ne!(
            qualified_routed_producer("p", "a", "b:c"),
            "b:c".to_string()
        );
    }

    #[test]
    fn intersect_grants_attenuates_only() {
        let caller: HashSet<String> = ["workspace.read", "daemon.manage"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let link = vec![
            "workspace.write".to_string(),
            "workspace.read".to_string(),
            "workspace.read".to_string(),
        ];
        assert_eq!(intersect_grants(&caller, &link), vec!["workspace.read"]);
        assert!(intersect_grants(&HashSet::new(), &link).is_empty());
    }

    #[test]
    fn forwarded_message_params_cannot_override_envelope() {
        let message = build_forwarded_message(
            "agent.list",
            "req-1",
            json!({
                "type": "daemon.auth.password.set.request",
                "requestId": "spoofed",
                "request_id": "spoofed",
                "sessionPermissions": ["daemon.manage"],
                "channelId": "routed:daemon.manage",
                "originServerId": "spoofed",
                "originProducer": "spoofed",
                "limit": 5,
            }),
        );
        assert_eq!(message["type"], "agent.list.request");
        assert_eq!(message["requestId"], "req-1");
        assert!(message.get("request_id").is_none());
        assert!(message.get("sessionPermissions").is_none());
        assert!(message.get("channelId").is_none());
        assert!(message.get("originServerId").is_none());
        assert!(message.get("originProducer").is_none());
        assert_eq!(message["limit"], 5);
    }

    #[test]
    fn call_envelope_rejects_non_object_params_and_oversize_ids() {
        // Non-object params are malformed, never dropped with
        // the bare RPC forwarded; absent/null params are fine.
        for params in [json!("x"), json!(["agentId"]), json!(42), json!(true)] {
            let err = validate_call_envelope("reg-1", "agent.list", &params).unwrap_err();
            assert!(err.starts_with("invalid_request"), "{err}");
        }
        assert!(validate_call_envelope("reg-1", "agent.list", &Value::Null).is_ok());
        assert!(validate_call_envelope("reg-1", "agent.list", &json!({})).is_ok());
        // Oversize/control ids and rpc names refuse without
        // echoing the value.
        let huge = "x".repeat(4096);
        for (registration_id, rpc) in [
            (huge.as_str(), "agent.list"),
            ("reg-1", huge.as_str()),
            ("reg\n1", "agent.list"),
            ("", "agent.list"),
            ("reg-1", ""),
        ] {
            let err = validate_call_envelope(registration_id, rpc, &json!({})).unwrap_err();
            assert!(err.starts_with("invalid_request"), "{err}");
            assert!(!err.contains(&huge), "value echoed: {err}");
        }
    }

    #[test]
    fn forwarded_rpc_allowlist_refuses_second_hop() {
        assert_eq!(forwarded_rpc_permission("agent.subscribe"), None);
        assert_eq!(
            forwarded_rpc_permission("agent.list"),
            Some("workspace.read")
        );
        assert_eq!(
            forwarded_rpc_permission("agent.create"),
            Some("workspace.write")
        );
        assert_eq!(
            forwarded_rpc_permission("workspace.list"),
            Some("workspace.read")
        );
        assert_eq!(
            forwarded_rpc_permission("workspace.git.status"),
            Some("workspace.read")
        );
        assert_eq!(
            forwarded_rpc_permission("workspace.create"),
            Some("workspace.write")
        );
        assert_eq!(
            forwarded_rpc_permission("workspace.script.run"),
            Some("workspace.write")
        );
        assert_eq!(
            forwarded_rpc_permission("agent.prompt"),
            Some("workspace.write")
        );
        assert_eq!(
            forwarded_rpc_permission("agent.provider.switch"),
            Some("workspace.write")
        );
        assert_eq!(
            forwarded_rpc_permission("agent.timeline.rewind"),
            Some("workspace.write")
        );
        assert_eq!(
            forwarded_rpc_permission("agent.queue.list"),
            Some("workspace.read")
        );
        assert_eq!(
            forwarded_rpc_permission("agent.queue.withdraw"),
            Some("workspace.write")
        );
        assert_eq!(
            forwarded_rpc_permission("agent.queue.promote"),
            Some("workspace.write")
        );
        for rpc in [
            "schedule.list",
            "schedule.create",
            "schedule.update",
            "schedule.pause",
            "schedule.resume",
            "schedule.delete",
        ] {
            assert_eq!(
                forwarded_rpc_permission(rpc),
                Some("automation.manage"),
                "{rpc}"
            );
        }
        assert_eq!(
            forwarded_rpc_permission("provider.list"),
            Some("daemon.read")
        );
        assert_eq!(forwarded_rpc_permission("host.call"), None);
        assert_eq!(forwarded_rpc_permission("host.add"), None);
        assert_eq!(forwarded_rpc_permission("daemon.auth.password.set"), None);
    }

    #[tokio::test]
    async fn transport_budget_overflow_is_resource_limit_not_link_death() {
        // Tiny injected budget: every data frame overflows. The
        // call is refused with resource_limit and the link stays
        // usable (cached probe, repeated refusal, no reconnect).
        use std::sync::atomic::Ordering;
        let home = tempfile::tempdir().unwrap();
        let (url, connections, _events) = fake_host(FakeMode::Keepalive).await;
        let (links, registration_id) = fast_manager(home.path(), url);
        let links = links.with_transport_budget_limit(8);
        links.probe(&registration_id).await.unwrap();
        let caller: HashSet<String> = ["workspace.read"].iter().map(|s| s.to_string()).collect();
        for _ in 0..2 {
            let err = links
                .call(&registration_id, "agent.list", json!({}), &caller, "local")
                .await
                .unwrap_err();
            assert!(err.starts_with("resource_limit:"), "unexpected: {err}");
        }
        // Link not marked dead: probe reuses the same connection.
        links.probe(&registration_id).await.unwrap();
        assert_eq!(connections.load(Ordering::SeqCst), 1);
        // The reservation is taken before admission, so a
        // refused frame admitted nothing: no pending entry,
        // no tracked channel (hence no eviction either), and
        // no budget held.
        {
            let cached = links.links.lock().unwrap();
            let link = cached.values().next().expect("link cached");
            let state = link.lock_state();
            assert!(
                state.pending.is_empty(),
                "refused frame left a pending call"
            );
            assert!(state.channels.is_empty(), "refused frame tracked a channel");
            assert_eq!(link.budget.lock().unwrap().buffered_bytes(), 0);
        }
        links.disconnect_all().await;
    }

    #[test]
    fn reserve_frame_prices_exactly_and_refuses_without_charging() {
        // The forwarded frame is reserved before its
        // serialized copy is made: pricing is exact
        // (escaped bytes included), a frame past the
        // remaining budget refuses with nothing charged,
        // and an exact fit reserves exactly its length.
        let budget: TransportBudget = Arc::new(StdMutex::new(
            agents_host::host_transport_budget::HostTransportBudget::new(64),
        ));
        let buffered = |budget: &TransportBudget| budget.lock().unwrap().buffered_bytes();
        let oversize = json!({ "blob": "x".repeat(1024) });
        assert!(BudgetReservation::reserve_frame(&budget, &oversize).is_err());
        assert_eq!(buffered(&budget), 0, "refused frame charged the budget");

        let frame = build_forwarded_frame(
            "routed:local:workspace.read",
            vec!["workspace.read".to_string()],
            "self-server",
            "local",
            build_forwarded_message(
                "agent.list",
                "req-1",
                json!({ "note": "a\"b\\c\nd", "limit": 5 }),
            ),
        );
        let exact = frame.to_string().len();
        let exact_budget: TransportBudget = Arc::new(StdMutex::new(
            agents_host::host_transport_budget::HostTransportBudget::new(exact as i64),
        ));
        let (reservation, frame_len) =
            BudgetReservation::reserve_frame(&exact_budget, &frame).unwrap();
        assert_eq!(frame_len, exact);
        assert_eq!(buffered(&exact_budget), exact as i64);
        // A second frame no longer fits beside the first.
        assert!(BudgetReservation::reserve_frame(&exact_budget, &frame).is_err());
        assert_eq!(buffered(&exact_budget), exact as i64);
        drop(reservation);
        assert_eq!(buffered(&exact_budget), 0);
    }

    #[test]
    fn retained_reply_budget_aligns_existing_budgets_and_charges_tree() {
        // Values align with the budgets already in force:
        // per-link = outbound transport budget, global =
        // shared parse budget. One maximum 100 MiB
        // string-heavy frame's tree (~100 MiB) fits per-link
        // with >2x headroom — a legit timeline page is never
        // refused for size alone on an idle link.
        assert_eq!(MAX_RETAINED_REPLY_BYTES_PER_LINK, 256 * 1024 * 1024);
        assert_eq!(MAX_RETAINED_REPLY_BYTES_GLOBAL, 512 * 1024 * 1024);
        const {
            assert!(
                MAX_RETAINED_REPLY_BYTES_PER_LINK
                    > 2 * agents_host::host_route::MAX_WEBSOCKET_MESSAGE_BYTES
            )
        };
        // Charge is the retained tree, not raw length: a
        // string-heavy reply charges ~its blob, a
        // number-dense reply charges its expansion.
        let budget = agents_core::parse_budget::ParseBudget::new(64 * 1024 * 1024);
        let text = format!(
            "{{\"requestId\":\"r\",\"payload\":{{\"blob\":\"{}\"}}}}",
            "x".repeat(256 * 1024)
        );
        let guard = charge_host_frame_parse(&budget, &text).unwrap();
        let charge = retained_reply_charge(guard.charged_bytes(), text.len());
        assert!(
            (256 * 1024..256 * 1024 + 4096).contains(&charge),
            "{charge}"
        );
        drop(guard);
        let mut dense = String::from("{\"requestId\":\"r\",\"payload\":[");
        while dense.len() < 64 * 1024 {
            dense.push_str("0,");
        }
        dense.push_str("0]}");
        let guard = charge_host_frame_parse(&budget, &dense).unwrap();
        assert!(
            retained_reply_charge(guard.charged_bytes(), dense.len()) > dense.len() * 8,
            "dense tree must charge its expansion, not its raw length"
        );
        drop(guard);

        // Per-link refusal, release on drop, and global
        // refusal across two links (with the refused link's
        // per-link charge released, not leaked).
        let global = RetainedReplyBudget::new(600_000);
        let link_a = RetainedReplyBudget::new(600_000);
        let link_b = RetainedReplyBudget::new(600_000);
        let first = try_retain_reply(&link_a, &global, 263_000).unwrap();
        let second = try_retain_reply(&link_a, &global, 263_000).unwrap();
        assert_eq!(first.charged_bytes(), 263_000);
        assert!(
            try_retain_reply(&link_a, &global, 263_000).is_none(),
            "third concurrent large reply exceeds the per-link budget"
        );
        assert!(
            try_retain_reply(&link_b, &global, 263_000).is_none(),
            "global budget bounds retained replies across links"
        );
        assert_eq!(
            link_b.used_bytes(),
            0,
            "global refusal leaked the per-link charge"
        );
        drop(first);
        assert!(
            try_retain_reply(&link_b, &global, 263_000).is_some(),
            "dropping a retained reply releases budget for other links"
        );
        drop(second);
    }

    #[tokio::test]
    async fn concurrent_large_replies_charge_retained_budget_until_dropped() {
        // 4 concurrent ~256 KiB replies against a 600 KiB
        // per-link retained budget: exactly 2 are retained,
        // the rest refuse typed resource_limit /
        // outcome-unknown (destination already ran them) —
        // and the link stays up. Before this budget the
        // parse guard released at handoff and all 4 trees
        // (x256 pending at full size) retained uncharged.
        use std::sync::atomic::Ordering;
        let home = tempfile::tempdir().unwrap();
        let (url, connections, _events) = fake_host(FakeMode::LargeReply).await;
        let (links, registration_id) = fast_manager(home.path(), url);
        let links = Arc::new(links.with_reply_budget_limits(600_000, 64 * 1024 * 1024));
        links.probe(&registration_id).await.unwrap();
        let caller: HashSet<String> = ["workspace.read"].iter().map(|s| s.to_string()).collect();
        let mut tasks = Vec::new();
        for _ in 0..4 {
            let links = links.clone();
            let registration_id = registration_id.clone();
            let caller = caller.clone();
            tasks.push(tokio::spawn(async move {
                links
                    .call(
                        &registration_id,
                        "agent.list",
                        json!({"replyBytes": 256 * 1024}),
                        &caller,
                        "local",
                    )
                    .await
            }));
        }
        let mut retained = Vec::new();
        let mut refused = 0;
        for task in tasks {
            match task.await.unwrap() {
                Ok(reply) => {
                    assert_eq!(reply["blob"].as_str().unwrap().len(), 256 * 1024);
                    retained.push(reply);
                }
                Err(err) => {
                    assert!(err.starts_with("resource_limit:"), "unexpected: {err}");
                    assert!(err.contains("outcome unknown"), "unexpected: {err}");
                    refused += 1;
                }
            }
        }
        assert_eq!(
            retained.len(),
            2,
            "per-link budget admits two large replies"
        );
        assert_eq!(refused, 2);
        // Held until dropped, not released at handoff: the
        // waiters have consumed their replies, yet another
        // large reply still refuses while they are retained.
        let err = links
            .call(
                &registration_id,
                "agent.list",
                json!({"replyBytes": 256 * 1024}),
                &caller,
                "local",
            )
            .await
            .unwrap_err();
        assert!(err.starts_with("resource_limit:"), "unexpected: {err}");
        // Refusal is per call, not link death: a small reply
        // still succeeds on the same connection.
        let small = links
            .call(
                &registration_id,
                "agent.list",
                json!({"replyBytes": 0}),
                &caller,
                "local",
            )
            .await
            .unwrap();
        assert_eq!(small["agents"], json!([]));
        drop(small);
        // Dropping the retained replies releases the budget.
        drop(retained);
        let again = links
            .call(
                &registration_id,
                "agent.list",
                json!({"replyBytes": 256 * 1024}),
                &caller,
                "local",
            )
            .await
            .unwrap();
        drop(again);
        // A single reply larger than the whole per-link
        // budget refuses the same typed way; the link and
        // later small calls survive it.
        let err = links
            .call(
                &registration_id,
                "agent.list",
                json!({"replyBytes": 1024 * 1024}),
                &caller,
                "local",
            )
            .await
            .unwrap_err();
        assert!(err.starts_with("resource_limit:"), "unexpected: {err}");
        assert!(err.contains("outcome unknown"), "unexpected: {err}");
        links
            .call(
                &registration_id,
                "agent.list",
                json!({"replyBytes": 0}),
                &caller,
                "local",
            )
            .await
            .unwrap();
        assert_eq!(connections.load(Ordering::SeqCst), 1);
        links.disconnect_all().await;
    }

    #[tokio::test]
    async fn concurrent_large_replies_charge_global_budget_across_links() {
        // Per-link budgets are generous; the 600 KiB global
        // account admits exactly 2 of 4 concurrent large
        // replies spread over two links of one manager.
        let home = tempfile::tempdir().unwrap();
        let (url, _connections, _events) = fake_host(FakeMode::LargeReply).await;
        let (links, registration_id) = fast_manager(home.path(), url.clone());
        let registry = HostRegistry::new(home.path());
        let second = registry
            .add(
                "producer",
                "dest2",
                None,
                HostTarget {
                    kind: "direct".into(),
                    url,
                    credential: None,
                    auth_kind: None,
                    extra: Default::default(),
                },
                false,
            )
            .unwrap();
        let links = Arc::new(links.with_reply_budget_limits(64 * 1024 * 1024, 600_000));
        links.probe(&registration_id).await.unwrap();
        links.probe(&second.registration_id).await.unwrap();
        let caller: HashSet<String> = ["workspace.read"].iter().map(|s| s.to_string()).collect();
        let mut tasks = Vec::new();
        for registration_id in [
            registration_id.clone(),
            registration_id,
            second.registration_id.clone(),
            second.registration_id,
        ] {
            let links = links.clone();
            let caller = caller.clone();
            tasks.push(tokio::spawn(async move {
                links
                    .call(
                        &registration_id,
                        "agent.list",
                        json!({"replyBytes": 256 * 1024}),
                        &caller,
                        "local",
                    )
                    .await
            }));
        }
        let mut retained = Vec::new();
        let mut refused = 0;
        for task in tasks {
            match task.await.unwrap() {
                Ok(reply) => retained.push(reply),
                Err(err) => {
                    assert!(err.starts_with("resource_limit:"), "unexpected: {err}");
                    assert!(err.contains("outcome unknown"), "unexpected: {err}");
                    refused += 1;
                }
            }
        }
        assert_eq!(retained.len(), 2, "global budget admits two large replies");
        assert_eq!(refused, 2);
        drop(retained);
        links.disconnect_all().await;
    }

    #[tokio::test]
    async fn transport_budget_released_after_write() {
        // Budget fits exactly one serialized frame (uuid requestId
        // is fixed-width, so the length is stable). Two sequential
        // calls both succeed only if the writer released the first
        // reservation after writing; a param with characters JSON
        // must escape proves escaped bytes are what is counted.
        let home = tempfile::tempdir().unwrap();
        let (url, _connections, _events) = fake_host(FakeMode::Keepalive).await;
        let (links, registration_id) = fast_manager(home.path(), url);
        let params = json!({"note": "a\"b\\c\nd"});
        let frame_len = build_forwarded_message(
            "agent.list",
            &uuid::Uuid::new_v4().to_string(),
            params.clone(),
        )
        .to_string()
        .len() as i64;
        let links = links.with_transport_budget_limit(frame_len);
        let caller: HashSet<String> = ["workspace.read"].iter().map(|s| s.to_string()).collect();
        for _ in 0..2 {
            let result = links
                .call(
                    &registration_id,
                    "agent.list",
                    params.clone(),
                    &caller,
                    "local",
                )
                .await
                .unwrap();
            assert_eq!(result["agents"], json!([]));
        }
        links.disconnect_all().await;
    }

    #[tokio::test]
    async fn budget_reservation_releases_on_abort_and_queue_refusal() {
        // Regression: a bare reservation id was released by
        // awaiting the tokio budget lock on each refusal path;
        // aborting the caller at that await leaked the
        // reservation for the link's lifetime. The RAII guard
        // over a synchronous mutex releases on drop instead.
        let budget: TransportBudget = Arc::new(StdMutex::new(
            agents_host::host_transport_budget::HostTransportBudget::new(100),
        ));
        let buffered = |budget: &TransportBudget| budget.lock().unwrap().buffered_bytes();
        // Overflow charges nothing.
        assert!(BudgetReservation::reserve(&budget, 101).is_err());
        assert_eq!(buffered(&budget), 0);
        // Abort a task holding a reservation at an await: the
        // guard drops with the future and releases.
        let (ready_tx, ready_rx) = oneshot::channel();
        let task_budget = budget.clone();
        let task = tokio::spawn(async move {
            let _reservation = BudgetReservation::reserve(&task_budget, 40).unwrap();
            let _ = ready_tx.send(());
            std::future::pending::<()>().await;
        });
        ready_rx.await.unwrap();
        assert_eq!(buffered(&budget), 40);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(buffered(&budget), 0, "aborted reservation leaked");
        // Queue-full refusal: the frame returned in the
        // try_send error drops and releases, no await involved.
        let (tx, mut rx) = mpsc::channel::<QueuedFrame>(1);
        tx.try_send(QueuedFrame::control(Message::Ping(Vec::new().into())))
            .unwrap();
        let frame = QueuedFrame {
            message: Message::Text("x".into()),
            reservation: Some(BudgetReservation::reserve(&budget, 30).unwrap()),
        };
        assert_eq!(buffered(&budget), 30);
        match tx.try_send(frame) {
            Err(mpsc::error::TrySendError::Full(frame)) => drop(frame),
            _ => panic!("expected queue-full refusal"),
        }
        assert_eq!(buffered(&budget), 0, "refused frame leaked its reservation");
        // A queued frame whose writer goes away (receiver
        // dropped with frames still queued) releases too.
        let _ = rx.recv().await;
        tx.try_send(QueuedFrame {
            message: Message::Text("y".into()),
            reservation: Some(BudgetReservation::reserve(&budget, 25).unwrap()),
        })
        .unwrap();
        assert_eq!(buffered(&budget), 25);
        drop(rx);
        assert_eq!(buffered(&budget), 0, "queued frame leaked its reservation");
        // And a plain drop releases exactly once: the full
        // budget is reservable again afterwards.
        drop(BudgetReservation::reserve(&budget, 100).unwrap());
        assert_eq!(buffered(&budget), 0);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn kill_transport_kills_whole_process_group() {
        // ssh leader with a ProxyCommand-style grandchild:
        // group kill must reap both, not orphan the grandchild.
        let home = tempfile::tempdir().unwrap();
        let pid_path = home.path().join("grandchild.pid");
        let mut command = tokio::process::Command::new("/bin/sh");
        command
            .args([
                "-c",
                &format!("sleep 60 & echo $! > {}; wait", pid_path.display()),
            ])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .process_group(0);
        let child = Arc::new(Mutex::new(Some(command.spawn().unwrap())));
        let mut grandchild_pid = 0i32;
        for _ in 0..100 {
            if let Ok(text) = std::fs::read_to_string(&pid_path) {
                if let Ok(pid) = text.trim().parse() {
                    grandchild_pid = pid;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(grandchild_pid > 0, "grandchild started");
        kill_transport(&child).await;
        let mut dead = false;
        for _ in 0..100 {
            if !std::path::Path::new(&format!("/proc/{grandchild_pid}")).exists() {
                dead = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(dead, "grandchild {grandchild_pid} orphaned");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn transport_reap_is_bounded() {
        // A leader that does not exit (here: simply never
        // killed, standing in for one stuck past SIGKILL)
        // must not wedge the reap: it gives up at the
        // deadline and reports not-reaped, and the caller
        // drops the child to tokio's orphan queue.
        let mut child = tokio::process::Command::new("/bin/sh")
            .args(["-c", "sleep 60"])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .process_group(0)
            .spawn()
            .unwrap();
        let started = std::time::Instant::now();
        assert!(
            !reap_transport_child(&mut child, Duration::from_millis(50)).await,
            "live child reported reaped"
        );
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "reap outlived its deadline: {:?}",
            started.elapsed()
        );
        // Once killed, the same reap settles promptly.
        agents_core::subprocess::kill_tokio_child_group(&mut child);
        assert!(reap_transport_child(&mut child, TRANSPORT_REAP_TIMEOUT).await);
    }
}
