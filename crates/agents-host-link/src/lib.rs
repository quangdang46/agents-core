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
/// interrupt/settle a running turn, and `workspace.archive`,
/// `workspace.unarchive`, and `workspace.recovery.restore` cascade
/// into agent teardown, git worktree removal/recreation, and
/// native unarchive hooks (the CLI already allows these 600s
/// routed to a local daemon) — so a fixed 30s deadline would
/// report `outcome unknown` for a call that is still healthily in
/// flight and invite a duplicate retry. Those calls are bounded by
/// the link instead: the keepalive reader declares the link dead
/// after `keepalive_timeout` without an inbound frame (pongs count,
/// so a live destination with a long turn keeps answering), drops
/// it, and fails every pending call with outcome unknown; the
/// writer deadline and explicit invalidation bound the rest. Every
/// other forwarded RPC keeps the 30s deadline.
fn call_timeout(rpc: &str, prompt_deadline: Duration) -> Option<Duration> {
    match rpc {
        "agent.run"
        | "agent.queue.promote"
        | "agent.provider.switch"
        | "agent.fork"
        | "agent.timeline.rewind"
        | "workspace.archive"
        | "workspace.unarchive"
        | "workspace.recovery.restore" => None,
        _ => Some(prompt_deadline),
    }
}
/// Bounded outbound queue per link: a stalled destination must
/// fail calls fast instead of buffering frames without bound.
const MAX_QUEUED_FRAMES: usize = 64;
/// Bounded in-flight forwarded calls per link.
const MAX_PENDING_CALLS: usize = 256;
/// Writer deadline for one frame to a stalled destination.
const WRITE_TIMEOUT: Duration = Duration::from_secs(30);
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
/// any inbound frame.
#[derive(Debug, Clone, Copy)]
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
    /// Delay before retry number `retry` (0 = first retry): initial
    /// backoff doubled per retry, capped at `max_backoff`.
    pub fn backoff_for_retry(&self, retry: u32) -> Duration {
        let factor = 1u32.checked_shl(retry.min(16)).unwrap_or(u32::MAX);
        self.initial_backoff
            .saturating_mul(factor)
            .min(self.max_backoff)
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
/// (docs/permissions.md, docs/connected-hosts.md).
pub fn forwarded_rpc_permission(rpc: &str) -> Option<&'static str> {
    match rpc {
        "agent.list"
        | "agent.queue.list"
        | "agent.logs"
        | "workspace.list"
        | "workspace.git.status"
        | "workspace.recovery.inspect" => Some("workspace.read"),
        "agent.create"
        | "agent.run"
        | "agent.prompt"
        | "agent.stop"
        | "agent.archive"
        | "agent.delete"
        | "agent.permission.respond"
        | "agent.provider.switch"
        | "agent.queue.withdraw"
        | "agent.queue.promote"
        | "agent.timeline.rewind"
        | "agent.fork"
        | "agent.detach"
        | "agent.attention.acknowledge"
        | "agent.mode.set"
        | "agent.model.set"
        | "workspace.create" => Some("workspace.write"),
        // Destination gates archive/unarchive/recovery on
        // workspace.manage; forwarding on workspace.write let a
        // write-only caller attempt (and a write+manage link
        // principal silently supply) an operation the caller
        // itself could not perform locally.
        "workspace.archive" | "workspace.unarchive" | "workspace.recovery.restore" => {
            Some("workspace.manage")
        }
        "schedule.list" | "schedule.create" | "schedule.update" | "schedule.pause"
        | "schedule.resume" | "schedule.delete" => Some("automation.manage"),
        "server.info" | "plugin.list" | "plugin.logs" | "agent.skills.get_status" => {
            Some("daemon.read")
        }
        _ => None,
    }
}

/// Build the forwarded RPC frame. `type`/`requestId` are
/// authoritative: caller params merge first and envelope fields
/// are stripped, so params cannot retarget the frame at a
/// non-allowlisted RPC (bypassing the permission check above) or
/// spoof request correlation / virtual-session attenuation.
fn build_forwarded_message(rpc: &str, request_id: &str, params: &Value) -> Value {
    let mut message = json!({});
    if let (Some(obj), Some(params_obj)) = (message.as_object_mut(), params.as_object()) {
        for (key, value) in params_obj {
            if matches!(
                key.as_str(),
                "type"
                    | "requestId"
                    | "request_id"
                    | "sessionPermissions"
                    | "channelId"
                    | "originServerId"
                    | "originProducer"
            ) {
                continue;
            }
            obj.insert(key.clone(), value.clone());
        }
    }
    if let Some(obj) = message.as_object_mut() {
        obj.insert("type".to_string(), json!(format!("{rpc}.request")));
        obj.insert("requestId".to_string(), json!(request_id));
    }
    message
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

/// One queued outbound frame. Data frames carry a transport-budget
/// reservation (escaped/serialized byte length) that the writer
/// releases after the write attempt; control frames (ping/pong/
/// close) are exempt so keepalive and close are never starved by a
/// full data budget.
struct QueuedFrame {
    message: Message,
    reservation: Option<i64>,
}

impl QueuedFrame {
    fn control(message: Message) -> Self {
        QueuedFrame {
            message,
            reservation: None,
        }
    }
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
    /// it does not kill the link.
    budget: Arc<Mutex<agents_host::host_transport_budget::HostTransportBudget>>,
    /// `alive` and `pending` under one synchronous lock: a call
    /// inserts its pending entry only while alive, and close
    /// marks dead + drains in the same critical section, so no
    /// entry can be inserted after the close drain and hang
    /// (settle-answered RPCs have no per-call deadline to save
    /// them). Synchronous also lets the pending RAII guard
    /// remove its entry in `Drop` without `tokio::spawn`, which
    /// panics when the guard is dropped outside a runtime (or
    /// during runtime shutdown). Critical sections are short
    /// and never await, so a std mutex cannot wedge the executor.
    state: StdMutex<LinkState>,
    server_id: String,
    permissions: Vec<String>,
    /// Destination admits virtual-session channel envelopes.
    multiplexing: bool,
    /// SSH transport process for `ssh` targets; killed when the
    /// link dies so no orphan tunnel outlives its registration.
    transport_child: Arc<Mutex<Option<tokio::process::Child>>>,
    /// Virtual channels admitted on this link, LRU order.
    /// Destination caps channels per link; without local
    /// tracking/close, distinct producers exhaust the cap and
    /// every later producer fails forever.
    channels: Mutex<std::collections::VecDeque<String>>,
    /// Close signal the writer selects on, so closing never
    /// queues behind a full outbound queue.
    close_tx: tokio::sync::watch::Sender<bool>,
}

struct LinkState {
    alive: bool,
    pending: HashMap<String, oneshot::Sender<Result<Value, String>>>,
}

/// Why a pending insert was refused.
enum PendingInsertError {
    /// Link already closed; the frame was never sent.
    Closed,
    /// `MAX_PENDING_CALLS` already in flight.
    Busy,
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
    fn insert_pending(
        &self,
        request_id: String,
        tx: oneshot::Sender<Result<Value, String>>,
    ) -> Result<(), PendingInsertError> {
        let mut state = self.lock_state();
        if !state.alive {
            return Err(PendingInsertError::Closed);
        }
        if state.pending.len() >= MAX_PENDING_CALLS {
            return Err(PendingInsertError::Busy);
        }
        state.pending.insert(request_id, tx);
        Ok(())
    }

    fn remove_pending(&self, request_id: &str) {
        // Drop the sender after releasing the lock: dropping it
        // wakes the waiting call, which must not run (or contend)
        // under `state`.
        let removed = self.lock_state().pending.remove(request_id);
        drop(removed);
    }

    fn take_pending(&self, request_id: &str) -> Option<oneshot::Sender<Result<Value, String>>> {
        self.lock_state().pending.remove(request_id)
    }

    /// Mark dead and drain pending atomically; the caller sends
    /// the outcome-unknown errors after releasing the lock.
    fn close_state(&self) -> Vec<oneshot::Sender<Result<Value, String>>> {
        let mut state = self.lock_state();
        state.alive = false;
        state.pending.drain().map(|(_, tx)| tx).collect()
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

async fn kill_transport(child: &Arc<Mutex<Option<tokio::process::Child>>>) {
    if let Some(mut child) = child.lock().await.take() {
        let _ = child.kill().await;
    }
}

pub struct HostLinkManager {
    registry: Arc<HostRegistry>,
    self_server_id: String,
    links: Mutex<HashMap<String, Arc<Link>>>,
    /// One connect gate per registration so concurrent callers share
    /// a single physical link instead of racing duplicate connects.
    connect_gates: Mutex<HashMap<String, Arc<Mutex<()>>>>,
    policy: ReconnectPolicy,
    /// OpenSSH program for `ssh` targets. A field (not a shell
    /// string) so tests can substitute a fake transport process.
    ssh_program: String,
    /// Per-link outbound budget limit; injectable for tests.
    transport_budget_limit: i64,
    /// Prompt-RPC response deadline; injectable for tests.
    /// Long RPCs ignore it (see `call_timeout`).
    call_timeout: Duration,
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
            links: Mutex::new(HashMap::new()),
            connect_gates: Mutex::new(HashMap::new()),
            policy,
            ssh_program: "ssh".to_string(),
            transport_budget_limit:
                agents_host::host_transport_budget::DEFAULT_HOST_TRANSPORT_BUDGET_LIMIT,
            call_timeout: CALL_TIMEOUT,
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
                let ssh_program = self.ssh_program.clone();
                let mut child = agents_core::subprocess::spawn_retrying_etxtbsy(|| {
                    let mut command = tokio::process::Command::new(&ssh_program);
                    command.args(&args);
                    // The ssh child (and any ProxyCommand it runs) must
                    // not inherit daemon/operator secrets.
                    for (key, _) in std::env::vars_os() {
                        let key = key.to_string_lossy();
                        if agents_core::is_secret_env_key(&key)
                            || agents_core::PROVIDER_API_KEY_ENV_KEYS.contains(&key.as_ref())
                        {
                            command.env_remove(key.as_ref());
                        }
                    }
                    command
                        .stdin(std::process::Stdio::piped())
                        .stdout(std::process::Stdio::piped())
                        .stderr(std::process::Stdio::null())
                        .kill_on_drop(true);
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
                    Ok((ws, _)) => self.finish_connect(registration, ws, Some(child)).await,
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
            "capabilities": ["agent_active_turn_behaviors", "background_agents", "evolvable_hello_rejection"],
            "auth": auth,
        });
        write
            .send(Message::Text(hello.to_string().into()))
            .await
            .map_err(|e| ConnectError::Retryable(format!("host hello failed: {e}")))?;
        // Wait for server_info (session-wrapped) or rejection/close.
        let info = tokio::time::timeout(CONNECT_TIMEOUT, async {
            while let Some(frame) = read.next().await {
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
            .pin_server_id_if_target(
                &registration.registration_id,
                &server_id,
                &registration.target,
            )
            .map_err(|e| ConnectError::Fatal(e.to_string()))?;
        let permissions = bounded_destination_permissions(&info);
        let multiplexing = info["features"]["hostMultiplexing"] == true;
        let (tx, mut rx) = mpsc::channel::<QueuedFrame>(MAX_QUEUED_FRAMES);
        let budget = Arc::new(Mutex::new(
            agents_host::host_transport_budget::HostTransportBudget::new(
                self.transport_budget_limit,
            ),
        ));
        let (close_tx, mut close_rx) = tokio::sync::watch::channel(false);
        let link = Arc::new(Link {
            target: registration.target.clone(),
            tx,
            budget,
            state: StdMutex::new(LinkState {
                alive: true,
                pending: HashMap::new(),
            }),
            server_id,
            permissions,
            multiplexing,
            transport_child,
            channels: Mutex::new(std::collections::VecDeque::new()),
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
                let result = tokio::time::timeout(WRITE_TIMEOUT, write.send(frame.message)).await;
                // Release after the write attempt, success or not:
                // the bytes are no longer buffered by this link.
                if let Some(reservation) = frame.reservation {
                    writer_link.budget.lock().await.release(reservation);
                }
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
                if keepalive_link
                    .tx
                    .try_send(QueuedFrame::control(Message::Ping(Vec::new().into())))
                    .is_err()
                {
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
        tokio::spawn(async move {
            loop {
                // Any inbound frame (text, pong, binary) proves the
                // peer is alive and re-arms the timeout.
                let frame = match tokio::time::timeout(keepalive_timeout, read.next()).await {
                    Ok(Some(Ok(frame))) => frame,
                    _ => break,
                };
                match frame {
                    Message::Text(text) => {
                        let Ok(value) = serde_json::from_str::<Value>(&text) else {
                            continue;
                        };
                        // Virtual-session channel envelope: the
                        // correlated reply is the inner message.
                        // Borrow it and check the pending map
                        // before cloning anything: an unsolicited
                        // or duplicate destination frame (up to
                        // the 100 MiB frame limit) must not make
                        // the reader clone a payload nobody waits
                        // for.
                        let value = if value["type"] == "session" && value.get("message").is_some()
                        {
                            &value["message"]
                        } else {
                            &value
                        };
                        let Some(request_id) = value["requestId"].as_str() else {
                            continue;
                        };
                        if let Some(tx) = reader_link.take_pending(request_id) {
                            if value["type"] == "rpc_error" {
                                let _ = tx.send(Err(format!(
                                    "{}: {}",
                                    bounded_destination_string(
                                        value["error"]["code"].as_str().unwrap_or("rpc_error"),
                                        MAX_DESTINATION_ERROR_CODE_BYTES,
                                    ),
                                    bounded_destination_string(
                                        value["error"]["message"].as_str().unwrap_or(""),
                                        MAX_DESTINATION_ERROR_MESSAGE_BYTES,
                                    )
                                )));
                            } else {
                                let _ = tx.send(Ok(value["payload"].clone()));
                            }
                        }
                    }
                    // Answer pings explicitly: with a split sink/stream
                    // tungstenite's auto-pong only flushes on the next
                    // outbound write, which an idle link may not have.
                    Message::Ping(payload) => {
                        if reader_link
                            .tx
                            .try_send(QueuedFrame::control(Message::Pong(payload)))
                            .is_err()
                        {
                            break;
                        }
                    }
                    Message::Close(_) => break,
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
    pub async fn invalidate(&self, registration_id: &str) {
        if let Some(link) = self.links.lock().await.remove(registration_id) {
            Self::close_link(&link, "host registration changed (outcome unknown)").await;
        }
        let mut gates = self.connect_gates.lock().await;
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
        let link = self.links.lock().await.get(registration_id).cloned()?;
        if !link.is_alive() {
            return None;
        }
        match self.registry.get_internal(registration_id) {
            Ok(Some(registration))
                if registration.enabled && registration.target == link.target =>
            {
                Some(link)
            }
            _ => None,
        }
    }

    async fn link_for(&self, registration_id: &str) -> Result<Arc<Link>, String> {
        if let Some(link) = self.cached_link(registration_id).await {
            return Ok(link);
        }
        // Only existing registrations get a connect gate, and the
        // gate map is bounded by the registration cap: probing
        // arbitrary ids cannot grow it without bound.
        let registration = self
            .registry
            .get_internal(registration_id)
            .map_err(|e| e.to_string())?
            .ok_or_else(|| format!("no host registration '{registration_id}'"))?;
        if !registration.enabled {
            self.invalidate(registration_id).await;
            return Err(format!("host '{}' is disabled", registration.source_key));
        }
        let gate = {
            let mut gates = self.connect_gates.lock().await;
            if !gates.contains_key(registration_id)
                && gates.len() >= agents_core::MAX_HOST_REGISTRATIONS
            {
                // Prune gates for registrations that no longer
                // exist (and are not mid-connect) before refusing.
                let existing: HashSet<String> = self
                    .registry
                    .list()
                    .map(|hosts| hosts.into_iter().map(|h| h.registration_id).collect())
                    .unwrap_or_default();
                gates.retain(|id, gate| existing.contains(id) || Arc::strong_count(gate) > 1);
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
        if let Some(stale) = self.links.lock().await.remove(registration_id) {
            Self::close_link(&stale, "host link replaced (outcome unknown)").await;
        }
        // Re-read under the gate: the registration may have been
        // removed/disabled/retargeted while this caller waited.
        let registration = self
            .registry
            .get_internal(registration_id)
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
                    // Removed/disabled/retargeted mid-connect: do
                    // not cache a link for a registration that no
                    // longer matches it.
                    match self.registry.get_internal(registration_id) {
                        Ok(Some(current)) if current.enabled && current.target == link.target => {
                            self.links
                                .lock()
                                .await
                                .insert(registration_id.to_string(), link.clone());
                            return Ok(link);
                        }
                        _ => {
                            Self::close_link(
                                &link,
                                "host registration changed during connect (outcome unknown)",
                            )
                            .await;
                            return Err(format!(
                                "host registration '{registration_id}' changed during connect"
                            ));
                        }
                    }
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
        let link = self.link_for(registration_id).await?;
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
    pub async fn call(
        &self,
        registration_id: &str,
        rpc: &str,
        params: Value,
        caller_permissions: &HashSet<String>,
        caller_producer: &str,
    ) -> Result<Value, String> {
        let required = forwarded_rpc_permission(rpc)
            .ok_or_else(|| format!("RPC '{rpc}' is not forwardable to a connected host"))?;
        if !caller_permissions.contains(required) {
            return Err(format!(
                "permission_denied: caller lacks '{required}' required by '{rpc}'"
            ));
        }
        let link = self.link_for(registration_id).await?;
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
        // Atomic with close (see `Link::insert_pending`): the
        // link may have died after `link_for` returned it, and
        // inserting into a drained pending map would hang this
        // call — forever for settle-answered RPCs.
        match link.insert_pending(request_id.clone(), tx) {
            Ok(()) => {}
            Err(PendingInsertError::Closed) => {
                return Err("host link lost before send (outcome unknown)".to_string());
            }
            Err(PendingInsertError::Busy) => {
                return Err(format!(
                    "host link busy: {MAX_PENDING_CALLS} forwarded calls already in flight"
                ));
            }
        }
        let _pending_guard = PendingGuard {
            link: link.clone(),
            request_id: request_id.clone(),
        };
        let message = build_forwarded_message(rpc, &request_id, &params);
        // Multiplexed destinations admit one virtual session per
        // effective grant set on this physical link; the channel
        // envelope carries the attenuated grants so the destination
        // scopes the session to caller ∩ link, never wider.
        // Track admitted channels LRU and close the oldest
        // before the destination cap (64/link) exhausts: a
        // long-lived link serving many producers must not fail
        // every new producer forever.
        if link.multiplexing {
            let channel_id = format!(
                "routed:{}:{}",
                percent_encode_component(caller_producer),
                effective.join(",")
            );
            let evict = {
                let mut channels = link.channels.lock().await;
                if let Some(pos) = channels.iter().position(|c| c == &channel_id) {
                    channels.remove(pos);
                    channels.push_back(channel_id);
                    None
                } else {
                    channels.push_back(channel_id);
                    if channels.len() > MAX_LINK_CHANNELS {
                        channels.pop_front()
                    } else {
                        None
                    }
                }
            };
            if let Some(oldest) = evict {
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
                    link.remove_pending(&request_id);
                    return Err(format!(
                        "{}: host link outbound queue full ({MAX_QUEUED_FRAMES} frames)",
                        agents_host::host_transport_budget::HOST_TRANSPORT_BUDGET_LIMIT_CODE
                    ));
                }
            }
        }
        let frame = if link.multiplexing {
            json!({
                "type": "session",
                // One channel per (producer, effective grant set):
                // producers sharing a link never share a virtual
                // session, so their source-key namespaces and
                // subscriptions stay isolated on B.
                "channelId": format!(
                    "routed:{}:{}",
                    percent_encode_component(caller_producer),
                    effective.join(",")
                ),
                "sessionPermissions": effective,
                // Origin assertion inside the link principal's
                // namespace; B qualifies it, params cannot spoof it
                // (stripped in build_forwarded_message).
                "originServerId": self.self_server_id,
                "originProducer": caller_producer,
                "message": message,
            })
        } else {
            message
        };
        // Reserve the escaped (serialized) frame bytes against the
        // 256 MiB transport budget before queueing; the writer
        // releases the reservation after the write. Overflow is a
        // `resource_limit` refusal for this call only — the link
        // stays alive for calls that fit once the queue drains.
        let frame_text = frame.to_string();
        let reservation = {
            let mut budget = link.budget.lock().await;
            match budget.reserve(frame_text.len() as i64) {
                Ok(id) => id,
                Err(message) => {
                    link.remove_pending(&request_id);
                    return Err(format!(
                        "{}: {message}",
                        agents_host::host_transport_budget::HOST_TRANSPORT_BUDGET_LIMIT_CODE
                    ));
                }
            }
        };
        match link.tx.try_send(QueuedFrame {
            message: Message::Text(frame_text.into()),
            reservation: Some(reservation),
        }) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_)) => {
                // Queue-count bound hit, same contract as the byte
                // budget: refuse this call, keep the link.
                link.budget.lock().await.release(reservation);
                link.remove_pending(&request_id);
                return Err(format!(
                    "{}: host link outbound queue full ({MAX_QUEUED_FRAMES} frames)",
                    agents_host::host_transport_budget::HOST_TRANSPORT_BUDGET_LIMIT_CODE
                ));
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                link.budget.lock().await.release(reservation);
                link.remove_pending(&request_id);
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
        let links: Vec<Arc<Link>> = self.links.lock().await.drain().map(|(_, l)| l).collect();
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
    ) -> Result<Value, String> {
        let registration_id = self.resolve_registration_id(server_id)?;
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
            },
            tx,
            budget: Arc::new(Mutex::new(
                agents_host::host_transport_budget::HostTransportBudget::new(
                    agents_host::host_transport_budget::DEFAULT_HOST_TRANSPORT_BUDGET_LIMIT,
                ),
            )),
            state: StdMutex::new(LinkState {
                alive: true,
                pending: HashMap::new(),
            }),
            server_id: "dest-server".to_string(),
            permissions: vec!["workspace.read".to_string()],
            multiplexing: false,
            transport_child: Arc::new(Mutex::new(None)),
            channels: Mutex::new(std::collections::VecDeque::new()),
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
                },
                true,
            )
            .unwrap();
        let links = manager(home.path());
        let err = links.probe(&view.registration_id).await.unwrap_err();
        assert!(!err.contains("plaintext"), "unexpected error: {err}");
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
        ] {
            assert_eq!(call_timeout(rpc, CALL_TIMEOUT), None, "{rpc}");
        }
        for rpc in [
            "agent.list",
            "agent.prompt",
            "agent.create",
            "agent.stop",
            "workspace.create",
            "workspace.recovery.inspect",
            "server.info",
        ] {
            assert_eq!(call_timeout(rpc, CALL_TIMEOUT), Some(CALL_TIMEOUT), "{rpc}");
        }
        assert_eq!(CALL_TIMEOUT, Duration::from_secs(30));
    }

    #[derive(Clone, Copy, PartialEq)]
    enum FakeMode {
        DropFirst,
        RejectHello,
        Keepalive,
        Multiplex,
        /// No multiplexing, link principal wider than a narrow
        /// caller: plain forwarding must fail closed.
        PlainWideLink,
        /// Every RPC reply is delayed past the injected prompt
        /// deadline; settle-answered RPCs must still succeed.
        SlowReply,
        /// RPCs are never answered: the call stays pending
        /// until cancelled or the link closes.
        HangReply,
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
                                "hostMultiplexing": mode == FakeMode::Multiplex,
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
                                    {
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
                                        let response = json!({
                                            "type": "agent.list.response",
                                            "requestId": request_id,
                                            "payload": {"agents": []},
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
            links.connect_gates.lock().await.is_empty(),
            "unknown ids must not create gates"
        );
        assert!(links.links.lock().await.is_empty());
    }

    #[tokio::test]
    async fn invalidate_prunes_gate_only_at_sole_strong_ref() {
        let home = tempfile::tempdir().unwrap();
        let links = manager(home.path());
        let gate = Arc::new(Mutex::new(()));
        links
            .connect_gates
            .lock()
            .await
            .insert("reg".to_string(), gate.clone());
        // A caller holds a clone (about to lock): pruning now
        // would let the next caller mint a second gate.
        links.invalidate("reg").await;
        assert!(links.connect_gates.lock().await.contains_key("reg"));
        drop(gate);
        links.invalidate("reg").await;
        assert!(!links.connect_gates.lock().await.contains_key("reg"));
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
        std::env::set_var("PASEO_PASSWORD", "should-not-leak");
        std::env::set_var("GH_TOKEN", "should-not-leak");
        let probe = links.probe(&view.registration_id).await.unwrap();
        std::env::remove_var("PASEO_PASSWORD");
        std::env::remove_var("GH_TOKEN");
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
            .call(&registration_id, "agent.list", json!({}), &caller, "local")
            .await
            .unwrap_err();
        assert!(err.contains("timed out"), "unexpected: {err}");
        let result = links
            .call(&registration_id, "agent.run", json!({}), &caller, "local")
            .await
            .unwrap();
        assert_eq!(result["agents"], json!([]));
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
            if let Some(found) = links.links.lock().await.get(&registration_id).cloned() {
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
            &json!({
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
        let frame_len =
            build_forwarded_message("agent.list", &uuid::Uuid::new_v4().to_string(), &params)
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
}
