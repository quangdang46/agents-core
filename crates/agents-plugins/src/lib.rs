//! Any-language process plugin runtime (issue #2, decision B).
//!
//! A plugin is any executable. The core spawns the manifest `command`
//! argv directly (no shell, no Node assumption) and speaks
//! newline-delimited JSON-RPC 2.0 over its stdio — the same framing as
//! ACP, Codex AppServer, Muse MSP, and the MCP stdio server.
//!
//! Host → plugin requests: `initialize`, `plugin.tool.call`,
//! `plugin.hook.invoke`, `plugin.usage.check`,
//! `plugin.tunnel.status`, `plugin.tunnel.open`,
//! `plugin.tunnel.close`, `plugin.worktree.create`,
//! `plugin.worktree.remove`, `plugin.worktree.restore`,
//! `plugin.provider.status`, `plugin.provider.catalog`,
//! `plugin.provider.session.run`; notification `shutdown`.
//! `plugin.ping` is reserved: the host never sends it today, so a
//! handler for it is dead code (harmless, but not a health check).
//! A plugin may contribute usage sources, tunnel providers, and
//! agent providers in its `initialize` result; checking a usage
//! source returns one settled usage report object
//! (docs/glossary.md), a tunnel provider opens/closes exposures
//! for a validated target, and an agent provider reports settled
//! status/catalog objects and, when `hasSession` is advertised,
//! runs one settled provider session (`plugin.provider.session.run`).
//! That is an operator surface: contributed providers still do not
//! join the built-in registry or agent lifecycle.
//! Plugin → host requests: `host.daemon.info` (daemon.read),
//! `host.agent.list` (workspace.read), `host.notification.send`
//! (daemon.manage), `host.settings.get` (daemon.read) and
//! `host.settings.set` (daemon.manage) for the plugin's own
//! persisted settings object. A plugin may only use permissions it requested in
//! its manifest *and* the operator granted in config; a tool call also
//! requires the calling session to hold the tool's required
//! permissions. Permissions attenuate, never widen. Lifecycle
//! hook delivery requires the `workspace.read` grant: a plugin
//! that declared hooks without that grant is never invoked.
//! Hook fan-out is decoupled from event delivery through a
//! bounded worker queue (see `PluginManager::dispatch_hook`).
//! `initialize` declarations are parsed strictly
//! (`parse_initialize_declarations`): a present-but-invalid
//! collection, entry, or field fails startup, unknown
//! top-level keys, hook names, and capabilities fail startup,
//! `capabilities` must exactly match the non-empty declared
//! collections, and every `requiredPermissions` entry must be
//! a known daemon permission the manifest requested. Tool
//! arguments are checked host-side against the declared
//! `inputSchema` subset (`validate_tool_arguments`):
//! `required`, `additionalProperties: false`, and top-level
//! property `type`s.
//!
//! The old TypeScript plugin API is deliberately incompatible.

use agents_core::plugins::{
    is_valid_plugin_id, manifest_path, validate_plugin_manifest, PluginManifest, MANIFEST_FILENAME,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{mpsc, oneshot, Mutex};
use tokio::task::JoinSet;

pub const PLUGIN_PROTOCOL_VERSION: u32 = 1;
const MAX_LOG_LINES: usize = 200;
/// Per-line and total byte budgets for the in-memory plugin log. The
/// line-count cap alone let a plugin retain ~200 x 100 MiB by sending
/// huge `plugin.log` params (the stdio line cap); stderr was already
/// byte-capped, this closes the stdout path.
const MAX_LOG_LINE_BYTES: usize = 64 * 1024;
const MAX_LOG_TOTAL_BYTES: usize = 4 * 1024 * 1024;
/// Serialized caps for plugin payloads, mirroring the
/// worktree request's 64 KiB bound at the scale these
/// surfaces carry: arguments and session requests hold
/// prompt-sized text (256 KiB), results hold settled
/// output text (1 MiB, the core final-text bound). The
/// result cap covers every contribution surface — tool,
/// hook, usage report, tunnel status/open/close,
/// worktree create/remove/restore, provider
/// status/catalog/session — measured on the settled
/// object as handed to the caller, host stamps
/// (`pluginId`/`sourceId`/`providerId`/`exposureId`/
/// `sessionId`) included. Without it a caller (or a
/// plugin answering on the 100 MiB stdio line) could
/// move attachment-sized values through surfaces every
/// consumer treats as small settled objects. Inbound
/// refusals are `-32602` before any lookup/respawn;
/// oversize results are `-32000` and never reach the
/// caller. Documented in docs/plugins.md.
pub const MAX_PLUGIN_TOOL_ARGUMENTS_BYTES: usize = 256 * 1024;
pub const MAX_PLUGIN_CONTRIBUTION_RESULT_BYTES: usize = 1024 * 1024;
pub const MAX_PLUGIN_TOOL_RESULT_BYTES: usize = MAX_PLUGIN_CONTRIBUTION_RESULT_BYTES;
pub const MAX_PLUGIN_PROVIDER_SESSION_REQUEST_BYTES: usize = 256 * 1024;
pub const MAX_PLUGIN_PROVIDER_SESSION_RESULT_BYTES: usize = MAX_PLUGIN_CONTRIBUTION_RESULT_BYTES;
/// Serialized cap for one plugin worktree request
/// (create/remove/restore), checked borrowed by the daemon
/// before cloning the request out of the RPC body.
pub const MAX_PLUGIN_WORKTREE_REQUEST_BYTES: usize = 64 * 1024;
/// Aggregate retained-size budget for one usage listing
/// ([`PluginManager::list_usage_reports`]): the per-report
/// 1 MiB cap alone let a listing retain one such report
/// per declared source across every plugin. Successful
/// reports are charged their retained-size estimate
/// (`agents_core::retained_len_capped`, node-charged so a
/// dense report cannot pin many times its serialized
/// length) as each check completes, in completion order;
/// a report that no longer fits becomes an error entry
/// in its ordered slot and is dropped at once, so the
/// listing never accumulates past the budget plus the
/// bounded in-flight checks. Error/deadline entries are
/// small and uncharged — one entry per source is the
/// listing's shape.
pub const MAX_PLUGIN_USAGE_LIST_RETAINED_BYTES: usize = 4 * 1024 * 1024;
/// Aggregate retained-size budget for one hook dispatch
/// whose results a caller retains
/// ([`PluginManager::emit_hook`]): the per-result 1 MiB
/// serialized cap alone let one dispatch retain one such
/// result per plugin, and a node-dense result retains many
/// times its serialized length. Successful results are
/// charged their retained-size estimate
/// (`agents_core::retained_len_capped`) as each invocation
/// completes, in completion order; a result that no longer
/// fits becomes an error entry in its ordered slot and is
/// dropped at once. The queued hook worker retains no
/// results, so it drops each successful value on
/// completion instead of charging it — delivery itself is
/// never refused by this budget. Error entries are small
/// and uncharged — one entry per target plugin is the
/// dispatch's shape.
pub const MAX_PLUGIN_HOOK_LIST_RETAINED_BYTES: usize = 4 * 1024 * 1024;

/// Refuse `value` when its serialized form exceeds `cap`
/// (counted with the capped writer, never allocated to
/// measure). `message` names the surface and its cap.
fn check_serialized_cap(
    plugin_id: &str,
    value: &Value,
    cap: usize,
    code: i64,
    message: &str,
) -> Result<()> {
    if agents_core::serialized_len_capped(value, cap) > cap {
        return Err(PluginError::Rpc {
            plugin: plugin_id.to_string(),
            code,
            message: message.to_string(),
        });
    }
    Ok(())
}

const MAX_PLUGIN_ERROR_BYTES: usize = 2048;
/// Overlap past a retention cap that is still redacted
/// before truncation. Redacting the whole input first (the
/// old shape) allocated several copies of a stdio line that
/// may be 100 MiB to retain 2 KiB / 64 KiB. The overlap lets
/// the redactor see a secret that starts before the cap and
/// crosses it — including the minimum token lengths its
/// `Bearer`/`sk-`/known-prefix shapes require — so the
/// retained prefix carries `[redacted]`, never a secret
/// prefix cut at the boundary.
const REDACT_PREFIX_OVERLAP_BYTES: usize = 4096;

/// Redact only the first `cap + overlap` bytes of `text`.
/// Returns the redacted prefix and whether input past the
/// prefix was dropped.
fn redact_prefix_capped(text: &str, cap: usize) -> (String, bool) {
    let limit = cap.saturating_add(REDACT_PREFIX_OVERLAP_BYTES);
    if text.len() <= limit {
        return (agents_core::redact::redact_free_text(text), false);
    }
    let mut cut = limit;
    while !text.is_char_boundary(cut) {
        cut -= 1;
    }
    (
        redact_dangling_url_authority(agents_core::redact::redact_free_text(&text[..cut])),
        true,
    )
}

/// A URL authority that runs to the end of the redacted
/// prefix was cut before its terminator: userinfo redaction
/// keys on the `@`, which may sit past the prefix behind an
/// arbitrarily long password, so the retained prefix could
/// still hold that password's start. Replace a dangling
/// authority wholesale; a terminated one was already
/// handled by the redactor.
fn redact_dangling_url_authority(mut text: String) -> String {
    let mut search_from = 0;
    while let Some(rel) = text[search_from..].find("://") {
        let authority_start = search_from + rel + 3;
        if authority_start >= text.len() {
            break;
        }
        match text[authority_start..].find(['/', '?', '#', ' ', '\t', '"', '\'']) {
            Some(end) => search_from = authority_start + end,
            None => {
                text.truncate(authority_start);
                text.push_str("[redacted]");
                break;
            }
        }
    }
    text
}

/// Truncate `line` to `cap` bytes (char-boundary safe) with
/// the truncation marker. `input_truncated` marks a line
/// whose redacted prefix already fits only because input
/// past the prefix was dropped.
fn truncate_capped(mut line: String, cap: usize, input_truncated: bool) -> String {
    if line.len() > cap {
        let mut cut = cap;
        while !line.is_char_boundary(cut) {
            cut -= 1;
        }
        line.truncate(cut);
        line.push_str("... [truncated]");
    } else if input_truncated {
        line.push_str("... [truncated]");
    }
    line
}

/// Bound one plugin-supplied error message before it is
/// retained (`last_error`) or returned to a caller: a stdio
/// line may be 100 MiB, and `plugin.list`/`usage` are
/// daemon.read surfaces. Prefix-redact (cap + overlap),
/// strip controls, then truncate to the cap.
fn bounded_plugin_error(message: &str) -> String {
    let (redacted, input_truncated) = redact_prefix_capped(message, MAX_PLUGIN_ERROR_BYTES);
    let out: String = redacted
        .chars()
        .map(|c| {
            if c.is_control() && c != '\n' && c != '\t' {
                ' '
            } else {
                c
            }
        })
        .collect();
    truncate_capped(out, MAX_PLUGIN_ERROR_BYTES, input_truncated)
}

fn sanitize_log_line(line: &str) -> String {
    let (redacted, input_truncated) = redact_prefix_capped(line, MAX_LOG_LINE_BYTES);
    truncate_capped(redacted, MAX_LOG_LINE_BYTES, input_truncated)
}

/// Serialize `params` for a log line, stopping at `cap`
/// bytes. Formatting first and truncating after (the old
/// shape) allocated a second copy of a `plugin.log` params
/// object that can already be ~100 MiB (the stdio line cap).
fn format_params_capped(params: &Value, cap: usize) -> String {
    struct CappedWriter {
        buf: Vec<u8>,
        cap: usize,
        overflow: bool,
    }
    impl std::io::Write for CappedWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            let room = self.cap.saturating_sub(self.buf.len());
            if bytes.len() <= room {
                self.buf.extend_from_slice(bytes);
                Ok(bytes.len())
            } else {
                self.buf.extend_from_slice(&bytes[..room]);
                self.overflow = true;
                Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "log params cap",
                ))
            }
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut writer = CappedWriter {
        buf: Vec::new(),
        cap,
        overflow: false,
    };
    let _ = serde_json::to_writer(&mut writer, params);
    let mut text = String::from_utf8_lossy(&writer.buf).into_owned();
    if writer.overflow {
        text.push_str("... [truncated]");
    }
    text
}

/// Per-plugin host-callback token bucket. Callbacks are
/// dispatched on the plugin's stdout reader, so an unbounded
/// flood of `host.*` requests queues ahead of the plugin's
/// tool responses and hammers host services; past the burst,
/// excess callbacks get an immediate `-32000 rate_limited`
/// reply and never reach the host. The bucket lives on the
/// registration, so crash-respawn and reload do not reset it.
const HOST_CALLBACK_BURST: f64 = 20.0;
const HOST_CALLBACK_REFILL_PER_SEC: f64 = 10.0;
/// In-flight host-callback tasks per plugin process. The
/// token bucket limits host-handler executions, but the
/// reader spawns a task per callback line before the bucket
/// is checked inside it; without this bound a flooding
/// plugin grows task count (each retaining its line, up to
/// the 100 MiB line cap) without limit. Past the bound the
/// reader drops the callback and counts it — the plugin
/// gets no reply for dropped ids, same as a lost frame.
const MAX_HOST_CALLBACK_TASKS: usize = 32;

/// Charge one plugin stdout line's parse expansion against
/// `budget` before parsing it. The 100 MiB line cap alone let
/// a number-dense line expand past 1 GiB per plugin reader;
/// the shared parse budget bounds expansion across plugins,
/// host links, and daemon inbound frames in total. `None` =
/// refused: the reader kills the plugin like an oversize
/// line (pending requests fail fast instead of hanging on a
/// dropped response). Hold the guard while the line and its
/// parsed tree are retained, including in a spawned
/// host-callback task.
fn charge_plugin_line_parse(
    budget: &Arc<agents_core::parse_budget::ParseBudget>,
    line: &str,
) -> Option<agents_core::parse_budget::ParseGuard> {
    budget.try_acquire_json(line.as_bytes())
}

/// A plugin response result cloned out of the reader's parsed
/// tree, with the retained-byte charge that clone carries.
/// The reader's parse guard releases when the line is done,
/// but the clone lives on in the requester's oneshot — and
/// up to `MAX_PENDING_REQUESTS` such clones can sit there
/// while their requesters wait to be polled, each holding a
/// result whose 1 MiB serialized cap is only checked by the
/// surface that issued the request. Charging the clone's
/// retained estimate (node-priced, so a dense result under
/// the serialized cap still pays its expansion) against the
/// shared parse budget before cloning, and travelling the
/// guard with the value until the issuing surface has run
/// its cap check, bounds that retention in total instead of
/// per pending request. `None` = refused: no clone is made
/// and the request settles with an error.
type ChargedPluginResult = (Value, agents_core::parse_budget::ParseGuard);

fn charge_plugin_response_clone(
    budget: &Arc<agents_core::parse_budget::ParseBudget>,
    result: &Value,
) -> Option<ChargedPluginResult> {
    let charge = agents_core::retained_len_capped(result, budget.budget_bytes());
    let guard = budget.try_acquire(charge.max(1))?;
    Some((result.clone(), guard))
}

#[derive(Clone)]
struct TokenBucket {
    tokens: f64,
    last: Instant,
}

impl TokenBucket {
    fn new() -> Self {
        TokenBucket {
            tokens: HOST_CALLBACK_BURST,
            last: Instant::now(),
        }
    }

    fn try_take(&mut self, now: Instant) -> bool {
        let elapsed = now.saturating_duration_since(self.last).as_secs_f64();
        self.last = now;
        self.tokens =
            (self.tokens + elapsed * HOST_CALLBACK_REFILL_PER_SEC).min(HOST_CALLBACK_BURST);
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

/// Retained plugin log lines with their byte total kept
/// incrementally: eviction is O(1) amortized instead of
/// re-summing every retained line on each push, which a
/// stderr flood turned into per-line work over the whole
/// buffer.
#[derive(Clone, Default)]
struct LogBuffer {
    lines: VecDeque<String>,
    total_bytes: usize,
}

impl LogBuffer {
    fn push(&mut self, line: String) {
        self.total_bytes = self.total_bytes.saturating_add(line.len());
        self.lines.push_back(line);
        while self.lines.len() > MAX_LOG_LINES || self.total_bytes > MAX_LOG_TOTAL_BYTES {
            match self.lines.pop_front() {
                Some(evicted) => {
                    self.total_bytes = self.total_bytes.saturating_sub(evicted.len());
                }
                None => break,
            }
        }
    }
}

/// Bounded lifecycle-hook queue. When full, new hook events are
/// dropped and logged instead of blocking event fan-out.
pub const HOOK_QUEUE_CAPACITY: usize = 64;
/// Retained-byte budget for the lifecycle-hook queue: the job
/// count alone let 64 arbitrarily large payload `Value`s pin
/// unbounded memory behind a slow hook. Each queued (and
/// in-flight) job is charged its payload's retained-size
/// estimate (`agents_core::retained_len_capped`, node-charged
/// so a dense payload cannot pin many times its serialized
/// length) plus its hook name and a fixed per-job overhead;
/// a dispatch that no longer fits — including a single
/// payload over the whole budget — drops with the same
/// coalesced log as a full queue instead of blocking fan-out.
/// The charge is held until the worker finishes or drops the
/// job, so queue plus in-flight retention stays within the
/// budget. Aligns with the other 4 MiB aggregate retained
/// budgets ([`MAX_PLUGIN_HOOK_LIST_RETAINED_BYTES`]).
pub const MAX_HOOK_QUEUE_RETAINED_BYTES: usize = 4 * 1024 * 1024;
/// Fixed per-job charge on top of name + payload: the job
/// struct, channel slot, and timeout/epoch bookkeeping.
const HOOK_JOB_OVERHEAD_BYTES: usize = 256;
/// Grant required before a declared lifecycle hook is invoked.
/// Hook payloads name agents/workspaces, so delivery is a
/// workspace read.
pub const HOOK_REQUIRED_PERMISSION: &str = "workspace.read";
/// Auto-restart budget: at most this many crash respawns per
/// plugin inside [`DEFAULT_AUTO_RESTART_WINDOW`]; past that,
/// calls fail fast instead of fork-bombing a crash-looping
/// plugin. An explicit `restart` resets the budget.
const DEFAULT_AUTO_RESTART_BUDGET: usize = 5;
const DEFAULT_AUTO_RESTART_WINDOW: Duration = Duration::from_secs(60);
/// Minimum gap before the second and later auto-restarts inside
/// the window, doubling per attempt up to the cap. The first
/// respawn after a crash is immediate.
const DEFAULT_RESTART_BACKOFF_BASE: Duration = Duration::from_millis(200);
const DEFAULT_RESTART_BACKOFF_CAP: Duration = Duration::from_secs(5);
/// Bounded re-resolutions of a plugin id by `stop`/`restart`
/// when a reload replaces the registration while the call is
/// queued on the old registration's lifecycle lock. Each
/// replacement consumes one attempt; past the bound the call
/// fails with a retry error instead of acting on a stale
/// registration or queueing behind reloads forever.
const MAX_LIFECYCLE_REGISTRATION_ATTEMPTS: usize = 4;

/// Default deadline for a plugin to answer `initialize`
/// ([`PluginManager::initialize_timeout`]).
pub const PLUGIN_INITIALIZE_TIMEOUT: Duration = Duration::from_secs(10);
/// Default deadline for a plugin to answer one prompt request
/// (tool/usage/tunnel/provider status+catalog/hook;
/// [`PluginManager::request_timeout`]).
pub const PLUGIN_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// Default deadline for a plugin to answer one long request
/// (`plugin.provider.session.run` and the worktree-manager
/// operations; [`PluginManager::long_request_timeout`]): a
/// provider session runs a whole turn and worktree
/// create/remove/restore does filesystem/git work, so the 30s
/// prompt deadline cut both off mid-flight while the CLI
/// already allowed the routed call 600s. 540s leaves room for
/// a respawn plus both write stages inside that 600s (see
/// [`PLUGIN_RESPAWN_LONG_REQUEST_WORST_CASE`]), so the
/// daemon's own typed plugin `timeout` settles the call
/// instead of a premature CLI deadline reporting outcome
/// unknown.
pub const PLUGIN_LONG_REQUEST_TIMEOUT: Duration = Duration::from_secs(540);
/// Default deadline for one stdin write stage — acquiring the
/// stdin lock, then writing+flushing the frame each get this
/// budget ([`PluginManager::write_timeout`]), so one request
/// can spend up to twice this before its response deadline
/// even starts.
pub const PLUGIN_WRITE_TIMEOUT: Duration = Duration::from_secs(10);
/// Default total budget for one
/// [`PluginManager::list_usage_reports`] call. Sources still
/// unfinished at the deadline (in flight or not yet started)
/// yield an error entry instead of holding the listing open;
/// finished reports keep their order.
pub const PLUGIN_USAGE_LIST_TIMEOUT: Duration = Duration::from_secs(60);
/// Worst case for one call that first respawns a crashed
/// plugin and then issues a request, at the default
/// deadlines: respawn initialize (write lock + write +
/// initialize answer = 10 + 10 + 10s) plus the request
/// itself (write lock + write + answer = 10 + 10 + 30s).
/// A routed caller whose own response deadline is shorter
/// than this reports its own timeout while the daemon is
/// still inside the plugin's legitimate budget, so the CLI's
/// routed plugin deadline must exceed it (docs/plugins.md).
pub const PLUGIN_RESPAWN_REQUEST_WORST_CASE: Duration = Duration::from_secs(80);
/// Same worst case for one long request
/// ([`PLUGIN_LONG_REQUEST_TIMEOUT`]): respawn initialize
/// (30s) plus the request write stages (20s) plus the long
/// answer deadline (540s) = 590s, inside the CLI's 600s
/// routed deadline for provider-session/worktree calls.
pub const PLUGIN_RESPAWN_LONG_REQUEST_WORST_CASE: Duration = Duration::from_secs(590);

#[derive(Debug, thiserror::Error)]
pub enum PluginError {
    #[error("plugin '{0}' not found")]
    NotFound(String),
    /// Named-plugin operation while plugins are disabled
    /// (`pluginsEnabled: false`): wire code `plugins_disabled`
    /// on every surface, never `plugin_not_found` on one and a
    /// config error on another. Listing stays empty success.
    #[error("plugins are disabled: set pluginsEnabled=true in config.json")]
    Disabled(String),
    #[error("plugin manifest error: {0}")]
    Manifest(String),
    #[error("plugin '{plugin}' permission denied: {message}")]
    PermissionDenied { plugin: String, message: String },
    #[error("plugin '{plugin}' is not running: {message}")]
    NotRunning { plugin: String, message: String },
    #[error("plugin '{plugin}' timed out after {millis}ms")]
    Timeout { plugin: String, millis: u64 },
    #[error("plugin '{plugin}' RPC error {code}: {message}")]
    Rpc {
        plugin: String,
        code: i64,
        message: String,
    },
    #[error("plugin '{plugin}' io error: {message}")]
    Io { plugin: String, message: String },
}
pub type Result<T> = std::result::Result<T, PluginError>;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PluginToolDefinition {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_schema: Option<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub required_permissions: Vec<String>,
}

/// A usage source contributed by a plugin in its `initialize`
/// result. Checking it (`plugin.usage.check`) returns one settled
/// report object; the host stamps `pluginId`/`sourceId` on it.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PluginUsageSource {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub required_permissions: Vec<String>,
}

/// A worktree manager contributed by a plugin in its
/// `initialize` result. Create is always available; remove and
/// restore only when the matching capability is advertised.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PluginWorktreeManager {
    #[serde(default)]
    pub has_remove: bool,
    #[serde(default)]
    pub has_restore: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub required_permissions: Vec<String>,
}

/// A tunnel provider contributed by a plugin in its `initialize`
/// result. Opening an exposure (`plugin.tunnel.open`) forwards a
/// validated `{id, host, port}` target; the host mints the
/// `exposureId` and stamps `pluginId`/`providerId` on results.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PluginTunnelProvider {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub docs_url: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub required_permissions: Vec<String>,
}

/// An agent provider contributed by a plugin in its `initialize`
/// result. Status and catalog are settled objects; the host
/// stamps `pluginId`/`providerId` on results. `has_status` /
/// `has_catalog` gate the matching calls explicitly.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PluginProviderContribution {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub docs_url: Option<String>,
    #[serde(default)]
    pub has_status: bool,
    #[serde(default)]
    pub has_catalog: bool,
    #[serde(default)]
    pub has_session: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub required_permissions: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PluginStatus {
    Running,
    Stopped,
    Crashed,
    Failed,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginInfo {
    pub id: String,
    pub name: Option<String>,
    pub description: Option<String>,
    pub directory: String,
    pub status: PluginStatus,
    pub granted_permissions: Vec<String>,
    pub tools: Vec<PluginToolDefinition>,
    pub hooks: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub usage_sources: Vec<PluginUsageSource>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tunnel_providers: Vec<PluginTunnelProvider>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_manager: Option<PluginWorktreeManager>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub providers: Vec<PluginProviderContribution>,
    pub restart_count: u64,
    pub malformed_lines: u64,
    pub last_error: Option<String>,
}

/// Borrowed [`PluginInfo`] view with the identical wire
/// shape: a bounded listing (`plugin.list` through
/// BoundedRows) measures this view against the remaining
/// budget before materializing anything, so a row that
/// cannot fit refuses without cloning every declaration
/// into a `PluginInfo` and then a `Value` tree. Only the
/// directory display string and the sorted grant list are
/// built; declarations are slices of the retained set.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginInfoView<'a> {
    pub id: &'a str,
    pub name: Option<&'a str>,
    pub description: Option<&'a str>,
    pub directory: String,
    pub status: PluginStatus,
    pub granted_permissions: Vec<&'a str>,
    pub tools: &'a [PluginToolDefinition],
    pub hooks: &'a [String],
    #[serde(default, skip_serializing_if = "<[_]>::is_empty")]
    pub usage_sources: &'a [PluginUsageSource],
    #[serde(default, skip_serializing_if = "<[_]>::is_empty")]
    pub tunnel_providers: &'a [PluginTunnelProvider],
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_manager: Option<&'a PluginWorktreeManager>,
    #[serde(default, skip_serializing_if = "<[_]>::is_empty")]
    pub providers: &'a [PluginProviderContribution],
    pub restart_count: u64,
    pub malformed_lines: u64,
    pub last_error: Option<&'a str>,
}

pub const MAX_PLUGIN_SETTINGS_BYTES: usize = 64 * 1024;

/// Why rendering a capped pretty document failed: the
/// document is over its byte cap, or serialization itself
/// failed. The two must not collapse — an over-cap refusal
/// is the caller's `-32602`, a serialize failure is an
/// internal error, and neither may become an empty string
/// written as success (the old `unwrap_or_default`).
#[derive(Debug)]
enum PrettyRenderError {
    OverCap,
    Serialize(serde_json::Error),
}

/// Pretty-render `value` into a string of at most `cap`
/// bytes, aborting the render as soon as the cap is passed
/// instead of allocating the whole document and measuring
/// it afterwards. The compact charge in
/// [`PluginSettingsStore::set`] bounds the input, but pretty
/// indentation expands nested values far past their compact
/// length (indent grows with depth), so the render itself
/// needs the cap too: the writer refuses any chunk that
/// would pass `cap` without copying it, so allocation stays
/// within the cap plus `Vec` growth slack.
fn to_string_pretty_capped<T: Serialize>(
    value: &T,
    cap: usize,
) -> std::result::Result<String, PrettyRenderError> {
    struct CappedWriter {
        buf: Vec<u8>,
        cap: usize,
        over_cap: bool,
    }
    impl std::io::Write for CappedWriter {
        fn write(&mut self, chunk: &[u8]) -> std::io::Result<usize> {
            // Invariant: `buf.len() <= cap`, so this never
            // underflows, and an over-cap chunk is refused
            // whole rather than copied then measured.
            if chunk.len() > self.cap - self.buf.len() {
                self.over_cap = true;
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "pretty document over cap",
                ));
            }
            self.buf.extend_from_slice(chunk);
            Ok(chunk.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut writer = CappedWriter {
        buf: Vec::with_capacity(cap.min(8192)),
        cap,
        over_cap: false,
    };
    match serde_json::to_writer_pretty(&mut writer, value) {
        Ok(()) => String::from_utf8(writer.buf).map_err(|e| {
            // serde_json only emits UTF-8; if that ever
            // changed, fail rather than write lossy bytes.
            PrettyRenderError::Serialize(<serde_json::Error as serde::ser::Error>::custom(
                e.to_string(),
            ))
        }),
        Err(_) if writer.over_cap => Err(PrettyRenderError::OverCap),
        Err(e) => Err(PrettyRenderError::Serialize(e)),
    }
}

/// Per-plugin persisted settings: one JSON object per plugin at
/// `<core-home>/plugin-settings/<plugin-id>.json`, written
/// atomically with mode 0600. A plugin can only ever reach its own
/// file — the id comes from the runtime, never from plugin params.
#[derive(Debug, Clone)]
pub struct PluginSettingsStore {
    dir: PathBuf,
}

/// Borrowed settings admission: object shape plus the
/// 64 KiB compact serialized cap, with the exact `-32602`
/// errors [`PluginSettingsStore::set`] reports. Callers
/// holding settings inside a larger owned tree (host
/// callback params, an initial-settings seed) run this on
/// the borrowed subtree before moving/cloning it out, so an
/// over-cap value is refused without ever being copied.
fn validate_plugin_settings_borrowed(plugin_id: &str, settings: &Value) -> Result<()> {
    if !settings.is_object() {
        return Err(PluginError::Rpc {
            plugin: plugin_id.to_string(),
            code: -32602,
            message: "settings must be a JSON object".to_string(),
        });
    }
    if agents_core::serialized_len_capped(settings, MAX_PLUGIN_SETTINGS_BYTES)
        > MAX_PLUGIN_SETTINGS_BYTES
    {
        return Err(PluginError::Rpc {
            plugin: plugin_id.to_string(),
            code: -32602,
            message: format!("settings exceed {MAX_PLUGIN_SETTINGS_BYTES} byte limit"),
        });
    }
    Ok(())
}

impl PluginSettingsStore {
    pub fn new(core_home: &Path) -> Self {
        PluginSettingsStore {
            dir: core_home.join("plugin-settings"),
        }
    }

    fn path_for(&self, plugin_id: &str) -> Result<PathBuf> {
        let valid = !plugin_id.is_empty()
            && plugin_id
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
            && plugin_id
                .chars()
                .next()
                .is_some_and(|c| c.is_ascii_lowercase());
        if !valid {
            return Err(PluginError::Manifest(format!(
                "invalid plugin id '{plugin_id}' for settings storage"
            )));
        }
        Ok(self.dir.join(format!("{plugin_id}.json")))
    }

    /// Stored settings, or an empty object when none were written.
    /// A corrupt or non-object file is an error, never silently
    /// reset — the operator should see and fix it.
    pub fn get(&self, plugin_id: &str) -> Result<Value> {
        let path = self.path_for(plugin_id)?;
        match agents_core::read_to_string_capped(&path, agents_core::MAX_STATE_FILE_BYTES) {
            Ok(text) => {
                let value: Value = serde_json::from_str(&text).map_err(|e| PluginError::Io {
                    plugin: plugin_id.to_string(),
                    message: format!("settings file {} is not valid JSON: {e}", path.display()),
                })?;
                if !value.is_object() {
                    return Err(PluginError::Io {
                        plugin: plugin_id.to_string(),
                        message: "settings file does not contain a JSON object".to_string(),
                    });
                }
                Ok(value)
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(json!({})),
            Err(e) => Err(PluginError::Io {
                plugin: plugin_id.to_string(),
                message: format!("read settings: {e}"),
            }),
        }
    }

    pub fn exists(&self, plugin_id: &str) -> bool {
        self.path_for(plugin_id)
            .map(|p| p.exists())
            .unwrap_or(false)
    }

    /// Replace the whole settings object. Must be a JSON object
    /// within the size cap; written atomically, mode 0600.
    pub fn set(&self, plugin_id: &str, settings: &Value) -> Result<()> {
        // Charge the compact serialized length (counting
        // writer, traversal aborted past the cap) before any
        // pretty render allocates: a settings object already
        // over the cap in compact form can never fit pretty,
        // and measuring it by rendering first allocated the
        // unbounded document the cap exists to refuse. The
        // pretty render is capped too (indentation expands
        // nested values past their compact length), and a
        // serialize failure propagates instead of writing an
        // empty file as success.
        validate_plugin_settings_borrowed(plugin_id, settings)?;
        let over_cap = || PluginError::Rpc {
            plugin: plugin_id.to_string(),
            code: -32602,
            message: format!("settings exceed {MAX_PLUGIN_SETTINGS_BYTES} byte limit"),
        };
        let text =
            to_string_pretty_capped(settings, MAX_PLUGIN_SETTINGS_BYTES).map_err(|e| match e {
                PrettyRenderError::OverCap => over_cap(),
                PrettyRenderError::Serialize(e) => PluginError::Io {
                    plugin: plugin_id.to_string(),
                    message: format!("serialize settings: {e}"),
                },
            })?;
        let path = self.path_for(plugin_id)?;
        agents_fs::ensure_private_dir(&self.dir).map_err(|e| PluginError::Io {
            plugin: plugin_id.to_string(),
            message: format!("create settings dir: {e}"),
        })?;
        agents_fs::atomic_file::write_file_atomic_private(&path, text.as_bytes()).map_err(|e| {
            PluginError::Io {
                plugin: plugin_id.to_string(),
                message: format!("write settings: {e}"),
            }
        })
    }

    /// [`Self::get`] on the blocking pool: settings reads run
    /// on async paths (initialize, operator RPC, host
    /// callbacks up to 32 per plugin) and a slow disk must
    /// not pin async workers.
    pub async fn get_async(&self, plugin_id: &str) -> Result<Value> {
        let store = self.clone();
        let plugin_id = plugin_id.to_string();
        tokio::task::spawn_blocking(move || store.get(&plugin_id))
            .await
            .expect("plugin settings read task panicked")
    }

    /// [`Self::set`] on the blocking pool (see
    /// [`Self::get_async`]). Whole-object replace semantics
    /// are unchanged; the atomic rename keeps concurrent
    /// readers from seeing a torn file.
    /// Returns the written settings so callers echoing them
    /// (host `host.settings.set`, operator RPC) move the
    /// value back out instead of cloning it before the write.
    pub async fn set_async(&self, plugin_id: &str, settings: Value) -> Result<Value> {
        self.set_async_if(plugin_id, settings, || true).await
    }

    /// [`Self::set_async`] with `still_current` evaluated
    /// inside the blocking closure, immediately before the
    /// write: a host callback whose generation was stopped or
    /// superseded while this write sat in the blocking queue
    /// must not land its settings change afterwards. Checking
    /// only before queueing would leave exactly that window.
    pub async fn set_async_if(
        &self,
        plugin_id: &str,
        settings: Value,
        still_current: impl FnOnce() -> bool + Send + 'static,
    ) -> Result<Value> {
        let store = self.clone();
        let plugin_id = plugin_id.to_string();
        tokio::task::spawn_blocking(move || {
            if !still_current() {
                return Err(PluginError::NotRunning {
                    plugin: plugin_id.clone(),
                    message: "plugin generation superseded".to_string(),
                });
            }
            store.set(&plugin_id, &settings)?;
            Ok(settings)
        })
        .await
        .expect("plugin settings write task panicked")
    }
}

/// Sanitize one untrusted value for a log line or an
/// install error echo: plugin ids, refs, sources, config
/// keys, and checkout paths are operator/foreign-writer
/// controlled, and a raw ESC/CR/newline in one forges
/// daemon log lines or drives the operator's terminal.
/// Output is the bounded single-line field form.
fn log_field(value: &str) -> agents_text::log_sanitize::SanitizedLogField<'_> {
    // Borrowed capped sink: renders into the caller's
    // format string without cloning the field first.
    agents_text::log_sanitize::log_field(value)
}

fn install_error(plugin_id: &str, message: String) -> PluginError {
    PluginError::Io {
        plugin: plugin_id.to_string(),
        message,
    }
}

/// Refuse to start (or continue) a source resolution whose
/// caller already cancelled: checked at resolve entry and
/// between the git steps / filesystem commits of a git
/// install, so a `spawn_blocking` closure that sat queued
/// past its handler's abort runs no git command and mutates
/// no checkout. Mid-command cancellation is the bounded
/// runner's job (see [`run_git`]).
fn check_resolve_cancelled(
    plugin_id: &str,
    cancel: Option<&agents_core::subprocess::CancelToken>,
) -> Result<()> {
    if cancel.is_some_and(|token| token.is_cancelled()) {
        return Err(install_error(
            plugin_id,
            "plugin source resolve cancelled".to_string(),
        ));
    }
    Ok(())
}

/// Last stderr line, credential-redacted and length-bounded:
/// git errors echo remote URLs (a planted origin or a redirect
/// target may carry credentials) and a single line can be
/// arbitrarily long, and the detail crosses into plugin
/// start errors shown to less-trusted callers.
fn git_stderr_detail(stderr: &str) -> String {
    let detail = stderr.trim().lines().last().unwrap_or("git failed");
    agents_core::subprocess::redact_cli_stderr(detail)
}

/// Run one `git` argv (never a shell) with terminal prompts disabled
/// so a credential prompt cannot hang daemon startup. With a
/// cancel token the bounded runner checks it before spawn,
/// while queueing for a git permit, and in its wait loop,
/// where cancellation group-kills and reaps the git process
/// (clone/fetch grandchildren included) instead of leaving
/// it detached for the 300s budget after the caller's abort.
fn run_git(
    plugin_id: &str,
    args: &[&str],
    cancel: Option<&agents_core::subprocess::CancelToken>,
) -> Result<String> {
    let args_owned: Vec<String> = args.iter().map(|a| a.to_string()).collect();
    let mut cmd = agents_core::subprocess::BoundedCommand::new("git", &args_owned);
    // Clone/fetch of a large plugin repo gets the checkout budget;
    // local status/remote calls finish far inside it.
    cmd.timeout = std::time::Duration::from_secs(300);
    cmd.cancel = cancel.cloned();
    cmd.env_set.push(("GIT_TERMINAL_PROMPT".into(), "0".into()));
    let output = agents_core::subprocess::run_bounded(cmd)
        .map_err(|e| install_error(plugin_id, format!("run git: {e}")))?;
    // Truncated stdout is never a usable answer (a partial
    // status/remote/clone listing would be parsed as complete),
    // even when git exited successfully.
    if output.stdout_truncated {
        return Err(install_error(
            plugin_id,
            format!(
                "git {} failed: stdout truncated (exceeded output cap)",
                args.first().copied().unwrap_or("")
            ),
        ));
    }
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(install_error(
            plugin_id,
            format!(
                "git {} failed: {}",
                args.first().copied().unwrap_or(""),
                git_stderr_detail(&stderr)
            ),
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

fn validate_git_url(plugin_id: &str, url: &str) -> Result<()> {
    let bad = url.is_empty()
        || url.starts_with('-')
        || url.chars().any(|c| c.is_whitespace() || c.is_control());
    // URL schemes are case-insensitive: `HTTPS://token@host`
    // must not slip past the credential check below (it also
    // contains `@`/`:` so the scp-like arm would admit it).
    let lower_url = url.to_ascii_lowercase();
    let scheme_ok = ["https://", "http://", "ssh://", "git://", "file://"]
        .iter()
        .any(|scheme| lower_url.starts_with(scheme))
        // scp-like `git@host:path` or a local path (tests, mirrors).
        || url.contains('@') && url.contains(':')
        || url.starts_with('/') || url.starts_with("./") || url.starts_with("../");
    // Embedded credentials would persist in the checkout's git
    // config; refuse them. http(s) refuses any userinfo (a bare
    // token counts); every other scheme refuses a password in the
    // userinfo (`ssh://git@host` stays valid, `ssh://git:pw@host`
    // does not), as does scp-like `user:pw@host:path`. The error
    // never echoes the URL: it may carry the password.
    let authority = url
        .split("://")
        .nth(1)
        .unwrap_or("")
        .split(['/', '?', '#'])
        .next()
        .unwrap_or("");
    let userinfo = authority.rsplit_once('@').map(|(user, _)| user);
    let embedded_credentials = match userinfo {
        Some(_) if lower_url.starts_with("https://") || lower_url.starts_with("http://") => true,
        Some(user) => user.contains(':'),
        None => {
            !url.contains("://")
                && !url.starts_with(['/', '.'])
                && url
                    .split_once('@')
                    .is_some_and(|(user, _)| user.contains(':'))
        }
    };
    if bad || !scheme_ok || embedded_credentials {
        return Err(install_error(
            plugin_id,
            "invalid git plugin url (unsupported scheme or embedded credentials)".to_string(),
        ));
    }
    // `http://` and `git://` are plaintext and unauthenticated:
    // a network attacker can substitute the plugin code that
    // will run as the daemon user. Loopback stays allowed for
    // local development/tests; anything else must use
    // https/ssh (or a local path).
    if lower_url.starts_with("http://") || lower_url.starts_with("git://") {
        let host = authority
            .rsplit('@')
            .next()
            .unwrap_or("")
            .to_ascii_lowercase();
        let host = if let Some(rest) = host.strip_prefix('[') {
            rest.split(']').next().unwrap_or(rest)
        } else {
            host.split(':').next().unwrap_or("")
        };
        let host = host.trim_end_matches('.');
        let loopback = host == "localhost"
            || host.ends_with(".localhost")
            || host.parse::<std::net::IpAddr>().is_ok_and(|ip| {
                ip.is_loopback()
                    || matches!(ip, std::net::IpAddr::V6(v6)
                            if v6.to_ipv4_mapped().is_some_and(|v4| v4.is_loopback()))
            });
        if !loopback {
            return Err(install_error(
                plugin_id,
                "invalid git plugin url (http:// and git:// are plaintext; \
                 use https:// or ssh://, or a loopback host for local development)"
                    .to_string(),
            ));
        }
    }
    Ok(())
}

fn validate_git_ref(plugin_id: &str, git_ref: &str) -> Result<()> {
    let bad = git_ref.is_empty()
        || git_ref.starts_with('-')
        || git_ref.contains("..")
        || !git_ref
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-' | '/'));
    if bad {
        return Err(install_error(
            plugin_id,
            format!("invalid git plugin ref '{}'", log_field(git_ref)),
        ));
    }
    Ok(())
}

/// Resolve a configured plugin source to the directory holding its
/// manifest. `directory` sources resolve `path` against the core
/// home; `git` sources clone/fetch into
/// `<core-home>/plugin-installs/<id>` and check out the configured
/// ref (or the remote default branch). An existing install whose
/// origin URL changed, or with local modifications, is an error —
/// never silently deleted or reset. Registry sources remain
/// unimplemented and error explicitly.
pub fn resolve_plugin_source(
    core_home: &Path,
    plugin_id: &str,
    entry: &agents_core::PluginSourceConfig,
) -> Result<PathBuf> {
    resolve_plugin_source_with_cancel(core_home, plugin_id, entry, None)
}

/// [`resolve_plugin_source`] with cooperative cancellation:
/// the token is checked before any filesystem mutation and
/// between git steps, and rides into every `git` command
/// (see [`run_git`]), so aborting the requesting handler
/// group-kills an in-flight clone/fetch instead of leaving
/// it running detached on the blocking pool. A checkout
/// already renamed into place before cancellation landed
/// stays (it is a valid install of the configured source);
/// nothing is spawned from it by this call.
pub fn resolve_plugin_source_with_cancel(
    core_home: &Path,
    plugin_id: &str,
    entry: &agents_core::PluginSourceConfig,
    cancel: Option<agents_core::subprocess::CancelToken>,
) -> Result<PathBuf> {
    check_resolve_cancelled(plugin_id, cancel.as_ref())?;
    match entry.source.as_str() {
        "directory" => {
            if entry.path.is_empty() {
                return Err(install_error(
                    plugin_id,
                    "directory plugin source requires 'path'".to_string(),
                ));
            }
            let path = PathBuf::from(&entry.path);
            Ok(if path.is_absolute() {
                path
            } else {
                core_home.join(path)
            })
        }
        "git" => install_git_plugin(core_home, plugin_id, entry, cancel.as_ref()),
        other => Err(install_error(
            plugin_id,
            format!(
                "plugin source '{}' is not supported (use 'directory' or 'git')",
                log_field(other)
            ),
        )),
    }
}

/// Best-effort directory for a failed entry whose source
/// never resolved, so `plugin.list` still points somewhere
/// meaningful: the configured directory path, or the git
/// install checkout (plus `subdir`) for other sources.
pub fn plugin_source_directory(
    core_home: &Path,
    plugin_id: &str,
    entry: &agents_core::PluginSourceConfig,
) -> PathBuf {
    if entry.source == "directory" && !entry.path.is_empty() {
        let path = PathBuf::from(&entry.path);
        return if path.is_absolute() {
            path
        } else {
            core_home.join(path)
        };
    }
    let checkout = core_home.join("plugin-installs").join(plugin_id);
    match entry.subdir.as_deref() {
        Some(subdir) if !subdir.is_empty() => checkout.join(subdir),
        _ => checkout,
    }
}

/// How old `.git/index.lock` must be before it is treated as
/// crash debris rather than a live git process. Git writes the
/// lock for the duration of an index update (seconds); a lock
/// older than this with no checkout progress is stale.
const STALE_INDEX_LOCK: Duration = Duration::from_secs(600);

fn pid_alive(pid: u32) -> bool {
    #[cfg(unix)]
    {
        if pid == 0 || pid > i32::MAX as u32 {
            return false;
        }
        // SAFETY: kill with signal 0 only probes existence.
        let rc = unsafe { libc::kill(pid as i32, 0) };
        rc == 0 || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
        true
    }
}

/// Sweep orphaned clone staging dirs (`.<id>.clone-<pid>`)
/// whose owning process is gone: a kill/crash mid-clone left
/// them behind forever, one full checkout per crash. A staging
/// dir whose pid is alive (or unparseable) is left alone.
fn sweep_orphan_clone_staging(installs: &Path) {
    let Ok(entries) = std::fs::read_dir(installs) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        let Some((_, pid)) = name
            .strip_prefix('.')
            .and_then(|rest| rest.rsplit_once(".clone-"))
        else {
            continue;
        };
        let Ok(pid) = pid.parse::<u32>() else {
            continue;
        };
        if pid != std::process::id() && !pid_alive(pid) {
            eprintln!(
                "plugin install: removing orphaned clone staging {}",
                log_field(&entry.path().to_string_lossy())
            );
            let _ = agents_fs::atomic_file::remove_dir_all_durable(&entry.path());
        }
    }
}

/// Recover a stale `.git/index.lock` in an installed checkout
/// (crash/kill during a previous checkout/fetch index update
/// wedged every later update with git's lock error). A fresh
/// lock is a clear error instead: a live git process may hold
/// it, and removing it could corrupt the index.
fn recover_stale_index_lock(plugin_id: &str, checkout: &Path) -> Result<()> {
    let git_dir = checkout.join(".git");
    let git_dir = if git_dir.is_file() {
        // `gitdir: <path>` pointer (worktree/submodule layout).
        // Capped: a hostile/huge `.git` pointer file must not be
        // read whole just to find the git dir for index.lock.
        let text = agents_core::read_to_string_capped(&git_dir, 4096).unwrap_or_default();
        match text.trim().strip_prefix("gitdir:").map(str::trim) {
            Some(path) if Path::new(path).is_absolute() => PathBuf::from(path),
            Some(path) => checkout.join(path),
            None => return Ok(()),
        }
    } else {
        git_dir
    };
    let lock = git_dir.join("index.lock");
    let Ok(metadata) = std::fs::metadata(&lock) else {
        return Ok(());
    };
    let age = metadata
        .modified()
        .ok()
        .and_then(|modified| modified.elapsed().ok())
        .unwrap_or(Duration::ZERO);
    if age >= STALE_INDEX_LOCK {
        eprintln!(
            "plugin '{}': removing stale {} (age {age:?})",
            log_field(plugin_id),
            log_field(&lock.to_string_lossy())
        );
        agents_fs::atomic_file::remove_file_durable(&lock)
            .map_err(|e| install_error(plugin_id, format!("remove stale index.lock: {e}")))?;
        Ok(())
    } else {
        Err(install_error(
            plugin_id,
            format!(
                "{} exists (age {age:?}); another git process may be updating the \
                 plugin checkout — retry later, or remove it if no git process is running",
                log_field(&lock.to_string_lossy())
            ),
        ))
    }
}

/// A checkout's `.git/config` must not redirect the pinned origin:
/// `url.*.insteadOf`/`pushInsteadOf` rewrite the fetch target away
/// from the configured URL the origin check compares against,
/// `core.sshCommand`/`core.gitProxy`/`credential.helper` turn the
/// fetch into local code execution / credential disclosure, and
/// `include.path` smuggles any of those in from another file.
/// The subsection forms execute just the same and are refused
/// too: `credential.<context>.helper` on fetch,
/// `filter.<name>.clean`/`smudge`/`process` on checkout/status,
/// `merge.<name>.driver` on merge, and
/// `diff.<name>.textconv`/`command` on diff. Fetch-shape keys
/// are refused too: a non-canonical `remote.<name>.fetch`
/// refspec (see `is_canonical_remote_fetch`), `mirror`/`prune`/
/// `tagOpt` change which refs the pinned fetch writes or
/// deletes, `submodule.<name>.fetchRecurseSubmodules` recurses
/// into submodule remotes, and partial-clone state
/// (`extensions.partialClone`, `remote.<name>.promisor`/
/// `partialCloneFilter`) makes later fetches pull missing
/// objects from a promisor remote on demand. A subsection may
/// itself contain dots (`credential.https://host.helper`), so
/// the check is prefix + non-empty middle + suffix, never a
/// fixed segment count. Global operator config is untouched;
/// only local keys refuse.
fn is_local_git_config_redirect_key(key: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    let subsection = |prefix: &str, suffixes: &[&str]| {
        lower.strip_prefix(prefix).is_some_and(|rest| {
            suffixes.iter().any(|suffix| {
                rest.strip_suffix(suffix)
                    .is_some_and(|middle| !middle.is_empty())
            })
        })
    };
    // http/https transport redirection, bare and per-URL
    // subsection forms: TLS verification off, proxy reroute,
    // injected headers (credential disclosure), cookie/CA files.
    let http_keys = [
        ".sslverify",
        ".proxy",
        ".extraheader",
        ".cookiefile",
        ".sslcainfo",
        // Client cert/key/CA path substitution and redirect
        // following reroute or re-credential the fetch just
        // like the keys above.
        ".sslcert",
        ".sslkey",
        ".sslcapath",
        ".followredirects",
        // CRL substitution and public-key pinning re-anchor TLS
        // trust for the fetch just like the CA keys above.
        ".sslcrlfile",
        ".pinnedpubkey",
    ];
    // `http.proxySSL*` (proxySSLCert/Key/CAInfo/CAPath/Verify,
    // proxySSLCertPasswordProtected): the final key segment
    // starts with `proxyssl`, bare (`http.proxysslverify`) or
    // per-URL (`http.<url>.proxysslcert`). A segment that merely
    // contains it (`http.proxysslverify.evil`) is some other key
    // git does not read for the proxy, so it stays allowed.
    let http_proxy_ssl = ["http.", "https."].iter().any(|prefix| {
        lower.strip_prefix(prefix).is_some_and(|rest| {
            rest.rsplit('.')
                .next()
                .is_some_and(|last| last.starts_with("proxyssl"))
        })
    });
    subsection("url.", &[".insteadof", ".pushinsteadof"])
        || subsection("credential.", &[".helper"])
        || subsection("filter.", &[".clean", ".smudge", ".process"])
        || subsection("merge.", &[".driver"])
        || subsection("diff.", &[".textconv", ".command"])
        // Remote transport programs/proxy execute or reroute on
        // fetch even when the origin URL itself is pinned, and
        // the fetch-shape / partial-clone keys reshape which
        // refs and objects that fetch pulls.
        || subsection(
            "remote.",
            &[
                ".uploadpack",
                ".receivepack",
                ".proxy",
                ".fetch",
                ".mirror",
                ".prune",
                ".tagopt",
                ".promisor",
                ".partialclonefilter",
            ],
        )
        || subsection("submodule.", &[".fetchrecursesubmodules"])
        || http_proxy_ssl
        || subsection("http.", &http_keys)
        || subsection("https.", &http_keys)
        || subsection("protocol.", &[".allow"])
        || matches!(
            lower.as_str(),
            "core.sshcommand"
                | "core.gitproxy"
                | "credential.helper"
                | "include.path"
                // worktreeConfig makes git read config.worktree,
                // smuggling every key above past this local scan.
                | "extensions.worktreeconfig"
                // Partial-clone extension state (with the remote
                // promisor keys above) defers object fetches to
                // a promisor remote.
                | "extensions.partialclone"
                | "core.worktree"
                | "fetch.recursesubmodules"
                | "submodule.recurse"
                | "protocol.allow"
                | "http.sslverify"
                | "http.proxy"
                | "http.extraheader"
                | "http.cookiefile"
                | "http.sslcainfo"
                | "http.sslcert"
                | "http.sslkey"
                | "http.sslcapath"
                | "http.followredirects"
                | "http.sslcrlfile"
                | "http.pinnedpubkey"
                | "https.sslverify"
                | "https.proxy"
                | "https.extraheader"
                | "https.cookiefile"
                | "https.sslcainfo"
                | "https.sslcert"
                | "https.sslkey"
                | "https.sslcapath"
                | "https.followredirects"
                | "https.sslcrlfile"
                | "https.pinnedpubkey"
        )
        || lower.starts_with("fetch.fsck.")
        || subsection("includeif.", &[".path"])
}

/// The one `remote.<name>.fetch` value a plain clone writes
/// itself, and the only one an existing checkout may keep:
/// every remote branch maps to its same-named remote-tracking
/// ref. Any other refspec can write fetched refs over
/// `refs/remotes/origin/HEAD` or a pinned branch/tag, drop the
/// force flag so updates silently stall, or fetch refs outside
/// `refs/heads/` entirely. The remote name is case-sensitive,
/// so the canonical value must spell it exactly as the key
/// does; section/key case (`Remote.origin.Fetch`) does not
/// matter to git and does not matter here.
fn is_canonical_remote_fetch(key: &str, value: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    let Some(name) = lower
        .strip_prefix("remote.")
        .and_then(|rest| rest.strip_suffix(".fetch"))
        .filter(|name| !name.is_empty())
        .map(|_| &key["remote.".len()..key.len() - ".fetch".len()])
    else {
        return false;
    };
    value == format!("+refs/heads/*:refs/remotes/{name}/*")
}

fn reject_local_git_config_redirects(
    plugin_id: &str,
    checkout: &str,
    cancel: Option<&agents_core::subprocess::CancelToken>,
) -> Result<()> {
    let keys = run_git(
        plugin_id,
        &["-C", checkout, "config", "--local", "--list", "--name-only"],
        cancel,
    )?;
    for key in keys.lines().map(str::trim) {
        if !is_local_git_config_redirect_key(key) {
            continue;
        }
        // `remote.<name>.fetch` is the one denied key git clone
        // writes itself, so it is value-checked instead of
        // refused outright: every value must be the canonical
        // clone refspec. A value-less key yields no lines and
        // refuses (fail closed), as does a second, non-canonical
        // refspec beside the canonical one.
        let lower = key.to_ascii_lowercase();
        if lower.starts_with("remote.") && lower.ends_with(".fetch") {
            let values = run_git(
                plugin_id,
                &["-C", checkout, "config", "--local", "--get-all", key],
                cancel,
            )?;
            let mut lines = values.lines().map(str::trim).peekable();
            if lines.peek().is_some() && lines.all(|value| is_canonical_remote_fetch(key, value)) {
                continue;
            }
        }
        return Err(install_error(
            plugin_id,
            format!(
                "installed plugin checkout .git/config sets '{}', which can \
                 redirect the pinned origin or execute on fetch; refusing to \
                 update it",
                log_field(key)
            ),
        ));
    }
    Ok(())
}

fn install_git_plugin(
    core_home: &Path,
    plugin_id: &str,
    entry: &agents_core::PluginSourceConfig,
    cancel: Option<&agents_core::subprocess::CancelToken>,
) -> Result<PathBuf> {
    if !is_valid_plugin_id(plugin_id) {
        return Err(install_error(
            plugin_id,
            format!(
                "invalid plugin id '{}' for git install",
                log_field(plugin_id)
            ),
        ));
    }
    let url = entry.url.as_deref().unwrap_or("");
    validate_git_url(plugin_id, url)?;
    if let Some(git_ref) = entry.git_ref.as_deref() {
        validate_git_ref(plugin_id, git_ref)?;
    }
    let subdir = entry.subdir.as_deref().unwrap_or("");
    if Path::new(subdir).is_absolute()
        || Path::new(subdir)
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return Err(install_error(
            plugin_id,
            format!("invalid git plugin subdir '{}'", log_field(subdir)),
        ));
    }

    check_resolve_cancelled(plugin_id, cancel)?;
    let installs = core_home.join("plugin-installs");
    // Private before the sweep or any git work touches it: a
    // symlinked installs dir is refused instead of sweeping
    // or cloning into its target, and a loose one tightens.
    agents_fs::ensure_private_dir(&installs)
        .map_err(|e| install_error(plugin_id, format!("create plugin-installs: {e}")))?;
    check_resolve_cancelled(plugin_id, cancel)?;
    sweep_orphan_clone_staging(&installs);
    let checkout = installs.join(plugin_id);
    let checkout_str = checkout.display().to_string();
    if checkout.join(".git").exists() {
        reject_local_git_config_redirects(plugin_id, &checkout_str, cancel)?;
        let origin = run_git(
            plugin_id,
            &["-C", &checkout_str, "remote", "get-url", "origin"],
            cancel,
        )?;
        if origin != url {
            // Never echo the origin: an existing checkout's
            // origin may embed credentials.
            return Err(install_error(
                plugin_id,
                format!(
                    "installed plugin origin does not match configured url; \
                     remove {} to reinstall",
                    log_field(&checkout.to_string_lossy())
                ),
            ));
        }
        let dirty = run_git(
            plugin_id,
            &["-C", &checkout_str, "status", "--porcelain"],
            cancel,
        )?;
        if !dirty.is_empty() {
            return Err(install_error(
                plugin_id,
                format!(
                    "installed plugin checkout {} has local modifications; \
                     refusing to update it",
                    log_field(&checkout.to_string_lossy())
                ),
            ));
        }
        run_git(
            plugin_id,
            &["-C", &checkout_str, "fetch", "--tags", "--prune", "origin"],
            cancel,
        )?;
    } else if checkout.exists() {
        return Err(install_error(
            plugin_id,
            format!(
                "plugin install path {} exists and is not a git checkout",
                log_field(&checkout.to_string_lossy())
            ),
        ));
    } else {
        // Clone beside the target, then rename, so a failed clone
        // never leaves a half-install that blocks the next start.
        check_resolve_cancelled(plugin_id, cancel)?;
        let staging = installs.join(format!(".{plugin_id}.clone-{}", std::process::id()));
        let _ = agents_fs::atomic_file::remove_dir_all_durable(&staging);
        let staging_str = staging.display().to_string();
        let cloned = run_git(plugin_id, &["clone", "--quiet", url, &staging_str], cancel);
        if let Err(e) = cloned {
            let _ = agents_fs::atomic_file::remove_dir_all_durable(&staging);
            return Err(e);
        }
        // Cancellation landing between clone and rename
        // installs nothing: drop the staging checkout rather
        // than committing an install nobody asked for anymore.
        if let Err(e) = check_resolve_cancelled(plugin_id, cancel) {
            let _ = agents_fs::atomic_file::remove_dir_all_durable(&staging);
            return Err(e);
        }
        agents_fs::atomic_file::rename_durable(&staging, &checkout).map_err(|e| {
            let _ = agents_fs::atomic_file::remove_dir_all_durable(&staging);
            install_error(plugin_id, format!("install plugin checkout: {e}"))
        })?;
    }

    check_resolve_cancelled(plugin_id, cancel)?;
    // Check out the pinned ref, else the remote default branch.
    // A bare branch name resolves to its remote-tracking ref so
    // updates actually move; tags and commits resolve directly.
    let target = match entry.git_ref.as_deref() {
        Some(git_ref) => {
            let remote_ref = format!("origin/{git_ref}");
            let exists = run_git(
                plugin_id,
                &[
                    "-C",
                    &checkout_str,
                    "rev-parse",
                    "--verify",
                    "--quiet",
                    &format!("{remote_ref}^{{commit}}"),
                ],
                cancel,
            )
            .is_ok();
            if exists {
                remote_ref
            } else {
                git_ref.to_string()
            }
        }
        None => "origin/HEAD".to_string(),
    };
    check_resolve_cancelled(plugin_id, cancel)?;
    recover_stale_index_lock(plugin_id, &checkout)?;
    run_git(
        plugin_id,
        &[
            "-C",
            &checkout_str,
            "checkout",
            "--quiet",
            "--detach",
            &target,
        ],
        cancel,
    )?;
    check_resolve_cancelled(plugin_id, cancel)?;

    let directory = checkout.join(subdir);
    // Symlink containment: a `subdir` symlink (or a symlinked
    // component inside the checkout) must not resolve the plugin
    // directory outside the pinned checkout.
    if let (Ok(root), Ok(resolved)) = (
        std::fs::canonicalize(&checkout),
        std::fs::canonicalize(&directory),
    ) {
        if !resolved.starts_with(&root) {
            return Err(install_error(
                plugin_id,
                format!(
                    "git plugin subdir '{}' resolves outside the checkout ({}); refusing",
                    log_field(subdir),
                    log_field(&resolved.to_string_lossy())
                ),
            ));
        }
    }
    if !manifest_path(&directory).is_file() {
        return Err(install_error(
            plugin_id,
            format!(
                "git plugin checkout has no {MANIFEST_FILENAME} at {}",
                log_field(&directory.to_string_lossy())
            ),
        ));
    }
    Ok(directory)
}

/// Synchronous validity of the plugin generation that issued
/// one host callback. The runtime only dispatches a callback
/// from the current, `Running` generation, but that check
/// cannot cover awaits inside the host handler: the plugin
/// may stop, crash, restart, or be replaced while the handler
/// queues on its own locks. A handler that commits a side
/// effect after an await must therefore recheck
/// [`Self::is_current`] synchronously at its commit point —
/// under whatever lock serializes the commit, with no await
/// between the check and the effect — and refuse without
/// consuming dedupe/rate budget or fanning anything out when
/// it is stale. Once the check passes, the commit linearizes
/// at that instant even if the generation ends immediately
/// after.
#[derive(Clone)]
pub struct PluginGenerationValidity {
    predicate: Arc<dyn Fn() -> bool + Send + Sync>,
}

impl PluginGenerationValidity {
    /// Wrap a validity predicate. The runtime builds these
    /// from the issuing generation; embedders driving a
    /// [`PluginHost`] directly (and tests) supply their own.
    /// The predicate must be cheap, synchronous, and
    /// monotonic: once it answers `false` for a generation it
    /// must never answer `true` again.
    pub fn from_predicate(predicate: impl Fn() -> bool + Send + Sync + 'static) -> Self {
        PluginGenerationValidity {
            predicate: Arc::new(predicate),
        }
    }

    /// Validity bound to one spawn generation of `process`:
    /// current only while that exact generation is still the
    /// published one and still `Running` (a crash leaves the
    /// generation number in place, so the running marker is
    /// what invalidates it; stop/restart/replace bump the
    /// generation itself).
    fn for_process(process: &Arc<PluginProcess>, generation: u64) -> Self {
        let process = process.clone();
        Self::from_predicate(move || {
            generation != 0
                && process.generation.load(Ordering::SeqCst) == generation
                && process.running_generation.load(Ordering::SeqCst) == generation
        })
    }

    /// Whether the issuing generation is still current and
    /// running. See the type docs for the commit discipline.
    pub fn is_current(&self) -> bool {
        (self.predicate)()
    }
}

impl std::fmt::Debug for PluginGenerationValidity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PluginGenerationValidity")
            .field("current", &self.is_current())
            .finish()
    }
}

/// Host services a plugin may call back into. Implementations must
/// assume the permission check already passed. `validity` is
/// the issuing generation's commit predicate (see
/// [`PluginGenerationValidity`]): read-only handlers may
/// ignore it, but a handler with a side effect that can queue
/// behind an await must recheck it at the commit point.
#[async_trait::async_trait]
pub trait PluginHost: Send + Sync {
    async fn handle(
        &self,
        plugin_id: &str,
        method: &str,
        params: Value,
        validity: PluginGenerationValidity,
    ) -> Result<Value>;
}

fn host_method_permission(method: &str) -> Option<&'static str> {
    match method {
        "host.daemon.info" => Some("daemon.read"),
        "host.agent.list" => Some("workspace.read"),
        "host.notification.send" => Some("daemon.manage"),
        "host.settings.get" => Some("daemon.read"),
        "host.settings.set" => Some("daemon.manage"),
        _ => None,
    }
}

const MAX_PENDING_REQUESTS: usize = 256;
const MAX_TUNNEL_EXPOSURES: usize = 64;
/// Usage checks in flight at once during
/// [`PluginManager::list_usage_reports`]. Each check may wait
/// out the full per-request timeout (30s by default) and a
/// plugin may declare 32 sources, so checking sequentially
/// let one listing run for many minutes; checking unbounded
/// would instead let every declared source across every
/// plugin respawn/write at once.
const MAX_CONCURRENT_USAGE_CHECKS: usize = 8;
/// Hook invocations in flight at once during one dispatch
/// (`emit_hook_to_plugins`). Spawning every target at once
/// cloned the payload per plugin and let every plugin
/// answer — and retain its result — simultaneously; queued
/// invocations clone the shared payload and write only
/// once a slot frees.
const MAX_CONCURRENT_HOOK_INVOCATIONS: usize = 8;

/// Run `futures` with at most `concurrency` polled at a time
/// until all finish or `deadline` (when given) passes,
/// returning one slot per input in input order (`None` =
/// unfinished at the deadline; its future is dropped,
/// never polled again). Futures are only polled once a
/// slot frees, so a queued future's side effects (respawn,
/// request write) do not start early. Polling in place —
/// rather than spawning — keeps the futures free to borrow
/// the manager. `on_complete(slot, value)` transforms each
/// value in completion order before it is retained in its
/// slot, so a caller with an aggregate retained budget
/// (the usage listing, a hook dispatch) drops an
/// over-budget value the moment it lands instead of
/// accumulating every result first and trimming
/// afterwards.
async fn run_bounded_until<Fut, T>(
    futures: Vec<Fut>,
    concurrency: usize,
    deadline: Option<tokio::time::Instant>,
    mut on_complete: impl FnMut(usize, T) -> T,
) -> Vec<Option<T>>
where
    Fut: std::future::Future<Output = T>,
{
    let mut results: Vec<Option<T>> = (0..futures.len()).map(|_| None).collect();
    let mut queued: VecDeque<(usize, std::pin::Pin<Box<Fut>>)> = futures
        .into_iter()
        .enumerate()
        .map(|(index, future)| (index, Box::pin(future)))
        .collect();
    let mut active: Vec<(usize, std::pin::Pin<Box<Fut>>)> = Vec::new();
    let run = std::future::poll_fn(|cx| {
        loop {
            while active.len() < concurrency.max(1) {
                match queued.pop_front() {
                    Some(item) => active.push(item),
                    None => break,
                }
            }
            if active.is_empty() {
                return std::task::Poll::Ready(());
            }
            let mut progressed = false;
            let mut index = 0;
            while index < active.len() {
                match active[index].1.as_mut().poll(cx) {
                    std::task::Poll::Ready(value) => {
                        let (slot, _) = active.remove(index);
                        results[slot] = Some(on_complete(slot, value));
                        progressed = true;
                    }
                    std::task::Poll::Pending => index += 1,
                }
            }
            if !progressed {
                // Every active future registered this waker;
                // the deadline timer wakes us regardless.
                return std::task::Poll::Pending;
            }
        }
    });
    match deadline {
        Some(deadline) => {
            let _ = tokio::time::timeout_at(deadline, run).await;
        }
        None => run.await,
    }
    results
}

/// RAII for one reserved (not yet live) tunnel exposure:
/// dropping it before [`Self::disarm`] releases the slot
/// synchronously and sends a detached close for the exposure
/// id. The old code removed the reservation only on the
/// request/stamp error paths, so aborting (or timing out and
/// dropping) a `tunnel_open` future while the plugin request
/// was in flight leaked the slot against
/// [`MAX_TUNNEL_EXPOSURES`] forever — 64 aborted opens
/// permanently refused every later open. Releasing the slot
/// alone still leaked the exposure itself: the plugin may
/// have opened it (a live public URL) before the abort, and
/// nothing tracked the id any more. The detached close is
/// queued on the same stdio stream after the open, so the
/// plugin processes open-then-close in order; a plugin that
/// never opened (or refused) answers unknown-exposure and
/// the result is ignored. It goes through `request_process`
/// directly, never `ensure_running`, so it cannot respawn a
/// stopped plugin to close an exposure its dead generation
/// owned. `exposures` is a std mutex precisely so the slot
/// release needs no runtime; the runtime handle is captured
/// at construction for the detached close (no handle, no
/// close — the slot still releases).
struct TunnelReservationGuard {
    exposures: Arc<StdMutex<HashMap<String, TunnelExposure>>>,
    exposure_id: String,
    process: Arc<PluginProcess>,
    provider_id: String,
    request_timeout: Duration,
    write_timeout: Duration,
    handle: Option<tokio::runtime::Handle>,
    armed: bool,
}

impl TunnelReservationGuard {
    /// The reservation was promoted to live; keep it.
    fn disarm(&mut self) {
        self.armed = false;
    }

    /// The open frame provably never reached the plugin
    /// (authority-epoch refusal before the write): release
    /// the slot with no detached close.
    fn release_without_close(&mut self) {
        let mut exposures = self
            .exposures
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if exposures
            .get(&self.exposure_id)
            .is_some_and(|exposure| !exposure.live)
        {
            exposures.remove(&self.exposure_id);
        }
        drop(exposures);
        self.armed = false;
    }
}

impl Drop for TunnelReservationGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let should_close = {
            let mut exposures = self
                .exposures
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            // Only ever release our own still-reserved entry:
            // a live entry is owned by the settled open (and
            // must not be closed under it), and an absent one
            // was already cleared by stop/restart/shutdown —
            // the plugin may still hold that exposure, so the
            // detached close still goes out. Exposure ids are
            // never reused, so this cannot name a successor's
            // slot.
            match exposures.get(&self.exposure_id) {
                Some(exposure) if exposure.live => false,
                Some(_) => {
                    exposures.remove(&self.exposure_id);
                    true
                }
                None => true,
            }
        };
        if !should_close {
            return;
        }
        if let Some(handle) = &self.handle {
            let process = self.process.clone();
            let provider_id = self.provider_id.clone();
            let exposure_id = self.exposure_id.clone();
            let request_timeout = self.request_timeout;
            let write_timeout = self.write_timeout;
            handle.spawn(async move {
                let _ = request_process(
                    &process,
                    "plugin.tunnel.close",
                    json!({ "providerId": provider_id, "exposureId": exposure_id }),
                    request_timeout,
                    write_timeout,
                    None,
                    // Cleanup close: must run even though the
                    // issuing session is gone.
                    None,
                )
                .await;
            });
        }
    }
}

/// RAII for one claimed tunnel close: `tunnel_close` marks
/// the live entry `closing` with a unique token before any
/// await, so the entry stays tracked (and counted against
/// the cap, and cleared by stop/restart/shutdown) while the
/// close is in flight instead of being removed only after
/// the plugin answered — aborting in that window used to
/// leave a live entry for an exposure the plugin had
/// already closed. Dropping the guard (abort, or an error
/// that does not settle the exposure) restores the entry to
/// plain live, but only while it still carries this claim's
/// token: a clear that removed it, or a successor claim,
/// is never overwritten. Success — or a plugin answer that
/// the exposure is unknown / the generation is gone —
/// settles through [`Self::settle_remove`].
struct TunnelCloseGuard {
    exposures: Arc<StdMutex<HashMap<String, TunnelExposure>>>,
    exposure_id: String,
    token: u64,
    armed: bool,
}

impl TunnelCloseGuard {
    /// The exposure is closed (or known gone): remove the
    /// entry if it still carries this claim's token.
    fn settle_remove(&mut self) {
        let mut exposures = self
            .exposures
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if exposures
            .get(&self.exposure_id)
            .is_some_and(|exposure| exposure.closing == Some(self.token))
        {
            exposures.remove(&self.exposure_id);
        }
        self.armed = false;
    }
}

impl Drop for TunnelCloseGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut exposures = self
            .exposures
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(exposure) = exposures.get_mut(&self.exposure_id) {
            if exposure.closing == Some(self.token) {
                exposure.closing = None;
            }
        }
    }
}

/// One tracked tunnel exposure. `live` is false while the
/// opening request is still in flight: the slot is reserved
/// (it counts against [`MAX_TUNNEL_EXPOSURES`]) before the
/// request is sent, so concurrent opens cannot all pass the
/// cap check and then insert past it, but a reserved exposure
/// cannot be closed until the open settles. `closing` holds
/// the claim token of an in-flight close (see
/// [`TunnelCloseGuard`]); a claimed exposure refuses a
/// second concurrent close.
struct TunnelExposure {
    plugin_id: String,
    provider_id: String,
    live: bool,
    closing: Option<u64>,
}

struct Pending {
    tx: oneshot::Sender<std::result::Result<ChargedPluginResult, (i64, String)>>,
    /// Spawn generation that owns this request; a reader from
    /// an older generation must never resolve it.
    generation: u64,
}

/// One generation's validated `initialize` declarations.
#[derive(Clone, Default)]
struct DeclaredSet {
    tools: Vec<PluginToolDefinition>,
    hooks: Vec<String>,
    usage_sources: Vec<PluginUsageSource>,
    tunnel_providers: Vec<PluginTunnelProvider>,
    worktree_manager: Option<PluginWorktreeManager>,
    providers: Vec<PluginProviderContribution>,
}

struct ProcessInner {
    child: Option<Child>,
    /// Spawned child pid; on Unix it is also the process-group id
    /// (the child leads its own group), retained after the leader
    /// exits so shutdown/oversize kills still reach grandchildren.
    pid: Option<u32>,
    next_id: u64,
    status: PluginStatus,
    /// Declarations of the current generation. Cleared when a
    /// spawn begins, so a respawning plugin never advertises the
    /// previous generation's tools while `initialize` runs.
    declarations: Arc<DeclaredSet>,
    /// Last successfully initialized declarations, retained
    /// across a crash so callers can be authorized (or refused)
    /// before a respawn is triggered on their behalf. The
    /// post-respawn check against `declarations` stays
    /// authoritative.
    last_known: Option<Arc<DeclaredSet>>,
    /// Timestamps of recent auto-restart attempts (budget).
    auto_restarts: VecDeque<Instant>,
    last_error: Option<String>,
    malformed_lines: u64,
}

struct PluginProcess {
    id: String,
    directory: PathBuf,
    /// `None` for a failed entry recorded before a manifest
    /// could be loaded (source resolution or manifest error):
    /// visible in `list`/`logs` with its stored error, but
    /// there is nothing to spawn, so restart reports that
    /// error instead of respawning. `Some` once a manifest
    /// validated, even if spawn/initialize then failed.
    manifest: Option<PluginManifest>,
    granted: HashSet<String>,
    inner: Mutex<ProcessInner>,
    /// Plugin stdin under its own lock, tagged with the
    /// generation and pid that own it: a write to a plugin
    /// that stopped reading must not hold `inner` (status,
    /// shutdown, pending insert) hostage for the write
    /// timeout. Frame atomicity is the stdin lock alone;
    /// the generation tag stops a stale writer clearing or
    /// writing a successor's stream, and the pid captured
    /// with that generation is the only group a wedged
    /// writer may kill — a shared pid cell published by a
    /// respawn blocked behind the wedged writer would name
    /// the successor's group instead. Lock order is
    /// `inner` -> `stdin` where both are taken (spawn);
    /// write/shutdown paths take `stdin` alone (shutdown
    /// only `try_lock`, so it never queues behind a wedged
    /// write).
    stdin: Mutex<Option<(u64, Option<u32>, ChildStdin)>>,
    /// Bounded host-callback task slots (see
    /// MAX_HOST_CALLBACK_TASKS) + dropped-callback count.
    host_callback_slots: Arc<tokio::sync::Semaphore>,
    dropped_host_callbacks: AtomicU64,
    /// In-flight host->plugin requests, under a synchronous
    /// lock separate from `inner`: the request RAII guard must
    /// remove its entry in `Drop`, and `tokio::spawn` there
    /// panics when the guard is dropped outside a runtime (or
    /// during runtime shutdown). Critical sections are short
    /// and never await. Lock order is `inner` -> `pending`
    /// wherever both are held (insert/drain stay atomic with
    /// the status/stdin state in `inner`); the guard, timeout,
    /// and response paths take `pending` alone and never
    /// acquire `inner` while holding it.
    pending: StdMutex<HashMap<u64, Pending>>,
    /// Serializes lifecycle transitions (initial spawn,
    /// crash respawn, explicit restart, shutdown) so two
    /// callers can never spawn the same plugin concurrently
    /// or resurrect it past a shutdown. Held across
    /// `initialize`; ordinary requests do not take it.
    lifecycle: Mutex<()>,
    /// Test-only counts of tasks currently queued on the
    /// lifecycle / stdin / inner locks (see
    /// `lock_lifecycle` / `lock_stdin` / `lock_inner`):
    /// queue-ordering tests condition-wait on a caller
    /// actually reaching the queue instead of sleeping a
    /// fixed delay and assuming it arrived.
    #[cfg(test)]
    lifecycle_waiters: AtomicUsize,
    #[cfg(test)]
    stdin_waiters: AtomicUsize,
    #[cfg(test)]
    inner_waiters: AtomicUsize,
    /// Current spawn generation, bumped on every spawn and
    /// every shutdown transition. Readers, pending requests,
    /// stdin writes, and host callbacks carry the generation
    /// they belong to and are dropped once it is stale — a
    /// grandchild holding the old stdout pipe open cannot
    /// resolve the new generation's requests, call host
    /// methods, or mark it crashed when the pipe finally EOFs.
    generation: AtomicU64,
    /// Generation currently published `Running`, or 0 when
    /// none is. Mirrors `inner.status == Running` for the
    /// synchronous [`PluginGenerationValidity`] check host
    /// handlers run at their commit point, where taking the
    /// async `inner` lock would reopen the await window the
    /// check exists to close. Set under `inner` with the
    /// `Running` publish; cleared on every transition out of
    /// `Running` that does not bump `generation` (crash,
    /// failed), and on stop/spawn publishes too.
    running_generation: AtomicU64,
    /// Set by `shutdown_all`: auto-restart must never
    /// resurrect this registration. An explicit `restart`
    /// issued after the shutdown completed clears it.
    terminal: AtomicBool,
    /// Generation whose stdin write was cancelled mid-frame
    /// (0 = none): that stream may hold a partial frame, so no
    /// further frame may be written to that generation.
    /// Generation-scoped (and only ever raised via `fetch_max`
    /// in the write guard's `Drop`) so a stale guard dropping
    /// after a respawn can never poison the successor, and no
    /// reset-on-spawn is needed.
    write_poisoned_generation: AtomicU64,
    logs: StdMutex<LogBuffer>,
    /// Plugin-originated log lines the shared bucket refused
    /// (stderr, blank/malformed stdout, `plugin.log`): the
    /// next admitted line carries the coalesced count, so a
    /// flood is accounted without a log line per refusal.
    suppressed_log_lines: AtomicU64,
    host_callback_bucket: StdMutex<TokenBucket>,
    restart_count: AtomicU64,
    auto_restart: bool,
    /// Operator-provided initial settings from config; seeded into
    /// the store on first start, stored value wins afterwards.
    /// Interior-mutable so seeding can clear it once a stored
    /// value wins: retaining a (possibly over-cap) seed for
    /// the registration's lifetime after it can never apply
    /// again is pure retained weight.
    initial_settings: StdMutex<Option<Value>>,
}

/// RAII waiter count for one queued lock acquisition:
/// incremented before the lock future is first polled,
/// decremented when it acquires (or when the waiting
/// future is dropped / times out, so a cancelled waiter
/// never leaves the count raised).
#[cfg(test)]
struct WaiterGuard<'a>(&'a AtomicUsize);

#[cfg(test)]
impl<'a> WaiterGuard<'a> {
    fn new(counter: &'a AtomicUsize) -> Self {
        counter.fetch_add(1, Ordering::SeqCst);
        Self(counter)
    }
}

#[cfg(test)]
impl Drop for WaiterGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl PluginProcess {
    /// Acquire the lifecycle lock. In tests the attempt is
    /// counted in `lifecycle_waiters` while it queues, so a
    /// test holding the lock can wait until a spawned
    /// stop/restart/reload is provably queued behind it
    /// (queue order is then the spawn order) instead of
    /// sleeping and assuming. Production is the plain lock.
    async fn lock_lifecycle(&self) -> tokio::sync::MutexGuard<'_, ()> {
        #[cfg(test)]
        let _waiter = WaiterGuard::new(&self.lifecycle_waiters);
        self.lifecycle.lock().await
    }

    /// Acquire the stdin lock, counted in `stdin_waiters`
    /// while queued in tests (see `lock_lifecycle`). The
    /// `try_lock` shutdown paths stay uncounted: they never
    /// queue.
    async fn lock_stdin(
        &self,
    ) -> tokio::sync::MutexGuard<'_, Option<(u64, Option<u32>, ChildStdin)>> {
        #[cfg(test)]
        let _waiter = WaiterGuard::new(&self.stdin_waiters);
        self.stdin.lock().await
    }

    /// Acquire the inner lock, counted in `inner_waiters`
    /// while queued in tests (see `lock_lifecycle`). The
    /// `try_lock` / `blocking_lock` paths stay uncounted:
    /// they never queue on the async lock.
    async fn lock_inner(&self) -> tokio::sync::MutexGuard<'_, ProcessInner> {
        #[cfg(test)]
        let _waiter = WaiterGuard::new(&self.inner_waiters);
        self.inner.lock().await
    }

    /// Lock `pending`, recovering from poison instead of
    /// panicking: a panic while holding it must not turn every
    /// later guard drop / drain into a second panic.
    fn lock_pending(&self) -> std::sync::MutexGuard<'_, HashMap<u64, Pending>> {
        self.pending
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn remove_pending(&self, id: u64) {
        // Drop the entry after releasing the lock: dropping its
        // sender wakes the waiting request, which must not run
        // (or contend) under `pending`.
        let removed = self.lock_pending().remove(&id);
        drop(removed);
    }

    fn drain_pending(&self) -> Vec<Pending> {
        self.lock_pending().drain().map(|(_, p)| p).collect()
    }

    fn try_take_host_callback(&self) -> bool {
        self.host_callback_bucket
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .try_take(Instant::now())
    }

    fn log(&self, line: String) {
        // Single sink for every log source (stderr, plugin.log
        // params, malformed-line and start errors): redact
        // secrets before retention, so `plugin.logs` (a
        // daemon.read surface) never echoes a credential the
        // plugin printed. Redact before truncation so a secret
        // split by the cap cannot leak its prefix.
        let line = sanitize_log_line(&line);
        self.logs.lock().unwrap().push(line);
    }

    /// Log one plugin-originated line (stderr, blank or
    /// malformed stdout, `plugin.log`/`plugin.event`)
    /// through the shared host-callback bucket: every such
    /// line costs the same reader/drain work and log churn,
    /// so a flood on any of them is rate-limited like a
    /// callback flood instead of evicting the whole buffer
    /// (and re-redacting) per line. Refused lines are
    /// coalesced into a count the next admitted line
    /// carries. `line` is built only when admitted, so a
    /// refused flood pays no formatting either. Host
    /// lifecycle lines use [`Self::log`] directly and are
    /// never suppressed.
    fn log_bucketed(&self, line: impl FnOnce() -> String) {
        if self.try_take_host_callback() {
            let suppressed = self.suppressed_log_lines.swap(0, Ordering::SeqCst);
            if suppressed > 0 {
                self.log(format!(
                    "{} [+{suppressed} plugin output lines suppressed: rate limited]",
                    line()
                ));
            } else {
                self.log(line());
            }
        } else {
            self.suppressed_log_lines.fetch_add(1, Ordering::SeqCst);
        }
    }
    /// Record a start failure on the registration itself:
    /// status `Failed`, `last_error` for `plugin.list`, and a
    /// log line for `plugin.logs`. The entry stays registered
    /// so a failed plugin is visible instead of vanishing.
    async fn mark_failed(&self, error: &str) {
        {
            let mut inner = self.lock_inner().await;
            inner.status = PluginStatus::Failed;
            self.running_generation.store(0, Ordering::SeqCst);
            inner.last_error = Some(bounded_plugin_error(error));
        }
        self.log(format!("failed to start: {error}"));
    }
    /// Reap-check a running leader: a plugin whose leader
    /// exited while a grandchild holds stdout open never EOFs
    /// its reader, so status would otherwise stay `Running`
    /// and requests would write into a dead stdin.
    async fn refresh_status(&self) -> PluginStatus {
        let (status, crash_pid, pending) = {
            let mut inner = self.lock_inner().await;
            let mut crash_pid = None;
            let mut pending = Vec::new();
            if inner.status == PluginStatus::Running {
                if let Some(child) = inner.child.as_mut() {
                    if let Ok(Some(exit)) = child.try_wait() {
                        inner.status = PluginStatus::Crashed;
                        self.running_generation.store(0, Ordering::SeqCst);
                        inner.last_error = Some(format!("plugin exited with {exit}"));
                        // Same teardown as the reader-EOF crash
                        // path: the reader may never EOF while
                        // a grandchild holds stdout, so pending
                        // requests would otherwise hang until
                        // their timeout and the group would
                        // outlive its leader.
                        crash_pid = inner.pid.take();
                        pending = self.drain_pending();
                    }
                }
            }
            (inner.status, crash_pid, pending)
        };
        kill_process_group(crash_pid);
        for pending in pending {
            let _ = pending
                .tx
                .send(Err((-32000, "plugin process exited".to_string())));
        }
        status
    }

    async fn info(&self) -> PluginInfo {
        self.refresh_status().await;
        let inner = self.lock_inner().await;
        let mut granted: Vec<String> = self.granted.iter().cloned().collect();
        granted.sort();
        PluginInfo {
            id: self.id.clone(),
            name: self.manifest.as_ref().and_then(|m| m.name.clone()),
            description: self.manifest.as_ref().and_then(|m| m.description.clone()),
            directory: self.directory.display().to_string(),
            status: inner.status,
            granted_permissions: granted,
            tools: inner.declarations.tools.clone(),
            hooks: inner.declarations.hooks.clone(),
            usage_sources: inner.declarations.usage_sources.clone(),
            tunnel_providers: inner.declarations.tunnel_providers.clone(),
            worktree_manager: inner.declarations.worktree_manager.clone(),
            providers: inner.declarations.providers.clone(),
            restart_count: self.restart_count.load(Ordering::SeqCst),
            malformed_lines: inner.malformed_lines,
            last_error: inner.last_error.clone(),
        }
    }
}

/// Caller and plugin grant must both hold every required
/// permission (attenuation only). `subject` names the
/// contribution, e.g. `tool 'echo'`.
fn check_required_permissions(
    process: &Arc<PluginProcess>,
    required: &[String],
    caller_permissions: &HashSet<String>,
    subject: &str,
) -> Result<()> {
    for permission in required {
        if !caller_permissions.contains(permission) {
            return Err(PluginError::PermissionDenied {
                plugin: process.id.clone(),
                message: format!("caller lacks '{permission}' required by {subject}"),
            });
        }
        if !process.granted.contains(permission) {
            return Err(PluginError::PermissionDenied {
                plugin: process.id.clone(),
                message: format!("plugin was not granted '{permission}' required by {subject}"),
            });
        }
    }
    Ok(())
}

pub struct PluginManager {
    plugins: Arc<Mutex<BTreeMap<String, Arc<PluginProcess>>>>,
    /// Bounded hook worker queue, spawned lazily on first
    /// dispatch so constructing a manager needs no runtime.
    hook_tx: StdMutex<Option<mpsc::Sender<HookJob>>>,
    hook_worker: StdMutex<Option<tokio::task::JoinHandle<()>>>,
    /// Set by `shutdown_all` (under the `hook_tx` lock, so
    /// it cannot race a dispatch spawning the worker):
    /// dispatch refuses instead of respawning the worker
    /// past the shutdown. Cleared when a start/restart/
    /// reload next completes, so the reusable manager's
    /// hooks work again after a post-shutdown revival.
    hook_worker_closed: AtomicBool,
    /// Hook events dropped by `dispatch_hook` (queue full,
    /// retained-byte budget full, no runtime, worker closed,
    /// shutting down) or by the worker (stale epoch): the
    /// drop log is coalesced to the first and every 1000th,
    /// with the running total, instead of one stderr line
    /// per dropped event on the fan-out path. Shared with
    /// the worker so its stale-epoch drops coalesce into
    /// the same count.
    hook_dropped: Arc<AtomicU64>,
    /// Retained bytes currently charged to queued and
    /// in-flight hook jobs, against
    /// [`MAX_HOOK_QUEUE_RETAINED_BYTES`]. Reserved by
    /// `dispatch_hook`, released by the job's charge guard
    /// when the worker finishes or drops it (or when a
    /// refused dispatch drops it unsent).
    hook_queue_bytes: Arc<AtomicUsize>,
    /// Hook-delivery epoch: bumped whenever a plugin
    /// generation becomes `Running` (start, explicit
    /// restart, reload, auto-respawn) and when
    /// `shutdown_all` begins. `dispatch_hook` stamps each
    /// job with the current epoch and the worker drops a
    /// job whose stamp is stale, so an event queued before
    /// a restart is never delivered to the new generation
    /// (or to a plugin that started after the event). The
    /// epoch is manager-wide, not per plugin: a generation
    /// change anywhere drops still-queued events for every
    /// plugin — hooks are notifications, not a delivery
    /// guarantee, and the queue is short-lived.
    hook_epoch: Arc<AtomicU64>,
    host: Option<Arc<dyn PluginHost>>,
    core_home: Option<PathBuf>,
    settings: Option<PluginSettingsStore>,
    pub initialize_timeout: Duration,
    pub request_timeout: Duration,
    /// Answer deadline for long requests only: provider
    /// session runs and worktree-manager operations (see
    /// [`PLUGIN_LONG_REQUEST_TIMEOUT`]).
    pub long_request_timeout: Duration,
    /// Total deadline for one [`Self::list_usage_reports`]
    /// call (see [`PLUGIN_USAGE_LIST_TIMEOUT`]).
    pub usage_list_timeout: Duration,
    /// Deadline for writing one line to plugin stdin; a plugin
    /// that stops reading must not wedge every caller behind the
    /// stdin lock.
    pub write_timeout: Duration,
    pub auto_restart: bool,
    next_exposure: AtomicU64,
    /// Tunnel exposures by id, reserved and live. Close only
    /// ever targets a live exposure this manager opened for
    /// that plugin/provider; unknown ids refuse instead of
    /// forwarding a guess to the plugin. Entries are cleared
    /// when their plugin stops/restarts/is replaced, and all
    /// of them on `shutdown_all`: the generation that owned
    /// the exposure is gone, so the id must not stay closable
    /// (or keep consuming the cap) against a new generation.
    /// A std mutex (never held across an await) so the
    /// reservation guard can release a slot synchronously
    /// when an opening future is dropped.
    exposures: Arc<StdMutex<HashMap<String, TunnelExposure>>>,
    /// Bumped when `shutdown_all` begins; a start that entered
    /// before the bump aborts instead of registering a plugin
    /// the shutdown snapshot never saw. A start issued after
    /// the shutdown completed sees the new epoch and proceeds
    /// (the manager stays reusable).
    shutdown_epoch: AtomicU64,
    /// `shutdown_all` calls currently in progress. Lifecycle
    /// transitions that begin while one is active refuse, so
    /// nothing respawns into a draining manager.
    shutdown_active: AtomicUsize,
    /// Per-plugin reload gates: concurrent `replace_registration`
    /// calls for one id serialize instead of both shutting the
    /// old generation down, both inserting, and both spawning —
    /// which left the losing registration running as an orphan
    /// no registry entry (and no `shutdown_all`) could reach.
    /// Gates are pruned when the last holder/waiter releases.
    registration_gates: Mutex<HashMap<String, Arc<Mutex<()>>>>,
    /// Set by the owner (daemon start / local CLI) when
    /// `pluginsEnabled` is false: no plugin was started, so a
    /// named lookup answers [`PluginError::Disabled`] instead
    /// of `NotFound`. Cleared when a registration succeeds
    /// (reload after enabling) so unknown ids are not-found
    /// again.
    plugins_disabled: AtomicBool,
    auto_restart_budget: usize,
    auto_restart_window: Duration,
    restart_backoff_base: Duration,
    restart_backoff_cap: Duration,
}

impl PluginManager {
    pub fn new(host: Option<Arc<dyn PluginHost>>, core_home: Option<PathBuf>) -> Self {
        let settings = core_home.as_deref().map(PluginSettingsStore::new);
        PluginManager {
            plugins: Arc::new(Mutex::new(BTreeMap::new())),
            hook_tx: StdMutex::new(None),
            hook_worker: StdMutex::new(None),
            hook_worker_closed: AtomicBool::new(false),
            hook_dropped: Arc::new(AtomicU64::new(0)),
            hook_queue_bytes: Arc::new(AtomicUsize::new(0)),
            hook_epoch: Arc::new(AtomicU64::new(0)),
            host,
            core_home,
            settings,
            initialize_timeout: PLUGIN_INITIALIZE_TIMEOUT,
            request_timeout: PLUGIN_REQUEST_TIMEOUT,
            long_request_timeout: PLUGIN_LONG_REQUEST_TIMEOUT,
            usage_list_timeout: PLUGIN_USAGE_LIST_TIMEOUT,
            write_timeout: PLUGIN_WRITE_TIMEOUT,
            auto_restart: true,
            next_exposure: AtomicU64::new(1),
            exposures: Arc::new(StdMutex::new(HashMap::new())),
            shutdown_epoch: AtomicU64::new(0),
            shutdown_active: AtomicUsize::new(0),
            registration_gates: Mutex::new(HashMap::new()),
            plugins_disabled: AtomicBool::new(false),
            auto_restart_budget: DEFAULT_AUTO_RESTART_BUDGET,
            auto_restart_window: DEFAULT_AUTO_RESTART_WINDOW,
            restart_backoff_base: DEFAULT_RESTART_BACKOFF_BASE,
            restart_backoff_cap: DEFAULT_RESTART_BACKOFF_CAP,
        }
    }

    /// Record whether `pluginsEnabled` was false when this
    /// manager was populated (see the field docs).
    pub fn set_plugins_disabled(&self, disabled: bool) {
        self.plugins_disabled.store(disabled, Ordering::SeqCst);
    }

    fn lock_exposures(&self) -> std::sync::MutexGuard<'_, HashMap<String, TunnelExposure>> {
        self.exposures
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Load + start one plugin directory. `operator_grant` is the config
    /// entry's permission list; `None` grants all manifest requests.
    pub async fn start_plugin(
        &self,
        directory: &Path,
        operator_grant: Option<&[String]>,
    ) -> Result<PluginInfo> {
        self.start_plugin_with_settings(directory, operator_grant, None)
            .await
    }

    pub async fn start_plugin_with_settings(
        &self,
        directory: &Path,
        operator_grant: Option<&[String]>,
        initial_settings: Option<Value>,
    ) -> Result<PluginInfo> {
        self.start_plugin_expected(directory, None, operator_grant, initial_settings)
            .await
    }

    /// Like `start_plugin_with_settings`, but the manifest id must
    /// equal `expected_id` (the operator's config key). A mismatch
    /// would otherwise let one config entry run under another
    /// plugin's id, sharing its settings file and evading
    /// shutdown/restart bookkeeping.
    pub async fn start_plugin_expected(
        &self,
        directory: &Path,
        expected_id: Option<&str>,
        operator_grant: Option<&[String]>,
        initial_settings: Option<Value>,
    ) -> Result<PluginInfo> {
        let epoch_at_entry = self.shutdown_epoch.load(Ordering::SeqCst);
        let manifest_path = manifest_path(directory);
        let text =
            agents_core::read_to_string_capped(&manifest_path, agents_core::MAX_MANIFEST_BYTES)
                .map_err(|e| PluginError::Io {
                    plugin: directory.display().to_string(),
                    message: format!("read {}: {e}", manifest_path.display()),
                })?;
        let value: Value =
            serde_json::from_str(&text).map_err(|e| PluginError::Manifest(e.to_string()))?;
        let manifest = validate_plugin_manifest(&value).map_err(PluginError::Manifest)?;
        if let Some(expected) = expected_id {
            if manifest.id != expected {
                return Err(PluginError::Manifest(format!(
                    "plugin id mismatch: config entry '{expected}' points at manifest id '{}'",
                    manifest.id
                )));
            }
        }
        if self.plugins.lock().await.contains_key(&manifest.id) {
            return Err(PluginError::Manifest(format!(
                "plugin '{}' is already started; duplicate ids are refused",
                manifest.id
            )));
        }
        if manifest
            .command
            .as_ref()
            .map(|c| c.is_empty())
            .unwrap_or(true)
        {
            return Err(PluginError::Manifest(format!(
                "plugin '{}' has no 'command' argv; any-language plugins must declare one",
                manifest.id
            )));
        }
        let requested: HashSet<String> = manifest
            .permissions
            .clone()
            .unwrap_or_default()
            .into_iter()
            .collect();
        let granted: HashSet<String> = match operator_grant {
            Some(list) => requested
                .intersection(&list.iter().cloned().collect())
                .cloned()
                .collect(),
            None => requested,
        };
        let process = Arc::new(PluginProcess {
            id: manifest.id.clone(),
            directory: directory.to_path_buf(),
            manifest: Some(manifest),
            granted,
            inner: Mutex::new(ProcessInner {
                child: None,
                pid: None,
                next_id: 1,
                status: PluginStatus::Stopped,
                declarations: Arc::new(DeclaredSet::default()),
                last_known: None,
                auto_restarts: VecDeque::new(),
                last_error: None,
                malformed_lines: 0,
            }),
            stdin: Mutex::new(None),
            host_callback_slots: Arc::new(tokio::sync::Semaphore::new(MAX_HOST_CALLBACK_TASKS)),
            dropped_host_callbacks: AtomicU64::new(0),
            pending: StdMutex::new(HashMap::new()),
            lifecycle: Mutex::new(()),
            #[cfg(test)]
            lifecycle_waiters: AtomicUsize::new(0),
            #[cfg(test)]
            stdin_waiters: AtomicUsize::new(0),
            #[cfg(test)]
            inner_waiters: AtomicUsize::new(0),
            generation: AtomicU64::new(0),
            running_generation: AtomicU64::new(0),
            terminal: AtomicBool::new(false),
            write_poisoned_generation: AtomicU64::new(0),
            logs: StdMutex::new(LogBuffer::default()),
            suppressed_log_lines: AtomicU64::new(0),
            host_callback_bucket: StdMutex::new(TokenBucket::new()),
            restart_count: AtomicU64::new(0),
            auto_restart: self.auto_restart,
            initial_settings: StdMutex::new(initial_settings),
        });
        // Hold the lifecycle lock from before registration
        // through seeding and spawn (mirroring the reload
        // replacement): registering first and seeding before
        // taking it let a stop that landed during seeding
        // acquire the free lock, stop the still-unspawned
        // process terminally, and return — after which this
        // start spawned anyway, leaving the plugin terminal
        // yet `Running`. With the lock held here, that stop
        // queues and stops the spawned generation instead.
        let _lifecycle = process.lock_lifecycle().await;
        // Reserve the id atomically: the duplicate check above
        // is only error precedence, this insert-or-refuse under
        // one lock hold is what stops two concurrent starts of
        // the same id from both spawning. Registering before
        // spawning also means shutdown/hooks always see the
        // process. A failed start (settings seed, spawn, or
        // initialize) keeps the registration as a visible
        // `Failed` entry with `last_error` and logs; only a
        // shutdown race (below) or a duplicate id unregisters.
        {
            let mut plugins = self.plugins.lock().await;
            if plugins.contains_key(&process.id) {
                return Err(PluginError::Manifest(format!(
                    "plugin '{}' is already started; duplicate ids are refused",
                    process.id
                )));
            }
            plugins.insert(process.id.clone(), process.clone());
        }
        if let Err(e) = self.seed_initial_settings(&process).await {
            process.mark_failed(&e.to_string()).await;
            return Err(e);
        }
        if process.terminal.load(Ordering::SeqCst) {
            // Defence in depth at the spawn point: nothing
            // should be able to mark this incarnation terminal
            // while the lifecycle lock above is held (stop and
            // shutdown both queue on it), but if a terminal
            // stop ever lands during seeding again, refuse to
            // spawn rather than resurrect a stopped plugin
            // into terminal-yet-`Running`. The registration
            // stays, stopped, for list/logs/restart.
            return Err(PluginError::NotRunning {
                plugin: process.id.clone(),
                message: "plugin was stopped while starting".to_string(),
            });
        }
        if self.shutdown_active.load(Ordering::SeqCst) > 0
            || self.shutdown_epoch.load(Ordering::SeqCst) != epoch_at_entry
        {
            // A shutdown began while this start was in flight;
            // its snapshot may never have seen this process, so
            // spawning now would resurrect past it.
            self.unregister(&process).await;
            return Err(PluginError::NotRunning {
                plugin: process.id.clone(),
                message: "plugin manager is shutting down".to_string(),
            });
        }
        // Spawn/initialize failure: `spawn_and_initialize_locked`
        // already recorded `Failed` + `last_error` + log; keep
        // the registration so list/logs/restart can see it and
        // an explicit restart can respawn from the manifest.
        self.spawn_and_initialize_locked(&process).await?;
        if self.shutdown_epoch.load(Ordering::SeqCst) != epoch_at_entry {
            // Shutdown began during initialize and is queued on
            // this lifecycle lock; stop the new generation here
            // rather than reporting a start that is already
            // being torn down.
            shutdown_process_inner_locked(process.clone(), self.write_timeout, true).await;
            self.unregister(&process).await;
            return Err(PluginError::NotRunning {
                plugin: process.id.clone(),
                message: "plugin manager is shutting down".to_string(),
            });
        }
        self.reopen_hook_worker(epoch_at_entry);
        Ok(process.info().await)
    }

    /// Remove `process` from the registry only if it is still
    /// the registered incarnation of its id.
    async fn unregister(&self, process: &Arc<PluginProcess>) {
        let mut plugins = self.plugins.lock().await;
        if plugins
            .get(&process.id)
            .is_some_and(|registered| Arc::ptr_eq(registered, process))
        {
            plugins.remove(&process.id);
        }
    }

    /// Seed operator settings once; a stored object (written by
    /// the plugin or operator RPC) is never overwritten by config.
    async fn seed_initial_settings(&self, process: &Arc<PluginProcess>) -> Result<()> {
        let Some(store) = &self.settings else {
            return Ok(());
        };
        if store.exists(&process.id) {
            // Stored wins: the seed can never apply again,
            // so clear it instead of retaining it for the
            // registration's lifetime. It is neither cloned
            // nor validated on this path — an over-cap or
            // non-object config seed must not refuse a start
            // whose stored settings are already in place.
            *process
                .initial_settings
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
            return Ok(());
        }
        // Borrowed cap before the clone: an over-cap seed
        // refuses with the exact -32602 `set` reports,
        // without first copying the object it refuses.
        let seed = {
            let initial = process
                .initial_settings
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            match initial.as_ref() {
                None => return Ok(()),
                Some(seed) => {
                    validate_plugin_settings_borrowed(&process.id, seed)?;
                    seed.clone()
                }
            }
        };
        let _ = store.set_async(&process.id, seed).await?;
        Ok(())
    }

    /// Record a plugin that failed before a manifest could be
    /// loaded — source resolution (git clone, unknown source)
    /// or a manifest read/parse/validation error — as a visible
    /// `Failed` entry, so `plugin.list` shows it and
    /// `plugin.logs`/`plugin.restart` answer for it instead of
    /// `NotFound`. Callers that know the config id (daemon
    /// startup, CLI local manager) call this with the error
    /// they already logged.
    ///
    /// An id that is already registered is never downgraded:
    /// a spawn/initialize failure already kept its manifest
    /// entry (restart can respawn it), and a running plugin
    /// must not be replaced by a stale failure record. A
    /// manifest-less failed entry is updated in place.
    pub async fn record_failed(&self, id: &str, directory: &Path, error: &str) -> PluginInfo {
        let process = {
            let mut plugins = self.plugins.lock().await;
            match plugins.get(id) {
                Some(existing) => existing.clone(),
                None => {
                    let process = Arc::new(PluginProcess {
                        id: id.to_string(),
                        directory: directory.to_path_buf(),
                        manifest: None,
                        granted: HashSet::new(),
                        inner: Mutex::new(ProcessInner {
                            child: None,
                            pid: None,
                            next_id: 1,
                            status: PluginStatus::Failed,
                            declarations: Arc::new(DeclaredSet::default()),
                            last_known: None,
                            auto_restarts: VecDeque::new(),
                            last_error: Some(bounded_plugin_error(error)),
                            malformed_lines: 0,
                        }),
                        stdin: Mutex::new(None),
                        host_callback_slots: Arc::new(tokio::sync::Semaphore::new(
                            MAX_HOST_CALLBACK_TASKS,
                        )),
                        dropped_host_callbacks: AtomicU64::new(0),
                        pending: StdMutex::new(HashMap::new()),
                        lifecycle: Mutex::new(()),
                        #[cfg(test)]
                        lifecycle_waiters: AtomicUsize::new(0),
                        #[cfg(test)]
                        stdin_waiters: AtomicUsize::new(0),
                        #[cfg(test)]
                        inner_waiters: AtomicUsize::new(0),
                        generation: AtomicU64::new(0),
                        running_generation: AtomicU64::new(0),
                        terminal: AtomicBool::new(false),
                        write_poisoned_generation: AtomicU64::new(0),
                        logs: StdMutex::new(LogBuffer::default()),
                        suppressed_log_lines: AtomicU64::new(0),
                        host_callback_bucket: StdMutex::new(TokenBucket::new()),
                        restart_count: AtomicU64::new(0),
                        auto_restart: self.auto_restart,
                        initial_settings: StdMutex::new(None),
                    });
                    plugins.insert(id.to_string(), process.clone());
                    process
                }
            }
        };
        if process.manifest.is_none() {
            process.mark_failed(error).await;
        }
        process.info().await
    }

    /// Stored-error report for a manifest-less failed entry:
    /// restart/respawn cannot fix a source or manifest error,
    /// so name the original failure instead of `NotFound` or a
    /// generic not-running.
    async fn load_failure_error(process: &Arc<PluginProcess>) -> PluginError {
        let stored = process
            .lock_inner()
            .await
            .last_error
            .clone()
            .unwrap_or_else(|| "plugin failed to load".to_string());
        PluginError::NotRunning {
            plugin: process.id.clone(),
            message: format!(
                "plugin failed to load and cannot be restarted until its source/manifest is fixed and the daemon reloads it: {stored}"
            ),
        }
    }

    /// Spawn one generation and run `initialize`. The caller
    /// must hold `process.lifecycle`; that serialization is
    /// what makes the generation assignment, declaration swap,
    /// and failure cleanup atomic against respawn/restart/
    /// shutdown. On failure the generation is torn down and
    /// status is `Failed` (auto-restart may retry it later,
    /// subject to the restart budget).
    async fn spawn_and_initialize_locked(&self, process: &Arc<PluginProcess>) -> Result<()> {
        // A manifest-less failed entry has nothing to spawn;
        // report its stored source/manifest error clearly
        // instead of a generic not-running (or panicking on an
        // empty command argv).
        let Some(manifest) = &process.manifest else {
            return Err(Self::load_failure_error(process).await);
        };
        // Tear down any previous generation first: a crashed
        // leader may have left a grandchild in its process
        // group holding stdout open. The teardown bumps the
        // generation, so the old reader is stale from here on
        // even if that grandchild escaped the group kill.
        let has_previous = {
            let inner = process.lock_inner().await;
            inner.child.is_some() || inner.pid.is_some() || !process.lock_pending().is_empty()
        } || process.lock_stdin().await.is_some();
        if has_previous {
            shutdown_process_inner_locked(process.clone(), self.write_timeout, false).await;
        }
        {
            // No stale declarations while initialize runs, and
            // not `Running` until declarations are validated:
            // hooks and tool calls must not reach a plugin that
            // has not finished initializing.
            let mut inner = process.lock_inner().await;
            inner.declarations = Arc::new(DeclaredSet::default());
            inner.status = PluginStatus::Stopped;
            process.running_generation.store(0, Ordering::SeqCst);
        }
        // Resolve settings before spawning: a corrupt settings
        // file fails the start (visible `Failed` entry) instead of
        // initializing the plugin with a silent seed/`{}` fallback.
        let settings_value = match self.current_settings(process).await {
            Ok(value) => value,
            Err(e) => {
                process.mark_failed(&e.to_string()).await;
                return Err(e);
            }
        };
        let command = manifest.command.clone().unwrap_or_default();
        // A just-installed plugin executable can hit ETXTBSY; retry
        // briefly via the shared spawner (command rebuilt per attempt).
        let directory = process.directory.clone();
        let plugin_id = process.id.clone();
        let manifest_env = manifest.env.clone();
        let core_home = self.core_home.clone();
        // Fail closed on a bare program name no trusted PATH
        // entry provides: falling back to the bare name would
        // let the spawn search (child PATH / plugin cwd) pick
        // a shim the trusted resolution refused.
        let Some(program) = resolve_program(&directory, &command[0]) else {
            let error = PluginError::Io {
                plugin: process.id.clone(),
                message: format!("spawn '{}': program not found in trusted PATH", command[0]),
            };
            process.mark_failed(&error.to_string()).await;
            return Err(error);
        };
        let args: Vec<String> = command[1..].to_vec();
        let mut child = match agents_core::subprocess::spawn_retrying_etxtbsy(|| {
            let mut cmd = Command::new(&program);
            cmd.args(&args)
                .current_dir(&directory)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true)
                .env_clear();
            // Own process group: shutdown/oversize group-kill
            // reaches grandchildren the plugin spawned instead
            // of orphaning them in the workspace.
            #[cfg(unix)]
            cmd.process_group(0);
            agents_core::subprocess::die_with_parent(&mut cmd);
            for key in ["PATH", "HOME", "LANG", "LC_ALL", "TMPDIR", "USER"] {
                let value = if key == "PATH" {
                    Ok(agents_core::subprocess::sanitized_path())
                } else {
                    std::env::var(key)
                };
                if let Ok(v) = value {
                    if !agents_core::SECRET_ENV_KEYS.contains(&key) {
                        cmd.env(key, v);
                    }
                }
            }
            if let Some(env) = &manifest_env {
                for (k, v) in env {
                    cmd.env(k, v);
                }
            }
            cmd.env("AGENTS_PLUGIN_ID", &plugin_id);
            cmd.env("AGENTS_PLUGIN_DIRECTORY", &directory);
            if let Some(home) = &core_home {
                cmd.env("AGENTS_CORE_HOME", home);
            }
            cmd
        })
        .await
        {
            Ok(child) => child,
            Err(e) => {
                let error = PluginError::Io {
                    plugin: process.id.clone(),
                    message: format!("spawn '{}': {e}", command[0]),
                };
                process.mark_failed(&error.to_string()).await;
                return Err(error);
            }
        };
        let pid = child.id();
        // Armed until publish below: aborting across the
        // `inner`/`stdin` lock awaits must group-kill this
        // child (grandchildren included), not just drop the
        // leader handle into `kill_on_drop`.
        let mut spawn_guard = SpawnPublishGuard::new(pid);
        let stdin = child.stdin.take().expect("piped stdin");
        let stdout = child.stdout.take().expect("piped stdout");
        let stderr = child.stderr.take().expect("piped stderr");
        let (generation, cleared_pending) = {
            let mut inner = process.lock_inner().await;
            // Take the stdin lock before publishing this
            // generation or its pid anywhere: a wedged writer
            // from the previous generation may still hold the
            // lock, and until it times out (killing only the
            // pid captured with its own stream) the previous
            // generation must remain the published one, or
            // that writer's timeout would group-kill this
            // successor instead of its own process.
            let mut stdin_guard = process.lock_stdin().await;
            let generation = process.generation.fetch_add(1, Ordering::SeqCst) + 1;
            inner.child = Some(child);
            inner.pid = pid;
            *stdin_guard = Some((generation, pid, stdin));
            // Ownership published under both locks, no await
            // since they were taken: disarm here so an abort
            // from here on is the initialize guard's settle,
            // never a second group-kill of a live generation.
            spawn_guard.disarm();
            // No write-poison reset: it is generation-scoped,
            // so the previous generation's poison cannot refuse
            // writes to this one.
            let cleared_pending = process.drain_pending();
            inner.declarations = Arc::new(DeclaredSet::default());
            inner.status = PluginStatus::Stopped;
            process.running_generation.store(0, Ordering::SeqCst);
            inner.last_error = None;
            (generation, cleared_pending)
        };
        // Drop stale senders outside both locks (wakes waiters).
        drop(cleared_pending);
        // Armed from publish until `Running` is set below: the
        // generation is live but uninitialized across the
        // `initialize` await, and aborting the start/restart/
        // reload future there must not leave it running while
        // reported `Stopped` (teardown otherwise only runs in
        // the failure closure, which an abort never reaches).
        let mut initialize_guard = InitializeAbortGuard {
            process: process.clone(),
            generation,
            pid,
            armed: true,
        };
        // stderr drain: bounded log buffer, never blocks the child.
        // Lines from a stale generation are dropped, not logged
        // as the current plugin's output.
        let p = process.clone();
        tokio::spawn(async move {
            let mut reader = BufReader::new(stderr);
            loop {
                match agents_core::line_reader::read_line_bounded(
                    &mut reader,
                    agents_core::line_reader::MAX_LOG_LINE_BYTES,
                )
                .await
                {
                    Ok(agents_core::line_reader::BoundedLine::Line(line)) => {
                        if p.generation.load(Ordering::SeqCst) == generation {
                            p.log_bucketed(|| format!("stderr: {line}"));
                        }
                    }
                    Ok(agents_core::line_reader::BoundedLine::TooLong) => {
                        if p.generation.load(Ordering::SeqCst) == generation {
                            p.log_bucketed(|| {
                                "stderr: [line truncated: exceeds 64 KiB]".to_string()
                            });
                        }
                        if agents_core::line_reader::discard_until_newline(&mut reader)
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::InvalidData => {
                        // Invalid UTF-8 line consumed; keep
                        // draining or the stderr pipe fills and
                        // deadlocks the plugin.
                        if p.generation.load(Ordering::SeqCst) == generation {
                            p.log_bucketed(|| "stderr: [invalid utf-8 line]".to_string());
                        }
                    }
                    _ => break,
                }
            }
        });
        // stdout JSON-RPC reader, bound to this generation.
        let p = process.clone();
        let host = self.host.clone();
        let settings = self.settings.clone();
        let parse_budget = agents_core::parse_budget::shared_parse_budget();
        tokio::spawn(async move {
            let mut reader = BufReader::new(stdout);
            let mut kill_reason: Option<&str> = None;
            loop {
                match agents_core::line_reader::read_line_bounded(
                    &mut reader,
                    agents_core::line_reader::MAX_STDIO_LINE_BYTES,
                )
                .await
                {
                    Ok(agents_core::line_reader::BoundedLine::Line(line)) => {
                        if line.trim().is_empty() {
                            // A blank line is not a JSON-RPC
                            // frame: count it malformed and
                            // charge the shared bucket like any
                            // other plugin output, instead of
                            // letting a blank-line flood spin
                            // the reader unaccounted. A stale
                            // generation's blanks drop whole.
                            if p.generation.load(Ordering::SeqCst) == generation {
                                {
                                    let mut inner = p.lock_inner().await;
                                    if p.generation.load(Ordering::SeqCst) == generation {
                                        inner.malformed_lines += 1;
                                    }
                                }
                                p.log_bucketed(|| {
                                    "malformed stdout line ignored: blank line".to_string()
                                });
                            }
                            continue;
                        }
                        // Charge parse expansion before parsing;
                        // refusal kills the plugin like an
                        // oversize line (see
                        // `charge_plugin_line_parse`).
                        let Some(parse_guard) = charge_plugin_line_parse(&parse_budget, &line)
                        else {
                            kill_reason = Some(
                                "plugin stdout line parse expansion exceeded shared budget; killed",
                            );
                            break;
                        };
                        // Host callbacks run on their own task:
                        // a slow host handler (or a full stdin
                        // pipe on the response write) must not
                        // block tool responses queued behind it
                        // in stdout. Responses/notifications stay
                        // inline and ordered.
                        // Parse once: classification and the
                        // handler share the value.
                        let parsed = serde_json::from_str::<Value>(&line).ok();
                        let is_host_callback = parsed
                            .as_ref()
                            .map(|v| v.get("method").is_some() && v.get("id").is_some())
                            .unwrap_or(false);
                        if is_host_callback {
                            // Charge the token bucket in the
                            // reader, before spawning: the
                            // bucket limits host executions and
                            // the semaphore bounds in-flight
                            // tasks, so a flooding plugin can
                            // grow neither. Excess callbacks get
                            // an immediate rate_limited reply
                            // written inline with a short bound
                            // (dropped + counted if stdin is
                            // wedged, rather than stalling the
                            // reader behind it).
                            let admitted = p.try_take_host_callback()
                                && p.host_callback_slots.available_permits() > 0;
                            if admitted {
                                match p.host_callback_slots.clone().try_acquire_owned() {
                                    Ok(permit) => {
                                        let (p, host, settings, parse_budget) = (
                                            p.clone(),
                                            host.clone(),
                                            settings.clone(),
                                            parse_budget.clone(),
                                        );
                                        tokio::spawn(async move {
                                            let _permit = permit;
                                            // The spawned task retains
                                            // the line + parsed tree,
                                            // so it retains the parse
                                            // charge too.
                                            let _parse_guard = parse_guard;
                                            handle_plugin_line(
                                                &p,
                                                generation,
                                                host,
                                                settings,
                                                &parse_budget,
                                                &line,
                                                parsed,
                                            )
                                            .await;
                                        });
                                    }
                                    Err(_) => {
                                        // Lost the slot race; fall
                                        // through to the reply below
                                        // by requeueing as excess.
                                        let id = parsed
                                            .as_ref()
                                            .and_then(|v| v.get("id").cloned())
                                            .unwrap_or(Value::Null);
                                        let response = json!({"jsonrpc":"2.0","id":id,"error":{"code":-32000,"message":"rate_limited: host callback rate limit exceeded"}});
                                        if write_line(
                                            &p,
                                            &response.to_string(),
                                            Duration::from_millis(250),
                                            generation,
                                            None,
                                        )
                                        .await
                                        .is_err()
                                        {
                                            p.dropped_host_callbacks.fetch_add(1, Ordering::SeqCst);
                                        }
                                    }
                                }
                            } else {
                                let id = parsed
                                    .as_ref()
                                    .and_then(|v| v.get("id").cloned())
                                    .unwrap_or(Value::Null);
                                let response = json!({"jsonrpc":"2.0","id":id,"error":{"code":-32000,"message":"rate_limited: host callback rate limit exceeded"}});
                                if write_line(
                                    &p,
                                    &response.to_string(),
                                    Duration::from_millis(250),
                                    generation,
                                    None,
                                )
                                .await
                                .is_err()
                                {
                                    let dropped =
                                        p.dropped_host_callbacks.fetch_add(1, Ordering::SeqCst) + 1;
                                    if dropped == 1 || dropped.is_multiple_of(1000) {
                                        p.log(format!(
                                            "host callback reply dropped: {dropped} dropped (stdin wedged or generation gone)"
                                        ));
                                    }
                                }
                            }
                        } else {
                            handle_plugin_line(
                                &p,
                                generation,
                                host.clone(),
                                settings.clone(),
                                &parse_budget,
                                &line,
                                parsed,
                            )
                            .await;
                        }
                    }
                    Ok(agents_core::line_reader::BoundedLine::TooLong) => {
                        kill_reason = Some("plugin stdout line exceeded 100 MiB cap; killed");
                        break;
                    }
                    _ => break,
                }
            }
            reader_exited(&p, generation, kill_reason).await;
        });
        let mut granted: Vec<String> = process.granted.iter().cloned().collect();
        granted.sort();
        let result = request_process(
            process,
            "initialize",
            json!({
                "protocolVersion": PLUGIN_PROTOCOL_VERSION,
                "pluginId": process.id,
                "pluginDirectory": process.directory.display().to_string(),
                "capabilities": ["tools", "hooks", "usage", "tunnel", "worktree", "provider", "host.daemon.info", "host.agent.list", "host.notification.send", "host.settings.get", "host.settings.set"],
                "permissions": granted,
                "settings": settings_value,
            }),
            self.initialize_timeout,
            self.write_timeout,
            Some(generation),
            None,
        )
        .await;
        // Every failure path tears this generation down, then
        // records `Failed` (teardown itself reports `Stopped`).
        let fail = |error: PluginError| async move {
            shutdown_process_inner_locked(process.clone(), self.write_timeout, false).await;
            process.mark_failed(&error.to_string()).await;
            error
        };
        // Hold the response charge until declarations are
        // parsed and capped below; the retained declarations
        // are bounded by their own 1 MiB total.
        let (value, _result_guard) = match result {
            Ok(pair) => pair,
            Err(e) => return Err(fail(e).await),
        };
        if let Err(message) = validate_protocol_version(&process.id, &value) {
            return Err(fail(PluginError::Manifest(message)).await);
        }
        let requested: HashSet<String> = manifest
            .permissions
            .clone()
            .unwrap_or_default()
            .into_iter()
            .collect();
        let declarations = match parse_initialize_declarations(&process.id, &value, &requested) {
            Ok(declarations) => declarations,
            Err(e) => return Err(fail(e).await),
        };
        let InitializeDeclarations {
            tools,
            hooks,
            usage_sources,
            tunnel_providers,
            worktree_manager,
            providers,
        } = declarations;
        let declared = DeclaredSet {
            tools,
            hooks,
            usage_sources,
            tunnel_providers,
            worktree_manager,
            providers,
        };
        let mut inner = process.lock_inner().await;
        if process.generation.load(Ordering::SeqCst) != generation {
            // Superseded while initializing (defensive: the
            // lifecycle lock should prevent it). Never apply
            // one generation's declarations to another.
            return Err(PluginError::NotRunning {
                plugin: process.id.clone(),
                message: "plugin generation superseded during initialize".to_string(),
            });
        }
        let declared = Arc::new(declared);
        inner.last_known = Some(Arc::clone(&declared));
        inner.declarations = declared;
        // A new generation is about to become reachable:
        // advance the hook epoch under the same `inner`
        // hold that publishes `Running`, so hook jobs
        // stamped before this generation existed (queued
        // pre-restart, or during initialize) are dropped
        // by the worker instead of delivered to it.
        self.hook_epoch.fetch_add(1, Ordering::SeqCst);
        inner.status = PluginStatus::Running;
        process
            .running_generation
            .store(generation, Ordering::SeqCst);
        // Disarm under the same `inner` hold that publishes
        // `Running`, with no await in between: cancellation
        // cannot land between the status and the disarm.
        initialize_guard.armed = false;
        Ok(())
    }

    async fn request(
        &self,
        process: &Arc<PluginProcess>,
        method: &str,
        params: Value,
        timeout: Duration,
        authority: Option<&agents_core::AuthorityEpochSnapshot>,
    ) -> Result<ChargedPluginResult> {
        request_process(
            process,
            method,
            params,
            timeout,
            self.write_timeout,
            None,
            authority,
        )
        .await
    }

    async fn get(&self, id: &str) -> Result<Arc<PluginProcess>> {
        match self.plugins.lock().await.get(id).cloned() {
            Some(process) => Ok(process),
            None if self.plugins_disabled.load(Ordering::SeqCst) => {
                Err(PluginError::Disabled(id.to_string()))
            }
            None => Err(PluginError::NotFound(id.to_string())),
        }
    }

    /// Whether `process` is still the registered incarnation
    /// of its id. A lifecycle transition that queued on
    /// `process.lifecycle` must recheck this after acquiring
    /// the lock: a reload may have replaced the registration
    /// while it queued, and acting on the stale incarnation
    /// would stop/respawn an unregistered orphan while the
    /// current registration keeps running (and clear the
    /// current registration's exposures, which are keyed by
    /// id, not incarnation).
    async fn is_current_registration(&self, process: &Arc<PluginProcess>) -> bool {
        self.plugins
            .lock()
            .await
            .get(&process.id)
            .is_some_and(|registered| Arc::ptr_eq(registered, process))
    }

    fn registration_changed_error(id: &str, operation: &str) -> PluginError {
        PluginError::Manifest(format!(
            "plugin '{id}' registration changed repeatedly during {operation}; retry the {operation}"
        ))
    }

    /// Plugins in deterministic id order. The backing map's
    /// iteration order changes per process, which reshuffled
    /// `plugin.list` output between runs.
    pub async fn list(&self) -> Vec<PluginInfo> {
        let mut out = Vec::new();
        self.visit_infos(|info| {
            out.push(info);
            true
        })
        .await;
        out
    }

    /// Visit plugin infos in deterministic id order, one
    /// materialized at a time; stops as soon as `visit`
    /// returns false, so a bounded caller (daemon
    /// `plugin.list` through BoundedRows) never builds
    /// every declaration clone before refusing the frame.
    pub async fn visit_infos(&self, mut visit: impl FnMut(PluginInfo) -> bool) {
        let mut processes: Vec<_> = self.plugins.lock().await.values().cloned().collect();
        processes.sort_by(|a, b| a.id.cmp(&b.id));
        for p in processes {
            if !visit(p.info().await) {
                break;
            }
        }
    }

    /// Borrowed-view form of [`Self::visit_infos`]: the
    /// visitor measures/serializes each
    /// [`PluginInfoView`] in place (under the process's
    /// inner lock, so the declarations cannot change
    /// mid-measure) and stops by returning false. A
    /// bounded caller pre-checks the remaining budget on
    /// the view and only materializes a `Value` for rows
    /// that fit.
    pub async fn visit_info_views(&self, mut visit: impl FnMut(&PluginInfoView<'_>) -> bool) {
        let mut processes: Vec<_> = self.plugins.lock().await.values().cloned().collect();
        processes.sort_by(|a, b| a.id.cmp(&b.id));
        for process in processes {
            process.refresh_status().await;
            let inner = process.lock_inner().await;
            let mut granted: Vec<&str> = process.granted.iter().map(String::as_str).collect();
            granted.sort_unstable();
            let view = PluginInfoView {
                id: &process.id,
                name: process.manifest.as_ref().and_then(|m| m.name.as_deref()),
                description: process
                    .manifest
                    .as_ref()
                    .and_then(|m| m.description.as_deref()),
                directory: process.directory.display().to_string(),
                status: inner.status,
                granted_permissions: granted,
                tools: &inner.declarations.tools,
                hooks: &inner.declarations.hooks,
                usage_sources: &inner.declarations.usage_sources,
                tunnel_providers: &inner.declarations.tunnel_providers,
                worktree_manager: inner.declarations.worktree_manager.as_ref(),
                providers: &inner.declarations.providers,
                restart_count: process.restart_count.load(Ordering::SeqCst),
                malformed_lines: inner.malformed_lines,
                last_error: inner.last_error.as_deref(),
            };
            if !visit(&view) {
                break;
            }
        }
    }

    pub async fn logs(&self, id: &str) -> Result<Vec<String>> {
        let p = self.get(id).await?;
        let lines = p.logs.lock().unwrap().lines.iter().cloned().collect();
        Ok(lines)
    }

    /// Current settings for initialize / operator read. A stored
    /// file that is corrupt, non-object, or over the read cap is an
    /// error on every surface (initialize fails the start, the
    /// operator read fails, `host.settings.get` fails) — never a
    /// silent fallback to the seed or `{}`. An operator
    /// `settings.set` replace repairs the file without reading it.
    async fn current_settings(&self, process: &Arc<PluginProcess>) -> Result<Value> {
        if let Some(store) = &self.settings {
            let value = store.get_async(&process.id).await?;
            if value.as_object().is_some_and(|o| !o.is_empty()) || store.exists(&process.id) {
                return Ok(value);
            }
        }
        Ok(process
            .initial_settings
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
            .filter(|v| v.is_object())
            .unwrap_or_else(|| json!({})))
    }

    /// Operator view of a known plugin's settings (daemon RPC).
    pub async fn settings(&self, plugin_id: &str) -> Result<Value> {
        let process = self.get(plugin_id).await?;
        self.current_settings(&process).await
    }

    /// Operator replace of a known plugin's settings (daemon RPC).
    /// Takes effect on the plugin's next `host.settings.get` and
    /// next initialize; a running plugin is not force-restarted.
    pub async fn set_settings(&self, plugin_id: &str, settings: Value) -> Result<Value> {
        self.set_settings_gated(plugin_id, settings, None).await
    }

    /// [`Self::set_settings`] with the issuing session's
    /// authority epoch rechecked inside the blocking write
    /// closure, immediately before the settings file is
    /// replaced (via `PluginSettingsStore::set_async_if`):
    /// eviction/attenuation while the write sat in the
    /// blocking queue — abort cannot recall a started
    /// `spawn_blocking` closure — must not land the replace
    /// under revoked authority. Checking the epoch only
    /// before queueing would leave exactly that window.
    /// `None` is the unguarded local/CLI path.
    pub async fn set_settings_gated(
        &self,
        plugin_id: &str,
        settings: Value,
        epoch: Option<agents_core::AuthorityEpochSnapshot>,
    ) -> Result<Value> {
        let _process = self.get(plugin_id).await?;
        let store = self.settings.as_ref().ok_or_else(|| PluginError::Io {
            plugin: plugin_id.to_string(),
            message: "plugin settings storage unavailable (no core home)".to_string(),
        })?;
        let settings = match epoch {
            None => store.set_async(plugin_id, settings).await?,
            Some(epoch) => {
                // `set_async_if` reports a refused predicate
                // as NotRunning (its host-callback shape);
                // record the refusal so it surfaces as the
                // permission denial it is on this path.
                let refused = Arc::new(AtomicBool::new(false));
                let refused_in_closure = refused.clone();
                let result = store
                    .set_async_if(plugin_id, settings, move || {
                        let current = epoch.is_current();
                        refused_in_closure.store(!current, Ordering::SeqCst);
                        current
                    })
                    .await;
                if refused.load(Ordering::SeqCst) {
                    return Err(PluginError::PermissionDenied {
                        plugin: plugin_id.to_string(),
                        message: "session authority changed before the mutation committed"
                            .to_string(),
                    });
                }
                result?
            }
        };
        Ok(settings)
    }

    /// Declarations to authorize against before any respawn:
    /// the current set while running, otherwise the last
    /// successfully initialized set. `false` means nothing was
    /// ever initialized, so there is nothing to authorize
    /// against yet and the check must wait until after a
    /// respawn. Authorizing first means an unauthorized or
    /// unknown-target call cannot trigger a respawn of a
    /// crashed plugin; the post-respawn check against the new
    /// generation's declarations remains authoritative, so a
    /// plugin that changes its declarations on respawn is
    /// still gated by the new set.
    async fn declaration_snapshot(process: &Arc<PluginProcess>) -> (bool, Arc<DeclaredSet>) {
        let inner = process.lock_inner().await;
        if inner.status == PluginStatus::Running {
            (true, Arc::clone(&inner.declarations))
        } else if let Some(last_known) = &inner.last_known {
            (true, Arc::clone(last_known))
        } else {
            (false, Arc::clone(&inner.declarations))
        }
    }

    /// Current declarations, for the authoritative check after
    /// `ensure_running`.
    async fn current_declarations(process: &Arc<PluginProcess>) -> Arc<DeclaredSet> {
        Arc::clone(&process.lock_inner().await.declarations)
    }

    async fn ensure_running(&self, process: &Arc<PluginProcess>) -> Result<()> {
        if process.manifest.is_none() {
            return Err(Self::load_failure_error(process).await);
        }
        if process.refresh_status().await == PluginStatus::Running
            && !process.terminal.load(Ordering::SeqCst)
        {
            return Ok(());
        }
        // Serialize the respawn decision: concurrent callers
        // on a crashed plugin queue here, the first respawns,
        // the rest observe `Running` and share that generation
        // instead of each spawning their own.
        let _lifecycle = process.lock_lifecycle().await;
        if self.shutdown_active.load(Ordering::SeqCst) > 0 {
            return Err(PluginError::NotRunning {
                plugin: process.id.clone(),
                message: "plugin manager is shutting down".to_string(),
            });
        }
        if process.terminal.load(Ordering::SeqCst) {
            return Err(PluginError::NotRunning {
                plugin: process.id.clone(),
                message: "plugin was shut down".to_string(),
            });
        }
        let status = process.refresh_status().await;
        if status == PluginStatus::Running {
            return Ok(());
        }
        if !process.auto_restart {
            return Err(PluginError::NotRunning {
                plugin: process.id.clone(),
                message: format!("status {status:?}"),
            });
        }
        // Restart budget + backoff: a crash-looping plugin
        // fails fast instead of respawning on every call.
        {
            let mut inner = process.lock_inner().await;
            let now = Instant::now();
            while inner
                .auto_restarts
                .front()
                .is_some_and(|at| now.duration_since(*at) >= self.auto_restart_window)
            {
                inner.auto_restarts.pop_front();
            }
            if inner.auto_restarts.len() >= self.auto_restart_budget {
                return Err(PluginError::NotRunning {
                    plugin: process.id.clone(),
                    message: format!(
                        "auto-restart budget exhausted ({} restarts in {:?}); explicit restart resets it",
                        self.auto_restart_budget, self.auto_restart_window
                    ),
                });
            }
            if let Some(last) = inner.auto_restarts.back() {
                // First respawn in the window is immediate;
                // later ones wait base, 2*base, ... capped.
                let shift = (inner.auto_restarts.len() - 1).min(16) as u32;
                let backoff = self
                    .restart_backoff_base
                    .saturating_mul(1u32 << shift)
                    .min(self.restart_backoff_cap);
                let elapsed = now.duration_since(*last);
                if elapsed < backoff {
                    return Err(PluginError::NotRunning {
                        plugin: process.id.clone(),
                        message: format!(
                            "auto-restart backoff: retry in {}ms",
                            (backoff - elapsed).as_millis()
                        ),
                    });
                }
            }
            inner.auto_restarts.push_back(now);
        }
        process.restart_count.fetch_add(1, Ordering::SeqCst);
        self.spawn_and_initialize_locked(process).await
    }

    /// Call a plugin tool. The caller session must hold every permission
    /// the tool requires, and the plugin must have been granted them.
    pub async fn call_tool(
        &self,
        plugin_id: &str,
        tool: &str,
        arguments: Value,
        caller_permissions: &HashSet<String>,
    ) -> Result<Value> {
        self.call_tool_gated(plugin_id, tool, arguments, caller_permissions, None)
            .await
    }

    /// [`Self::call_tool`] behind the issuing session's
    /// authority epoch (see `check_authority`).
    pub async fn call_tool_gated(
        &self,
        plugin_id: &str,
        tool: &str,
        arguments: Value,
        caller_permissions: &HashSet<String>,
        authority: Option<agents_core::AuthorityEpochSnapshot>,
    ) -> Result<Value> {
        let authority = authority.as_ref();
        // Tool arguments are an object (docs/plugins.md);
        // reject before spawn/authorize so a non-object never
        // reaches the plugin as a generic -32000 failure.
        if !arguments.is_object() {
            return Err(PluginError::Rpc {
                plugin: plugin_id.to_string(),
                code: -32602,
                message: "tool arguments must be a JSON object".to_string(),
            });
        }
        check_serialized_cap(
            plugin_id,
            &arguments,
            MAX_PLUGIN_TOOL_ARGUMENTS_BYTES,
            -32602,
            "tool arguments must be an object of at most 256 KiB",
        )?;
        let process = self.get(plugin_id).await?;
        let authorize = |declared: &DeclaredSet| -> Result<()> {
            let definition = declared
                .tools
                .iter()
                .find(|t| t.name == tool)
                .ok_or_else(|| PluginError::Rpc {
                    plugin: plugin_id.to_string(),
                    code: -32601,
                    message: format!(
                        "plugin '{}' has no tool '{}'",
                        echo_capped(plugin_id),
                        echo_capped(tool)
                    ),
                })?;
            check_required_permissions(
                &process,
                &definition.required_permissions,
                caller_permissions,
                &format!("tool '{tool}'"),
            )?;
            // Schema check inside authorize: against the
            // last-known declarations it rejects bad arguments
            // before any respawn, and after `ensure_running`
            // the new generation's schema is authoritative.
            validate_tool_arguments(plugin_id, definition, &arguments)
        };
        let (authoritative, snapshot) = Self::declaration_snapshot(&process).await;
        if authoritative {
            authorize(&snapshot)?;
        }
        // No respawn on behalf of a session already gone.
        check_authority(plugin_id, authority)?;
        self.ensure_running(&process).await?;
        authorize(&*Self::current_declarations(&process).await)?;
        let (result, _result_guard) = self
            .request(
                &process,
                "plugin.tool.call",
                json!({ "name": tool, "arguments": arguments }),
                self.request_timeout,
                authority,
            )
            .await?;
        check_serialized_cap(
            plugin_id,
            &result,
            MAX_PLUGIN_TOOL_RESULT_BYTES,
            -32000,
            "tool result exceeds the 1 MiB serialized cap",
        )?;
        Ok(result)
    }

    /// Check one contributed usage source: the caller session and
    /// the plugin grant must both hold the source's required
    /// permissions (attenuation only, same rule as tools). The
    /// plugin returns one settled report object; the host stamps
    /// `pluginId` and `sourceId` so consumers can attribute it.
    pub async fn check_usage(
        &self,
        plugin_id: &str,
        source_id: &str,
        caller_permissions: &HashSet<String>,
    ) -> Result<Value> {
        self.check_usage_gated(plugin_id, source_id, caller_permissions, None)
            .await
    }

    /// [`Self::check_usage`] behind the issuing session's
    /// authority epoch (see `check_authority`).
    pub async fn check_usage_gated(
        &self,
        plugin_id: &str,
        source_id: &str,
        caller_permissions: &HashSet<String>,
        authority: Option<agents_core::AuthorityEpochSnapshot>,
    ) -> Result<Value> {
        let authority = authority.as_ref();
        let process = self.get(plugin_id).await?;
        let authorize = |declared: &DeclaredSet| -> Result<()> {
            let source = declared
                .usage_sources
                .iter()
                .find(|s| s.id == source_id)
                .ok_or_else(|| PluginError::Rpc {
                    plugin: plugin_id.to_string(),
                    code: -32601,
                    message: format!(
                        "plugin '{}' has no usage source '{}'",
                        echo_capped(plugin_id),
                        echo_capped(source_id)
                    ),
                })?;
            check_required_permissions(
                &process,
                &source.required_permissions,
                caller_permissions,
                &format!("usage source '{source_id}'"),
            )
        };
        let (authoritative, snapshot) = Self::declaration_snapshot(&process).await;
        if authoritative {
            authorize(&snapshot)?;
        }
        check_authority(plugin_id, authority)?;
        self.ensure_running(&process).await?;
        authorize(&*Self::current_declarations(&process).await)?;
        let (report, _result_guard) = self
            .request(
                &process,
                "plugin.usage.check",
                json!({ "sourceId": source_id }),
                self.request_timeout,
                authority,
            )
            .await?;
        let mut report = match report {
            Value::Object(map) => Value::Object(map),
            other => {
                return Err(PluginError::Rpc {
                    plugin: plugin_id.to_string(),
                    code: -32000,
                    message: format!(
                        "usage source '{source_id}' returned a non-object report ({} bytes)",
                        agents_core::serialized_len_capped(&other, 1024 * 1024)
                    ),
                })
            }
        };
        if let Some(obj) = report.as_object_mut() {
            obj.insert("pluginId".to_string(), json!(plugin_id));
            obj.insert("sourceId".to_string(), json!(source_id));
        }
        check_serialized_cap(
            plugin_id,
            &report,
            MAX_PLUGIN_CONTRIBUTION_RESULT_BYTES,
            -32000,
            "usage report exceeds the 1 MiB serialized cap",
        )?;
        Ok(report)
    }

    /// Check every contributed usage source across plugins. A
    /// crashed or failed plugin that once initialized is respawned
    /// for its last-known sources, exactly as a direct
    /// [`Self::check_usage`] would: authorization runs against the
    /// last-known declarations before any respawn, so an
    /// unauthorized caller gets an error entry and triggers no
    /// spawn. A stopped or terminal (stopped/shut down) plugin is
    /// skipped entirely — listing reports never resurrects one —
    /// as is a failed entry that never initialized (no last-known
    /// sources to authorize against). One source failing yields an
    /// error entry for that source and does not stop the others;
    /// an empty result is an empty list. Checks run with
    /// bounded concurrency under one total deadline
    /// ([`Self::usage_list_timeout`]): a source still
    /// unfinished at the deadline yields a deadline error
    /// entry in its ordered slot instead of extending the
    /// listing by another per-request timeout. Each report
    /// is capped at 1 MiB serialized
    /// ([`MAX_PLUGIN_CONTRIBUTION_RESULT_BYTES`]; an oversize
    /// source is an error entry, the others still report)
    /// and retained reports share one aggregate budget
    /// ([`MAX_PLUGIN_USAGE_LIST_RETAINED_BYTES`], charged in
    /// completion order as checks land): a report that no
    /// longer fits becomes an error entry in its slot
    /// instead of growing the listing past the budget.
    pub async fn list_usage_reports(&self, caller_permissions: &HashSet<String>) -> Vec<Value> {
        self.list_usage_reports_gated(caller_permissions, None)
            .await
    }

    /// [`Self::list_usage_reports`] behind the issuing
    /// session's authority epoch: every per-source check
    /// carries the snapshot, so a session evicted while the
    /// listing queues writes nothing further (unfinished
    /// sources report the refusal as their error entry).
    pub async fn list_usage_reports_gated(
        &self,
        caller_permissions: &HashSet<String>,
        authority: Option<agents_core::AuthorityEpochSnapshot>,
    ) -> Vec<Value> {
        // One total deadline for the whole listing: per-source
        // request timeouts alone let 32 slow sources per
        // plugin serialize into many minutes.
        let deadline = tokio::time::Instant::now() + self.usage_list_timeout;
        // Deterministic report order — plugin id, then source id
        // (below) — instead of HashMap iteration order, which
        // reshuffled reports (and check side effects) per process.
        let mut processes: Vec<_> = self.plugins.lock().await.values().cloned().collect();
        processes.sort_by(|a, b| a.id.cmp(&b.id));
        // Targets carry the process handle (plugin id
        // borrowed from it) plus the source id: cloning
        // every usage-source declaration just to read its
        // id, then cloning both ids per check and again
        // for the budget closure, was pure listing churn.
        let mut targets: Vec<(Arc<PluginProcess>, String)> = Vec::new();
        for process in processes {
            // Reap-check first: a leader that exited while a
            // grandchild holds stdout open still reads `Running`
            // until refreshed, and its current declarations are
            // then the last-known set the respawn authorizes
            // against.
            let status = process.refresh_status().await;
            if process.terminal.load(Ordering::SeqCst) {
                continue;
            }
            let mut source_ids: Vec<String> = {
                let inner = process.lock_inner().await;
                let sources = match status {
                    PluginStatus::Running => &inner.declarations.usage_sources,
                    PluginStatus::Crashed | PluginStatus::Failed => match &inner.last_known {
                        Some(last_known) => &last_known.usage_sources,
                        None => continue,
                    },
                    PluginStatus::Stopped => continue,
                };
                sources.iter().map(|source| source.id.clone()).collect()
            };
            source_ids.sort_unstable();
            for source_id in source_ids {
                targets.push((process.clone(), source_id));
            }
        }
        // Bounded concurrency, order preserved by slot. Each
        // future borrows its ids from `targets`; it is not
        // polled (so it cannot authorize, respawn, or
        // write) until a slot frees.
        // The bool marks a successful report (a report may
        // itself carry an `error` key): only reports are
        // charged against the aggregate retained budget.
        let checks: Vec<_> = targets
            .iter()
            .map(|(process, source_id)| {
                let plugin_id = process.id.as_str();
                let source_id = source_id.as_str();
                let authority = authority.clone();
                async move {
                    match self
                        .check_usage_gated(plugin_id, source_id, caller_permissions, authority)
                        .await
                    {
                        Ok(report) => (report, true),
                        Err(e) => (
                            json!({
                                "pluginId": plugin_id,
                                "sourceId": source_id,
                                "error": e.to_string(),
                            }),
                            false,
                        ),
                    }
                }
            })
            .collect();
        // Aggregate retained budget, charged in completion
        // order as each check lands (see
        // `MAX_PLUGIN_USAGE_LIST_RETAINED_BYTES`): an
        // over-budget report is replaced by its error entry
        // and dropped before a queued check starts, so
        // the listing accumulates at most the budget plus
        // the bounded in-flight reports — never one 1 MiB
        // report per source across every plugin.
        let mut retained_bytes = 0usize;
        let results = run_bounded_until(
            checks,
            MAX_CONCURRENT_USAGE_CHECKS,
            Some(deadline),
            |slot, (value, is_report)| {
                if !is_report {
                    return (value, false);
                }
                let remaining = MAX_PLUGIN_USAGE_LIST_RETAINED_BYTES - retained_bytes;
                let charged = agents_core::retained_len_capped(&value, remaining);
                if charged > remaining {
                    let (process, source_id) = &targets[slot];
                    let plugin_id = process.id.as_str();
                    return (
                        json!({
                            "pluginId": plugin_id,
                            "sourceId": source_id,
                            "error": format!(
                                "plugin '{plugin_id}' RPC error -32000: usage report \
                                 dropped: listing exceeds the 4 MiB aggregate \
                                 retained cap"
                            ),
                        }),
                        false,
                    );
                }
                retained_bytes += charged;
                (value, true)
            },
        )
        .await;
        targets
            .into_iter()
            .zip(results)
            .map(|((process, source_id), result)| {
                result.map(|(value, _is_report)| value).unwrap_or_else(|| {
                    json!({
                        "pluginId": process.id,
                        "sourceId": source_id,
                        "error": format!(
                            "usage check timed out: list deadline ({}ms) exceeded",
                            self.usage_list_timeout.as_millis()
                        ),
                    })
                })
            })
            .collect()
    }

    /// Drop every exposure (reserved or live) owned by one
    /// plugin: its generation is stopping, restarting, or
    /// being replaced, so none of its exposure ids may stay
    /// closable against whatever generation comes next.
    fn clear_exposures_for(&self, plugin_id: &str) {
        self.lock_exposures()
            .retain(|_, exposure| exposure.plugin_id != plugin_id);
    }

    /// Bound a caller-supplied plugin/provider/exposure id:
    /// these are echoed in results and errors, so an oversize
    /// or control-bearing id refuses before any lookup (the
    /// error itself carries no echoed value).
    fn validate_contribution_id(plugin_id: &str, field: &str, value: &str) -> Result<()> {
        if value.is_empty() || value.len() > 256 || value.chars().any(|c| c.is_control()) {
            return Err(PluginError::Rpc {
                plugin: plugin_id.chars().take(256).collect(),
                code: -32602,
                message: format!("'{field}' must be 1..=256 bytes without control characters"),
            });
        }
        Ok(())
    }

    /// Validate and sanitize one tunnel target. Only the
    /// documented fields (`id`, `host`, `port`, optional
    /// `label`/`slug`) may pass to the plugin: extra fields
    /// used to ride through uncapped, so a caller could hand
    /// the plugin an attachment-sized blob (or fields a
    /// provider keys behavior off that the host never
    /// vetted). Every string is length-capped and
    /// control-free; `host` is a hostname/IP literal, never a
    /// URL or authority with userinfo. Returns the sanitized
    /// target (allowlisted fields only) to forward.
    /// Validate/sanitize a tunnel target on the borrowed
    /// value: the daemon runs this before cloning the
    /// target out of the RPC body, so a huge extra field is
    /// refused with the same error without being copied.
    /// The sanitized result is small and bounded.
    pub fn validate_tunnel_target(plugin_id: &str, target: &Value) -> Result<Value> {
        let invalid = |message: &str| PluginError::Rpc {
            plugin: plugin_id.to_string(),
            code: -32602,
            message: message.to_string(),
        };
        let Some(obj) = target.as_object() else {
            return Err(invalid("tunnel target must be an object"));
        };
        if obj
            .keys()
            .any(|key| !matches!(key.as_str(), "id" | "host" | "port" | "label" | "slug"))
        {
            return Err(invalid(
                "tunnel target may only carry 'id', 'host', 'port', 'label' and 'slug'",
            ));
        }
        let bounded = |key: &str, max: usize| -> Option<&str> {
            obj.get(key).and_then(|v| v.as_str()).filter(|s| {
                !s.trim().is_empty() && s.len() <= max && !s.chars().any(|c| c.is_control())
            })
        };
        let Some(id) = bounded("id", 256) else {
            return Err(invalid(
                "tunnel target requires non-empty 'id' (1..=256 bytes, no control characters)",
            ));
        };
        let Some(host) = bounded("host", 253).filter(|host| {
            !host
                .chars()
                .any(|c| c.is_whitespace() || matches!(c, '/' | '@' | '?' | '#' | '\\'))
        }) else {
            return Err(invalid(
                "tunnel target requires non-empty 'host' (hostname/IP, 1..=253 bytes)",
            ));
        };
        let Some(port) = obj
            .get("port")
            .and_then(|v| v.as_u64())
            .filter(|p| (1..=65535).contains(p))
        else {
            return Err(invalid("tunnel target requires a 'port' in 1..=65535"));
        };
        // `label`/`slug` are optional pass-throughs, but when
        // present they must be bounded non-empty strings: a
        // plugin that keys exposures or hostnames off them
        // must never see a blank, non-string, or oversize
        // value the CLI would have refused.
        let mut sanitized = json!({ "id": id, "host": host, "port": port });
        for (key, max) in [("label", 256), ("slug", 128)] {
            if obj.contains_key(key) {
                let Some(value) = bounded(key, max).filter(|value| {
                    key != "slug"
                        || !value
                            .chars()
                            .any(|c| c.is_whitespace() || matches!(c, '/' | '\\'))
                }) else {
                    return Err(invalid(
                        "tunnel target 'label'/'slug' must be bounded non-empty strings when present",
                    ));
                };
                sanitized[key] = json!(value);
            }
        }
        Ok(sanitized)
    }

    async fn tunnel_provider(
        &self,
        plugin_id: &str,
        provider_id: &str,
        caller_permissions: &HashSet<String>,
        authority: Option<&agents_core::AuthorityEpochSnapshot>,
    ) -> Result<(Arc<PluginProcess>, PluginTunnelProvider)> {
        let process = self.get(plugin_id).await?;
        let authorize = |declared: &DeclaredSet| -> Result<PluginTunnelProvider> {
            let provider = declared
                .tunnel_providers
                .iter()
                .find(|p| p.id == provider_id)
                .cloned()
                .ok_or_else(|| PluginError::Rpc {
                    plugin: plugin_id.to_string(),
                    code: -32601,
                    message: format!(
                        "plugin '{}' has no tunnel provider '{}'",
                        echo_capped(plugin_id),
                        echo_capped(provider_id)
                    ),
                })?;
            check_required_permissions(
                &process,
                &provider.required_permissions,
                caller_permissions,
                &format!("tunnel provider '{provider_id}'"),
            )?;
            Ok(provider)
        };
        let (authoritative, snapshot) = Self::declaration_snapshot(&process).await;
        if authoritative {
            authorize(&snapshot)?;
        }
        check_authority(plugin_id, authority)?;
        self.ensure_running(&process).await?;
        let provider = authorize(&*Self::current_declarations(&process).await)?;
        Ok((process, provider))
    }

    fn stamp_tunnel_result(
        plugin_id: &str,
        provider_id: &str,
        exposure_id: Option<&str>,
        result: Value,
    ) -> Result<Value> {
        let mut result = match result {
            Value::Object(map) => Value::Object(map),
            other => {
                return Err(PluginError::Rpc {
                    plugin: plugin_id.to_string(),
                    code: -32000,
                    message: format!(
                        "tunnel provider '{provider_id}' returned a non-object result ({} bytes)",
                        agents_core::serialized_len_capped(&other, 1024 * 1024)
                    ),
                })
            }
        };
        if let Some(obj) = result.as_object_mut() {
            obj.insert("pluginId".to_string(), json!(plugin_id));
            obj.insert("providerId".to_string(), json!(provider_id));
            if let Some(exposure_id) = exposure_id {
                obj.insert("exposureId".to_string(), json!(exposure_id));
            }
        }
        // Status/open/close share this stamp, so the cap
        // covers all three: an oversize open fails here and
        // the reservation guard's detached close tears the
        // exposure down; an oversize close still settles
        // removal first (the plugin did close it).
        check_serialized_cap(
            plugin_id,
            &result,
            MAX_PLUGIN_CONTRIBUTION_RESULT_BYTES,
            -32000,
            "tunnel result exceeds the 1 MiB serialized cap",
        )?;
        Ok(result)
    }

    /// Status of one contributed tunnel provider. Caller and plugin
    /// grants must both hold the provider's required permissions.
    pub async fn tunnel_status(
        &self,
        plugin_id: &str,
        provider_id: &str,
        caller_permissions: &HashSet<String>,
    ) -> Result<Value> {
        self.tunnel_status_gated(plugin_id, provider_id, caller_permissions, None)
            .await
    }

    /// [`Self::tunnel_status`] behind the issuing session's
    /// authority epoch (see `check_authority`).
    pub async fn tunnel_status_gated(
        &self,
        plugin_id: &str,
        provider_id: &str,
        caller_permissions: &HashSet<String>,
        authority: Option<agents_core::AuthorityEpochSnapshot>,
    ) -> Result<Value> {
        let authority = authority.as_ref();
        Self::validate_contribution_id(plugin_id, "pluginId", plugin_id)?;
        Self::validate_contribution_id(plugin_id, "providerId", provider_id)?;
        let (process, _provider) = self
            .tunnel_provider(plugin_id, provider_id, caller_permissions, authority)
            .await?;
        let (result, _result_guard) = self
            .request(
                &process,
                "plugin.tunnel.status",
                json!({ "providerId": provider_id }),
                self.request_timeout,
                authority,
            )
            .await?;
        Self::stamp_tunnel_result(plugin_id, provider_id, None, result)
    }

    /// Open one tunnel exposure for a validated target. The host
    /// mints the exposure id; the plugin returns a settled object
    /// (for example `{status: "ready", url: "https://…"}`).
    pub async fn tunnel_open(
        &self,
        plugin_id: &str,
        provider_id: &str,
        target: Value,
        caller_permissions: &HashSet<String>,
    ) -> Result<Value> {
        self.tunnel_open_gated(plugin_id, provider_id, target, caller_permissions, None)
            .await
    }

    /// [`Self::tunnel_open`] behind the issuing session's
    /// authority epoch (see `check_authority`): an epoch
    /// refusal before the write means the open frame never
    /// reached the plugin, so the reservation releases
    /// without the detached close an abort needs. The epoch
    /// is rechecked again after the plugin answers, before
    /// the reservation is promoted to live: authority that
    /// ended while the open was in flight must not hand out
    /// a live exposure, and that refusal leaves the
    /// reservation armed so the guard's detached close tears
    /// down the exposure the plugin did open.
    pub async fn tunnel_open_gated(
        &self,
        plugin_id: &str,
        provider_id: &str,
        target: Value,
        caller_permissions: &HashSet<String>,
        authority: Option<agents_core::AuthorityEpochSnapshot>,
    ) -> Result<Value> {
        let authority = authority.as_ref();
        Self::validate_contribution_id(plugin_id, "pluginId", plugin_id)?;
        Self::validate_contribution_id(plugin_id, "providerId", provider_id)?;
        // Only the sanitized, allowlisted target is forwarded.
        let target = Self::validate_tunnel_target(plugin_id, &target)?;
        let cap_error = || PluginError::Rpc {
            plugin: plugin_id.to_string(),
            code: -32000,
            message: format!("too many open tunnel exposures ({MAX_TUNNEL_EXPOSURES})"),
        };
        // Fast fail before authorizing (which may respawn a
        // crashed plugin); the reservation below re-checks
        // atomically and is the authoritative cap gate.
        if self.lock_exposures().len() >= MAX_TUNNEL_EXPOSURES {
            return Err(cap_error());
        }
        let (process, _provider) = self
            .tunnel_provider(plugin_id, provider_id, caller_permissions, authority)
            .await?;
        let exposure_id = format!("exp-{}", self.next_exposure.fetch_add(1, Ordering::SeqCst));
        // Reserve the slot atomically with the cap check,
        // before the request: checking the length, awaiting
        // the plugin, and only then inserting let every
        // concurrent open pass the check and insert past the
        // cap. The guard releases the reservation on every
        // exit below — request error, stamp-validation
        // failure, and this future being dropped/aborted
        // while the request is in flight — and sends a
        // detached close by exposure id, so a failed or
        // cancelled open leaks neither cap nor a plugin-side
        // exposure nothing tracks. It is disarmed only once
        // the reservation is promoted to live.
        let mut reservation = {
            let mut exposures = self.lock_exposures();
            if exposures.len() >= MAX_TUNNEL_EXPOSURES {
                return Err(cap_error());
            }
            exposures.insert(
                exposure_id.clone(),
                TunnelExposure {
                    plugin_id: plugin_id.to_string(),
                    provider_id: provider_id.to_string(),
                    live: false,
                    closing: None,
                },
            );
            TunnelReservationGuard {
                exposures: self.exposures.clone(),
                exposure_id: exposure_id.clone(),
                process: process.clone(),
                provider_id: provider_id.to_string(),
                request_timeout: self.request_timeout,
                write_timeout: self.write_timeout,
                handle: tokio::runtime::Handle::try_current().ok(),
                armed: true,
            }
        };
        let (result, _result_guard) = match self
            .request(
                &process,
                "plugin.tunnel.open",
                json!({
                    "providerId": provider_id,
                    "exposureId": exposure_id,
                    "target": target,
                }),
                self.request_timeout,
                authority,
            )
            .await
        {
            Ok(pair) => pair,
            Err(error) => {
                // An epoch refusal is the one error that
                // proves the open frame was never written:
                // release the slot without the detached
                // close (nothing plugin-side to close).
                if matches!(error, PluginError::PermissionDenied { .. }) {
                    reservation.release_without_close();
                }
                return Err(error);
            }
        };
        let stamped =
            Self::stamp_tunnel_result(plugin_id, provider_id, Some(&exposure_id), result)?;
        // Recheck the issuing authority before promotion:
        // the plugin has opened the exposure, but a session
        // evicted/attenuated while the request was in flight
        // must not receive it live. On refusal the
        // reservation stays armed — returning here drops the
        // guard, which releases the slot and sends the
        // detached close for the plugin-side exposure.
        // Deliberately not `release_without_close`: that is
        // only for the pre-write refusal above, where the
        // frame provably never reached the plugin.
        check_authority(plugin_id, authority)?;
        // Promote the reservation to live. If it is gone, a
        // stop/restart/replace/shutdown cleared it while the
        // request was in flight: the owning generation is
        // gone, so report the failure instead of handing out
        // an exposure id nothing tracks any more. No await
        // separates promotion from disarming the guard, so a
        // cancellation cannot land between them.
        {
            let mut exposures = self.lock_exposures();
            match exposures.get_mut(&exposure_id) {
                Some(exposure) => exposure.live = true,
                None => {
                    return Err(PluginError::NotRunning {
                        plugin: plugin_id.to_string(),
                        message: "plugin stopped while the tunnel exposure was opening".to_string(),
                    });
                }
            }
        }
        reservation.disarm();
        Ok(stamped)
    }

    /// Close one tunnel exposure previously opened through
    /// [`Self::tunnel_open`].
    pub async fn tunnel_close(
        &self,
        plugin_id: &str,
        provider_id: &str,
        exposure_id: &str,
        caller_permissions: &HashSet<String>,
    ) -> Result<Value> {
        self.tunnel_close_gated(
            plugin_id,
            provider_id,
            exposure_id,
            caller_permissions,
            None,
        )
        .await
    }

    /// [`Self::tunnel_close`] behind the issuing session's
    /// authority epoch (see `check_authority`): an epoch
    /// refusal writes nothing and the claim guard restores
    /// the exposure to plain live for a later close.
    pub async fn tunnel_close_gated(
        &self,
        plugin_id: &str,
        provider_id: &str,
        exposure_id: &str,
        caller_permissions: &HashSet<String>,
        authority: Option<agents_core::AuthorityEpochSnapshot>,
    ) -> Result<Value> {
        let authority = authority.as_ref();
        Self::validate_contribution_id(plugin_id, "pluginId", plugin_id)?;
        Self::validate_contribution_id(plugin_id, "providerId", provider_id)?;
        Self::validate_contribution_id(plugin_id, "exposureId", exposure_id)?;
        // Claim the entry before any await (see
        // `TunnelCloseGuard`): removing it only after the
        // plugin answered left a live entry behind when this
        // future was aborted after the plugin had already
        // closed the exposure. The claim keeps it tracked
        // and cap-counted, refuses a concurrent second close,
        // and restores to plain live on abort/error — a
        // retry then either closes it or learns from the
        // plugin that it is unknown, which settles removal.
        let mut claim = {
            let mut exposures = self.lock_exposures();
            match exposures.get_mut(exposure_id) {
                Some(exposure)
                    if exposure.live
                        && exposure.closing.is_none()
                        && exposure.plugin_id == plugin_id
                        && exposure.provider_id == provider_id =>
                {
                    let token = self.next_exposure.fetch_add(1, Ordering::SeqCst);
                    exposure.closing = Some(token);
                    TunnelCloseGuard {
                        exposures: self.exposures.clone(),
                        exposure_id: exposure_id.to_string(),
                        token,
                        armed: true,
                    }
                }
                _ => {
                    return Err(PluginError::Rpc {
                        plugin: plugin_id.to_string(),
                        code: -32602,
                        message: format!(
                            "unknown tunnel exposure '{exposure_id}' for this plugin/provider"
                        ),
                    });
                }
            }
        };
        let (process, _provider) = match self
            .tunnel_provider(plugin_id, provider_id, caller_permissions, authority)
            .await
        {
            Ok(pair) => pair,
            Err(error) => {
                // The generation is gone: its exposures died
                // with it, so the entry settles instead of
                // restoring against a successor. Any other
                // refusal (permissions, unknown provider)
                // restores via the guard drop for a retry.
                if matches!(error, PluginError::NotRunning { .. }) {
                    claim.settle_remove();
                }
                return Err(error);
            }
        };
        let result = self
            .request(
                &process,
                "plugin.tunnel.close",
                json!({ "providerId": provider_id, "exposureId": exposure_id }),
                self.request_timeout,
                authority,
            )
            .await;
        match result {
            Ok((result, _result_guard)) => {
                // Closed plugin-side even if stamping the
                // result then fails: remove before stamping.
                // The charge holds through the stamp's cap
                // check, then releases with this arm.
                claim.settle_remove();
                Self::stamp_tunnel_result(plugin_id, provider_id, Some(exposure_id), result)
            }
            Err(error) => {
                // Plugin-unknown (an earlier aborted close
                // already landed, or a respawned generation
                // never owned it) and generation-gone both
                // mean the exposure is closed: settle removal
                // instead of restoring a live entry nothing
                // can ever close. The error still surfaces.
                if matches!(error, PluginError::NotRunning { .. })
                    || Self::tunnel_close_unknown(&error, exposure_id)
                {
                    claim.settle_remove();
                }
                Err(error)
            }
        }
    }

    /// Whether a close error says the plugin does not know
    /// this exposure: the invalid-params code this manager
    /// itself uses for unknown exposures, or an
    /// unknown-exposure message naming the id. Either way
    /// the exposure is not open plugin-side.
    fn tunnel_close_unknown(error: &PluginError, exposure_id: &str) -> bool {
        match error {
            PluginError::Rpc { code, message, .. } => {
                let message = message.to_ascii_lowercase();
                *code == -32602
                    || (message.contains("unknown")
                        && (message.contains(&exposure_id.to_ascii_lowercase())
                            || message.contains("exposure")))
            }
            _ => false,
        }
    }

    async fn provider_contribution(
        &self,
        plugin_id: &str,
        provider_id: &str,
        method: &str,
        caller_permissions: &HashSet<String>,
        authority: Option<&agents_core::AuthorityEpochSnapshot>,
    ) -> Result<(Arc<PluginProcess>, PluginProviderContribution)> {
        let process = self.get(plugin_id).await?;
        let authorize = |declared: &DeclaredSet| -> Result<PluginProviderContribution> {
            let provider = declared
                .providers
                .iter()
                .find(|p| p.id == provider_id)
                .cloned()
                .ok_or_else(|| PluginError::Rpc {
                    plugin: plugin_id.to_string(),
                    code: -32601,
                    message: format!(
                        "plugin '{}' has no provider '{}'",
                        echo_capped(plugin_id),
                        echo_capped(provider_id)
                    ),
                })?;
            check_required_permissions(
                &process,
                &provider.required_permissions,
                caller_permissions,
                &format!("provider '{provider_id}'"),
            )?;
            let capability = match method {
                "plugin.provider.status" => provider.has_status,
                "plugin.provider.catalog" => provider.has_catalog,
                "plugin.provider.session.run" => provider.has_session,
                _ => false,
            };
            if !capability {
                return Err(PluginError::Rpc {
                    plugin: plugin_id.to_string(),
                    code: -32601,
                    message: format!(
                        "plugin '{plugin_id}' provider '{provider_id}' does not support {method}"
                    ),
                });
            }
            Ok(provider)
        };
        let (authoritative, snapshot) = Self::declaration_snapshot(&process).await;
        if authoritative {
            authorize(&snapshot)?;
        }
        check_authority(plugin_id, authority)?;
        self.ensure_running(&process).await?;
        let provider = authorize(&*Self::current_declarations(&process).await)?;
        Ok((process, provider))
    }

    async fn provider_call(
        &self,
        plugin_id: &str,
        provider_id: &str,
        method: &str,
        params: Value,
        caller_permissions: &HashSet<String>,
        authority: Option<&agents_core::AuthorityEpochSnapshot>,
    ) -> Result<Value> {
        let (process, _provider) = self
            .provider_contribution(
                plugin_id,
                provider_id,
                method,
                caller_permissions,
                authority,
            )
            .await?;
        // A session run settles when the turn does, so it gets
        // the long deadline; status/catalog are prompt reads
        // and keep the short one.
        let timeout = if method == "plugin.provider.session.run" {
            self.long_request_timeout
        } else {
            self.request_timeout
        };
        let (result, _result_guard) = self
            .request(&process, method, params, timeout, authority)
            .await?;
        let mut result = match result {
            Value::Object(map) => Value::Object(map),
            other => {
                return Err(PluginError::Rpc {
                    plugin: plugin_id.to_string(),
                    code: -32000,
                    message: format!(
                        "provider '{provider_id}' returned a non-object result ({} bytes)",
                        agents_core::serialized_len_capped(&other, 1024 * 1024)
                    ),
                })
            }
        };
        if let Some(obj) = result.as_object_mut() {
            obj.insert("pluginId".to_string(), json!(plugin_id));
            obj.insert("providerId".to_string(), json!(provider_id));
        }
        // Status, catalog, and session share this call, so
        // the cap covers all three (the session caller
        // re-checks after stamping `sessionId`).
        check_serialized_cap(
            plugin_id,
            &result,
            MAX_PLUGIN_CONTRIBUTION_RESULT_BYTES,
            -32000,
            match method {
                "plugin.provider.status" => {
                    "provider status result exceeds the 1 MiB serialized cap"
                }
                "plugin.provider.catalog" => {
                    "provider catalog result exceeds the 1 MiB serialized cap"
                }
                _ => "provider session result exceeds the 1 MiB serialized cap",
            },
        )?;
        if method == "plugin.provider.session.run" {
            for key in ["status", "text"] {
                if let Some(value) = result.get(key) {
                    if !value.is_string() {
                        return Err(PluginError::Rpc {
                            plugin: plugin_id.to_string(),
                            code: -32000,
                            message: format!(
                                "provider '{provider_id}' session '{key}' must be a string"
                            ),
                        });
                    }
                }
            }
        }
        if method == "plugin.provider.catalog" {
            for key in ["models", "modes"] {
                if let Some(value) = result.get(key) {
                    if !value.is_array() {
                        return Err(PluginError::Rpc {
                            plugin: plugin_id.to_string(),
                            code: -32000,
                            message: format!(
                                "provider '{provider_id}' catalog '{key}' must be an array"
                            ),
                        });
                    }
                }
            }
        }
        Ok(result)
    }

    /// Settled status of one contributed agent provider. Caller
    /// and plugin grants must both hold its required permissions;
    /// only when `hasStatus` was advertised.
    pub async fn provider_status(
        &self,
        plugin_id: &str,
        provider_id: &str,
        caller_permissions: &HashSet<String>,
    ) -> Result<Value> {
        self.provider_status_gated(plugin_id, provider_id, caller_permissions, None)
            .await
    }

    /// [`Self::provider_status`] behind the issuing session's
    /// authority epoch (see `check_authority`).
    pub async fn provider_status_gated(
        &self,
        plugin_id: &str,
        provider_id: &str,
        caller_permissions: &HashSet<String>,
        authority: Option<agents_core::AuthorityEpochSnapshot>,
    ) -> Result<Value> {
        self.provider_call(
            plugin_id,
            provider_id,
            "plugin.provider.status",
            json!({ "providerId": provider_id }),
            caller_permissions,
            authority.as_ref(),
        )
        .await
    }

    /// Settled model/mode catalog of one contributed agent
    /// provider; only when `hasCatalog` was advertised. Model
    /// and mode ids are provider-owned strings, passed through.
    pub async fn provider_catalog(
        &self,
        plugin_id: &str,
        provider_id: &str,
        caller_permissions: &HashSet<String>,
    ) -> Result<Value> {
        self.provider_catalog_gated(plugin_id, provider_id, caller_permissions, None)
            .await
    }

    /// [`Self::provider_catalog`] behind the issuing session's
    /// authority epoch (see `check_authority`).
    pub async fn provider_catalog_gated(
        &self,
        plugin_id: &str,
        provider_id: &str,
        caller_permissions: &HashSet<String>,
        authority: Option<agents_core::AuthorityEpochSnapshot>,
    ) -> Result<Value> {
        self.provider_call(
            plugin_id,
            provider_id,
            "plugin.provider.catalog",
            json!({ "providerId": provider_id }),
            caller_permissions,
            authority.as_ref(),
        )
        .await
    }

    /// Run one settled session through a contributed provider;
    /// only when `hasSession` was advertised. The host mints the
    /// session id and validates the request shape (`prompt`
    /// required; `cwd`/`model`/`mode` optional non-empty strings)
    /// before calling. This does not create an agent record or
    /// join the built-in provider registry.
    pub async fn provider_session_run(
        &self,
        plugin_id: &str,
        provider_id: &str,
        request: Value,
        caller_permissions: &HashSet<String>,
    ) -> Result<Value> {
        self.provider_session_run_gated(plugin_id, provider_id, request, caller_permissions, None)
            .await
    }

    /// [`Self::provider_session_run`] behind the issuing
    /// session's authority epoch (see `check_authority`).
    /// Validate a provider session request on the borrowed
    /// value (shape, then serialized cap): the daemon runs
    /// this before cloning the request out of the RPC body,
    /// so an oversize request is refused with the same
    /// error without being copied.
    pub fn validate_provider_session_request(plugin_id: &str, request: &Value) -> Result<()> {
        let obj = request.as_object().ok_or_else(|| PluginError::Rpc {
            plugin: plugin_id.to_string(),
            code: -32602,
            message: "provider session request must be an object".to_string(),
        })?;
        let prompt_ok = obj
            .get("prompt")
            .and_then(|v| v.as_str())
            .is_some_and(|v| !v.trim().is_empty());
        if !prompt_ok {
            return Err(PluginError::Rpc {
                plugin: plugin_id.to_string(),
                code: -32602,
                message: "provider session request requires a non-empty 'prompt'".to_string(),
            });
        }
        for key in ["cwd", "model", "mode"] {
            if let Some(value) = obj.get(key) {
                if !value.as_str().is_some_and(|v| !v.trim().is_empty()) {
                    return Err(PluginError::Rpc {
                        plugin: plugin_id.to_string(),
                        code: -32602,
                        message: format!("provider session '{key}' must be a non-empty string"),
                    });
                }
            }
        }
        check_serialized_cap(
            plugin_id,
            request,
            MAX_PLUGIN_PROVIDER_SESSION_REQUEST_BYTES,
            -32602,
            "provider session request must be an object of at most 256 KiB",
        )
    }

    pub async fn provider_session_run_gated(
        &self,
        plugin_id: &str,
        provider_id: &str,
        request: Value,
        caller_permissions: &HashSet<String>,
        authority: Option<agents_core::AuthorityEpochSnapshot>,
    ) -> Result<Value> {
        Self::validate_provider_session_request(plugin_id, &request)?;
        static SESSION_COUNTER: AtomicU64 = AtomicU64::new(1);
        let session_id = format!(
            "plugin-session-{}-{}",
            std::process::id(),
            SESSION_COUNTER.fetch_add(1, Ordering::Relaxed)
        );
        let mut result = self
            .provider_call(
                plugin_id,
                provider_id,
                "plugin.provider.session.run",
                json!({
                    "providerId": provider_id,
                    "sessionId": session_id,
                    "request": request,
                }),
                caller_permissions,
                authority.as_ref(),
            )
            .await?;
        if let Some(obj) = result.as_object_mut() {
            obj.insert("sessionId".to_string(), json!(session_id));
        }
        // Final object as handed to the caller, `sessionId`
        // stamp included (`provider_call` checked before it).
        check_serialized_cap(
            plugin_id,
            &result,
            MAX_PLUGIN_PROVIDER_SESSION_RESULT_BYTES,
            -32000,
            "provider session result exceeds the 1 MiB serialized cap",
        )?;
        Ok(result)
    }

    async fn worktree_manager(
        &self,
        plugin_id: &str,
        method: &str,
        caller_permissions: &HashSet<String>,
        authority: Option<&agents_core::AuthorityEpochSnapshot>,
    ) -> Result<(Arc<PluginProcess>, PluginWorktreeManager)> {
        let process = self.get(plugin_id).await?;
        let authorize = |declared: &DeclaredSet| -> Result<PluginWorktreeManager> {
            let manager = declared
                .worktree_manager
                .clone()
                .ok_or_else(|| PluginError::Rpc {
                    plugin: plugin_id.to_string(),
                    code: -32601,
                    message: format!("plugin '{plugin_id}' has no worktree manager"),
                })?;
            check_required_permissions(
                &process,
                &manager.required_permissions,
                caller_permissions,
                "worktree manager",
            )?;
            let capability = match method {
                "plugin.worktree.create" => true,
                "plugin.worktree.remove" => manager.has_remove,
                "plugin.worktree.restore" => manager.has_restore,
                _ => false,
            };
            if !capability {
                return Err(PluginError::Rpc {
                    plugin: plugin_id.to_string(),
                    code: -32601,
                    message: format!(
                        "plugin '{plugin_id}' worktree manager does not support {method}"
                    ),
                });
            }
            Ok(manager)
        };
        let (authoritative, snapshot) = Self::declaration_snapshot(&process).await;
        if authoritative {
            authorize(&snapshot)?;
        }
        check_authority(plugin_id, authority)?;
        self.ensure_running(&process).await?;
        // `validate_worktree_create` ends here (no plugin
        // write follows), so the post-respawn recheck is
        // its point of no return.
        check_authority(plugin_id, authority)?;
        let manager = authorize(&*Self::current_declarations(&process).await)?;
        Ok((process, manager))
    }

    async fn worktree_call(
        &self,
        plugin_id: &str,
        method: &str,
        request: Value,
        caller_permissions: &HashSet<String>,
        authority: Option<&agents_core::AuthorityEpochSnapshot>,
    ) -> Result<Value> {
        // Request shape/size first, before authorizing may
        // respawn the plugin: a malformed or attachment-sized
        // request must not start a process or ride through to
        // it uncapped. Known string fields are bounded;
        // plugin-defined extras ride within the total cap.
        Self::validate_contribution_id(plugin_id, "pluginId", plugin_id)?;
        let invalid = |message: &str| PluginError::Rpc {
            plugin: plugin_id.to_string(),
            code: -32602,
            message: message.to_string(),
        };
        if !request.is_object()
            || agents_core::serialized_len_capped(&request, MAX_PLUGIN_WORKTREE_REQUEST_BYTES)
                > MAX_PLUGIN_WORKTREE_REQUEST_BYTES
        {
            return Err(invalid(
                "worktree request must be an object of at most 64 KiB",
            ));
        }
        for (key, max) in [
            ("cwd", 4096),
            ("worktreeRoot", 4096),
            ("action", 128),
            ("worktreeSlug", 256),
            ("refName", 1024),
        ] {
            if let Some(value) = request.get(key) {
                if !value.as_str().is_some_and(|s| {
                    !s.trim().is_empty() && s.len() <= max && !s.chars().any(|c| c.is_control())
                }) {
                    return Err(invalid(
                        "worktree request fields 'cwd'/'worktreeRoot'/'action'/\
                         'worktreeSlug'/'refName' must be bounded non-empty strings",
                    ));
                }
            }
        }
        let has_path = ["cwd", "worktreeRoot"].iter().any(|key| {
            request
                .get(key)
                .and_then(|v| v.as_str())
                .is_some_and(|s| !s.trim().is_empty())
        });
        if !has_path {
            return Err(invalid(
                "worktree request requires an object with non-empty 'cwd' or 'worktreeRoot'",
            ));
        }
        let (process, _manager) = self
            .worktree_manager(plugin_id, method, caller_permissions, authority)
            .await?;
        // Worktree create/remove/restore does filesystem/git
        // work that routinely outlives the prompt deadline;
        // the CLI already allows these calls 600s routed.
        let (result, _result_guard) = self
            .request(
                &process,
                method,
                json!({ "request": request }),
                self.long_request_timeout,
                authority,
            )
            .await?;
        let mut result = match result {
            Value::Object(map) => Value::Object(map),
            other => {
                return Err(PluginError::Rpc {
                    plugin: plugin_id.to_string(),
                    code: -32000,
                    message: format!(
                        "worktree manager returned a non-object result ({} bytes)",
                        agents_core::serialized_len_capped(&other, 1024 * 1024)
                    ),
                })
            }
        };
        if let Some(obj) = result.as_object_mut() {
            obj.insert("pluginId".to_string(), json!(plugin_id));
        }
        // Create/remove/restore share this call, so the cap
        // covers all three, before any path is trusted: an
        // oversize result never reaches the caller (or the
        // daemon's workspace-record creation).
        check_serialized_cap(
            plugin_id,
            &result,
            MAX_PLUGIN_CONTRIBUTION_RESULT_BYTES,
            -32000,
            "worktree result exceeds the 1 MiB serialized cap",
        )?;
        // Result path validation: create/restore must settle on
        // an absolute existing directory (the daemon creates a
        // workspace record at it); a relative or missing path
        // would bind the workspace to wherever the daemon cwd
        // happens to be.
        if method != "plugin.worktree.remove" {
            let path = ["worktreeRoot", "cwd", "path"]
                .iter()
                .find_map(|key| result.get(key).and_then(|v| v.as_str()))
                .filter(|v| !v.trim().is_empty());
            match path {
                Some(path)
                    if std::path::Path::new(path).is_absolute()
                        && std::path::Path::new(path).is_dir() => {}
                _ => {
                    return Err(PluginError::Rpc {
                        plugin: plugin_id.to_string(),
                        code: -32000,
                        message:
                            "worktree manager result must carry an absolute existing                              worktreeRoot/cwd/path directory"
                                .to_string(),
                    });
                }
            }
        }
        Ok(result)
    }

    /// Create a worktree through a plugin-contributed manager.
    /// The request follows the kernel create-input shape
    /// (`{cwd, action, worktreeSlug?, refName?}`).
    pub async fn worktree_create(
        &self,
        plugin_id: &str,
        request: Value,
        caller_permissions: &HashSet<String>,
    ) -> Result<Value> {
        self.worktree_create_gated(plugin_id, request, caller_permissions, None)
            .await
    }

    /// [`Self::worktree_create`] behind the issuing session's
    /// authority epoch (see `check_authority`).
    pub async fn worktree_create_gated(
        &self,
        plugin_id: &str,
        request: Value,
        caller_permissions: &HashSet<String>,
        authority: Option<agents_core::AuthorityEpochSnapshot>,
    ) -> Result<Value> {
        self.worktree_call(
            plugin_id,
            "plugin.worktree.create",
            request,
            caller_permissions,
            authority.as_ref(),
        )
        .await
    }

    /// Validate that `plugin_id` exists, declares a worktree
    /// manager, and that caller+plugin grants satisfy it —
    /// without asking it to create anything. Workspace
    /// creation runs this before find-or-creating a project
    /// so an unknown/unauthorized manager leaves no orphan
    /// project behind. (May respawn a crashed plugin to read
    /// authoritative declarations, as `worktree_create`
    /// itself would; no worktree is cut.)
    pub async fn validate_worktree_create(
        &self,
        plugin_id: &str,
        caller_permissions: &HashSet<String>,
    ) -> Result<()> {
        self.validate_worktree_create_gated(plugin_id, caller_permissions, None)
            .await
    }

    /// [`Self::validate_worktree_create`] behind the
    /// issuing session's authority epoch: no respawn on
    /// behalf of a session already gone.
    pub async fn validate_worktree_create_gated(
        &self,
        plugin_id: &str,
        caller_permissions: &HashSet<String>,
        authority: Option<agents_core::AuthorityEpochSnapshot>,
    ) -> Result<()> {
        Self::validate_contribution_id(plugin_id, "pluginId", plugin_id)?;
        self.worktree_manager(
            plugin_id,
            "plugin.worktree.create",
            caller_permissions,
            authority.as_ref(),
        )
        .await?;
        Ok(())
    }

    /// Remove a worktree; only when the manager advertised
    /// `hasRemove`.
    pub async fn worktree_remove(
        &self,
        plugin_id: &str,
        request: Value,
        caller_permissions: &HashSet<String>,
    ) -> Result<Value> {
        self.worktree_remove_gated(plugin_id, request, caller_permissions, None)
            .await
    }

    /// [`Self::worktree_remove`] behind the issuing session's
    /// authority epoch (see `check_authority`).
    pub async fn worktree_remove_gated(
        &self,
        plugin_id: &str,
        request: Value,
        caller_permissions: &HashSet<String>,
        authority: Option<agents_core::AuthorityEpochSnapshot>,
    ) -> Result<Value> {
        self.worktree_call(
            plugin_id,
            "plugin.worktree.remove",
            request,
            caller_permissions,
            authority.as_ref(),
        )
        .await
    }

    /// Restore a worktree; only when the manager advertised
    /// `hasRestore`.
    pub async fn worktree_restore(
        &self,
        plugin_id: &str,
        request: Value,
        caller_permissions: &HashSet<String>,
    ) -> Result<Value> {
        self.worktree_restore_gated(plugin_id, request, caller_permissions, None)
            .await
    }

    /// [`Self::worktree_restore`] behind the issuing session's
    /// authority epoch (see `check_authority`).
    pub async fn worktree_restore_gated(
        &self,
        plugin_id: &str,
        request: Value,
        caller_permissions: &HashSet<String>,
        authority: Option<agents_core::AuthorityEpochSnapshot>,
    ) -> Result<Value> {
        self.worktree_call(
            plugin_id,
            "plugin.worktree.restore",
            request,
            caller_permissions,
            authority.as_ref(),
        )
        .await
    }

    /// Invoke a lifecycle hook on every running plugin that
    /// declared it and holds the `workspace.read` grant,
    /// with bounded concurrency (8 at a time, the rest
    /// queued). Returns per-plugin results sorted by
    /// plugin id; one plugin failing does not stop the
    /// others. Each result is capped at 1 MiB serialized
    /// and retained results share one aggregate budget
    /// ([`MAX_PLUGIN_HOOK_LIST_RETAINED_BYTES`], charged in
    /// completion order as invocations land): a result that
    /// no longer fits becomes an error entry in its slot
    /// instead of growing the dispatch past the budget.
    /// Callers on an event fan-out path must use
    /// [`Self::dispatch_hook`] instead of awaiting this.
    pub async fn emit_hook(&self, hook: &str, payload: Value) -> Vec<(String, Result<Value>)> {
        emit_hook_to_plugins(
            &self.plugins,
            hook,
            payload,
            self.request_timeout,
            self.write_timeout,
            true,
            None,
        )
        .await
    }

    /// Whether any currently-running plugin would receive
    /// `hook` (declared it and holds the `workspace.read`
    /// grant) and the manager would accept the dispatch.
    /// Fan-out callers use this to skip building an enriched
    /// hook payload (an agent snapshot) when no plugin can
    /// receive it; the check is a point-in-time snapshot, so
    /// a plugin starting a moment later may still get the
    /// hook with a minimal payload — hooks are notifications,
    /// not a delivery guarantee.
    pub async fn has_hook_recipient(&self, hook: &str) -> bool {
        if self.shutdown_active.load(Ordering::SeqCst) > 0
            || self.hook_worker_closed.load(Ordering::SeqCst)
        {
            return false;
        }
        let processes: Vec<_> = self.plugins.lock().await.values().cloned().collect();
        for process in processes {
            if !process.granted.contains(HOOK_REQUIRED_PERMISSION) {
                continue;
            }
            let inner = process.lock_inner().await;
            if inner.status == PluginStatus::Running
                && inner.declarations.hooks.iter().any(|h| h == hook)
            {
                return true;
            }
        }
        false
    }

    /// Log one dropped hook event, coalesced (see the
    /// free `note_hook_drop`).
    fn log_hook_drop(&self, hook: &str, reason: &str) {
        log_hook_drop(&self.hook_dropped, hook, reason);
    }

    /// Queue a lifecycle hook on the bounded worker without
    /// awaiting any plugin: event fan-out to clients is never
    /// delayed by a slow hook. Returns `true` when queued.
    /// The queue is bounded by job count
    /// ([`HOOK_QUEUE_CAPACITY`]) and by retained bytes
    /// ([`MAX_HOOK_QUEUE_RETAINED_BYTES`], charged on the
    /// payload's retained-size estimate). When either bound
    /// is full, no runtime is running, or the manager is
    /// shutting down / shut down (until a plugin runs
    /// again) the event is dropped and the drop logged
    /// coalesced (first and every 1000th, with the total) —
    /// hooks are notifications, not a delivery guarantee,
    /// and dispatch never respawns the worker past a
    /// shutdown. Each job is stamped with the current hook
    /// epoch; the worker drops it if a plugin generation
    /// has started (or a shutdown has begun) since, so a
    /// queued event is never delivered to a generation
    /// that did not exist when it was dispatched.
    pub fn dispatch_hook(&self, hook: &str, payload: Value) -> bool {
        let tx = {
            let mut slot = self.hook_tx.lock().unwrap();
            // Refuse while a shutdown is draining and after
            // one completed (until a plugin runs again):
            // respawning the worker here would resurrect
            // hook delivery past `shutdown_all`, against
            // stopping or stopped plugins. The check runs
            // under the `hook_tx` lock `shutdown_all` takes
            // to close the worker, so spawn-vs-close cannot
            // interleave.
            if self.shutdown_active.load(Ordering::SeqCst) > 0
                || self.hook_worker_closed.load(Ordering::SeqCst)
            {
                drop(slot);
                self.log_hook_drop(hook, "plugin manager is shutting down");
                return false;
            }
            if slot.is_none() {
                if tokio::runtime::Handle::try_current().is_err() {
                    drop(slot);
                    self.log_hook_drop(hook, "no async runtime");
                    return false;
                }
                let (tx, rx) = mpsc::channel(HOOK_QUEUE_CAPACITY);
                let worker = tokio::spawn(hook_worker(
                    self.plugins.clone(),
                    rx,
                    self.hook_epoch.clone(),
                    self.hook_dropped.clone(),
                ));
                *self.hook_worker.lock().unwrap() = Some(worker);
                *slot = Some(tx);
            }
            slot.as_ref().expect("hook sender").clone()
        };
        // Charge the retained-byte budget before queueing:
        // the count cap alone let 64 large payloads pin
        // unbounded memory behind a slow hook. Pricing is
        // capped at the budget, so an over-budget payload
        // costs a bounded prefix walk, and a payload that
        // does not fit the remaining budget drops here
        // with the coalesced log instead of queueing.
        let charge_bytes = HOOK_JOB_OVERHEAD_BYTES
            .saturating_add(hook.len())
            .saturating_add(agents_core::retained_len_capped(
                &payload,
                MAX_HOOK_QUEUE_RETAINED_BYTES,
            ));
        let Some(charge) = HookQueueCharge::try_reserve(&self.hook_queue_bytes, charge_bytes)
        else {
            self.log_hook_drop(
                hook,
                &format!("queue retained-byte budget full ({MAX_HOOK_QUEUE_RETAINED_BYTES} bytes)"),
            );
            return false;
        };
        let job = HookJob {
            name: hook.to_string(),
            payload,
            epoch: self.hook_epoch.load(Ordering::SeqCst),
            request_timeout: self.request_timeout,
            write_timeout: self.write_timeout,
            _charge: charge,
        };
        match tx.try_send(job) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(job)) => {
                self.log_hook_drop(&job.name, &format!("queue full ({HOOK_QUEUE_CAPACITY})"));
                false
            }
            Err(mpsc::error::TrySendError::Closed(job)) => {
                self.log_hook_drop(&job.name, "worker closed");
                // Clear only the sender that closed: a late
                // handler must not clear a successor worker
                // another dispatch already respawned.
                let mut slot = self.hook_tx.lock().unwrap();
                if slot
                    .as_ref()
                    .is_some_and(|current| current.same_channel(&tx))
                {
                    *slot = None;
                }
                false
            }
        }
    }

    /// Explicit restart: stop the current generation and spawn
    /// a fresh one, serialized against respawn and shutdown.
    /// Resets the auto-restart budget. A restart issued after
    /// `shutdown_all` completed revives the plugin; one that
    /// races an in-progress shutdown loses to it instead of
    /// resurrecting the plugin past the shutdown.
    pub async fn restart(&self, id: &str) -> Result<PluginInfo> {
        self.restart_gated(id, None).await
    }

    /// [`Self::restart`] behind a commit guard (the daemon
    /// `plugin.restart` path): the guard is claimed after
    /// queueing on the lifecycle lock, before the old
    /// generation is stopped, again before seeding settings
    /// and before the fresh generation spawns, and again
    /// after `initialize` — so
    /// a session evicted/attenuated (epoch moved) or a
    /// handler aborted before the first claim (gate
    /// cancelled) while the restart queued, stopped the old
    /// generation, or initialized never leaves a fresh
    /// generation running under revoked authority. A refusal
    /// before the old generation stops leaves it untouched;
    /// a later refusal stops the plugin terminally (no
    /// auto-respawn under the revoked authority) and reports
    /// `permission_denied`, mirroring the reload path.
    pub async fn restart_gated(
        &self,
        id: &str,
        commit_guard: Option<agents_core::CommitGuard>,
    ) -> Result<PluginInfo> {
        let epoch_at_entry = self.shutdown_epoch.load(Ordering::SeqCst);
        // Re-resolve the id if a reload replaces the
        // registration while this restart queues on the old
        // incarnation's lifecycle lock: respawning the stale
        // incarnation would run an unregistered orphan in
        // parallel with the current registration. The commit
        // guard is claimed only on the attempt that passes
        // the recheck, after its queue.
        for _attempt in 0..MAX_LIFECYCLE_REGISTRATION_ATTEMPTS {
            let process = self.get(id).await?;
            // Failed entry with a manifest: fall through and
            // respawn it. Source/manifest-failed entry: nothing to
            // spawn — return the stored error, keep `Failed`.
            if process.manifest.is_none() {
                return Err(Self::load_failure_error(&process).await);
            }
            let terminal_at_entry = process.terminal.load(Ordering::SeqCst);
            if self.shutdown_active.load(Ordering::SeqCst) > 0 {
                return Err(PluginError::NotRunning {
                    plugin: process.id.clone(),
                    message: "plugin manager is shutting down".to_string(),
                });
            }
            let _lifecycle = process.lock_lifecycle().await;
            if !self.is_current_registration(&process).await {
                drop(_lifecycle);
                continue;
            }
            if self.shutdown_active.load(Ordering::SeqCst) > 0
                || (process.terminal.load(Ordering::SeqCst) && !terminal_at_entry)
            {
                return Err(PluginError::NotRunning {
                    plugin: process.id.clone(),
                    message: "plugin manager is shutting down".to_string(),
                });
            }
            // First commit point: stopping the old generation.
            // Nothing above touched it (terminal flag, restart
            // budget, exposures all still the old generation's),
            // so a refusal here — authority ended while queued
            // on the lifecycle lock — leaves it running as-is.
            Self::claim_commit_guard(&process.id, commit_guard.as_ref(), "restart")?;
            process.terminal.store(false, Ordering::SeqCst);
            process.lock_inner().await.auto_restarts.clear();
            // The old generation's exposures die with it; clear
            // before teardown so an in-flight open cannot promote
            // its reservation into the new generation.
            self.clear_exposures_for(&process.id);
            shutdown_process_inner_locked(process.clone(), self.write_timeout, false).await;
            // Epoch recheck before seeding settings (stopping
            // the old generation awaited since the first claim):
            // authority that ended during the stop must not seed
            // or spawn; the plugin stays stopped terminally.
            if let Err(e) = Self::claim_commit_guard(&process.id, commit_guard.as_ref(), "restart")
            {
                shutdown_process_inner_locked(process.clone(), self.write_timeout, true).await;
                return Err(e);
            }
            // A settings-seed failure is retryable here too.
            if let Err(e) = self.seed_initial_settings(&process).await {
                process.mark_failed(&e.to_string()).await;
                return Err(e);
            }
            // Epoch recheck at the spawn point (stopping the old
            // generation and seeding settings awaited since the
            // first claim): a refusal leaves the plugin stopped
            // terminally, so auto-respawn cannot revive it under
            // the revoked authority.
            if let Err(e) = Self::claim_commit_guard(&process.id, commit_guard.as_ref(), "restart")
            {
                shutdown_process_inner_locked(process.clone(), self.write_timeout, true).await;
                return Err(e);
            }
            process.restart_count.fetch_add(1, Ordering::SeqCst);
            self.spawn_and_initialize_locked(&process).await?;
            // Authority ended during initialize: stop the fresh
            // generation instead of reporting a restart the
            // session no longer had authority to commit.
            if let Err(e) = Self::claim_commit_guard(&process.id, commit_guard.as_ref(), "restart")
            {
                shutdown_process_inner_locked(process.clone(), self.write_timeout, true).await;
                return Err(e);
            }
            self.reopen_hook_worker(epoch_at_entry);
            return Ok(process.info().await);
        }
        Err(Self::registration_changed_error(id, "restart"))
    }

    /// Reload one plugin from a freshly resolved directory:
    /// re-read the manifest, recompute the grant from the
    /// (re-read) operator config, replace the registration,
    /// and spawn a fresh generation. Logs and restart count
    /// carry over so `plugin.logs` keeps the pre-reload
    /// history. Manifest load/validation happens before the
    /// old generation is touched, so a broken new manifest
    /// leaves the running plugin alone and returns the error.
    pub async fn replace_registration(
        &self,
        directory: &Path,
        expected_id: &str,
        operator_grant: Option<&[String]>,
        initial_settings: Option<Value>,
    ) -> Result<PluginInfo> {
        self.replace_registration_gated(
            directory,
            expected_id,
            operator_grant,
            initial_settings,
            None,
        )
        .await
    }

    /// [`Self::replace_registration`] behind a commit guard
    /// (the daemon `plugin.reload` path): the guard is
    /// checked after queueing on the per-plugin gate and
    /// claimed at each commit point — before the old
    /// generation is stopped, before the replacement is
    /// registered/seeded, before it spawns, and after
    /// `initialize` — so a session evicted/attenuated (epoch
    /// moved) or a handler aborted before the first claim
    /// (gate cancelled) while the reload queued, resolved,
    /// or initialized never leaves a fresh generation running
    /// under revoked authority. A refusal before the old
    /// generation stops leaves it untouched; a later refusal
    /// stops the replacement terminally and reports
    /// `permission_denied`, mirroring the shutdown race.
    pub async fn replace_registration_gated(
        &self,
        directory: &Path,
        expected_id: &str,
        operator_grant: Option<&[String]>,
        initial_settings: Option<Value>,
        commit_guard: Option<agents_core::CommitGuard>,
    ) -> Result<PluginInfo> {
        // Capture the shutdown epoch at entry, before queueing
        // on the per-plugin gate: a reload issued before a
        // shutdown but serialized behind another reload must
        // still lose to that shutdown, not resurrect the plugin
        // after it. A reload issued after shutdown completes
        // captures the new epoch and proceeds (manager reusable).
        let epoch_at_entry = self.shutdown_epoch.load(Ordering::SeqCst);
        if self.shutdown_active.load(Ordering::SeqCst) > 0 {
            return Err(Self::shutting_down_error(expected_id));
        }
        let gate = {
            let mut gates = self.registration_gates.lock().await;
            gates
                .entry(expected_id.to_string())
                .or_insert_with(|| Arc::new(Mutex::new(())))
                .clone()
        };
        let guard = gate.lock().await;
        let result = self
            .replace_registration_serialized(
                directory,
                expected_id,
                operator_grant,
                initial_settings,
                epoch_at_entry,
                commit_guard.as_ref(),
            )
            .await;
        drop(guard);
        // Prune the gate when nobody else holds or waits on it
        // (map entry + this clone are the only references), so
        // reloads of many distinct ids cannot grow the map
        // without bound. A waiter holds a clone, so pruning can
        // never split one id across two gates.
        {
            let mut gates = self.registration_gates.lock().await;
            if gates
                .get(expected_id)
                .is_some_and(|registered| Arc::ptr_eq(registered, &gate))
                && Arc::strong_count(&gate) == 2
            {
                gates.remove(expected_id);
            }
        }
        if result.is_ok() {
            // A registration landed (reload after enabling):
            // plugins are evidently on, so unknown ids go back
            // to `plugin_not_found`.
            self.plugins_disabled.store(false, Ordering::SeqCst);
        }
        result
    }

    /// A start/restart/reload that entered at
    /// `epoch_at_entry` completed: hook dispatch may spawn
    /// its worker again after a shutdown. Guarded by the
    /// epoch under the `hook_tx` lock `shutdown_all` closes
    /// under, so a revival racing a shutdown cannot clear
    /// the closed flag that shutdown set (or is about to).
    fn reopen_hook_worker(&self, epoch_at_entry: u64) {
        let _slot = self.hook_tx.lock().unwrap();
        if self.shutdown_active.load(Ordering::SeqCst) == 0
            && self.shutdown_epoch.load(Ordering::SeqCst) == epoch_at_entry
        {
            self.hook_worker_closed.store(false, Ordering::SeqCst);
        }
    }

    fn shutting_down_error(plugin: &str) -> PluginError {
        PluginError::NotRunning {
            plugin: plugin.to_string(),
            message: "plugin manager is shutting down".to_string(),
        }
    }

    fn authority_changed_error(plugin: &str, operation: &str) -> PluginError {
        PluginError::PermissionDenied {
            plugin: plugin.to_string(),
            message: format!("session authority changed before the plugin {operation} committed"),
        }
    }

    /// Claim one restart/reload/stop commit point (see
    /// [`Self::restart_gated`],
    /// [`Self::replace_registration_gated`], and
    /// [`Self::stop_gated`]).
    fn claim_commit_guard(
        plugin: &str,
        guard: Option<&agents_core::CommitGuard>,
        operation: &str,
    ) -> Result<()> {
        match guard {
            Some(guard) => guard
                .claim()
                .map_err(|_| Self::authority_changed_error(plugin, operation)),
            None => Ok(()),
        }
    }

    /// Recheck without claiming, before any commit point.
    fn check_commit_guard(
        plugin: &str,
        guard: Option<&agents_core::CommitGuard>,
        operation: &str,
    ) -> Result<()> {
        match guard {
            Some(guard) => guard
                .check()
                .map_err(|_| Self::authority_changed_error(plugin, operation)),
            None => Ok(()),
        }
    }

    /// A shutdown began after `epoch_at_entry` (or is still in
    /// progress): the caller must not register or spawn a
    /// generation the shutdown snapshot may never have seen.
    fn shutdown_began_since(&self, epoch_at_entry: u64) -> bool {
        self.shutdown_active.load(Ordering::SeqCst) > 0
            || self.shutdown_epoch.load(Ordering::SeqCst) != epoch_at_entry
    }

    async fn replace_registration_serialized(
        &self,
        directory: &Path,
        expected_id: &str,
        operator_grant: Option<&[String]>,
        initial_settings: Option<Value>,
        epoch_at_entry: u64,
        commit_guard: Option<&agents_core::CommitGuard>,
    ) -> Result<PluginInfo> {
        if self.shutdown_began_since(epoch_at_entry) {
            return Err(Self::shutting_down_error(expected_id));
        }
        // Queued behind another reload while the issuing
        // session was evicted/attenuated or its handler
        // aborted: refuse before reading the manifest or
        // touching the running generation.
        Self::check_commit_guard(expected_id, commit_guard, "reload")?;
        let manifest_file = manifest_path(directory);
        let text =
            agents_core::read_to_string_capped(&manifest_file, agents_core::MAX_MANIFEST_BYTES)
                .map_err(|e| PluginError::Io {
                    plugin: expected_id.to_string(),
                    message: format!("read {}: {e}", manifest_file.display()),
                })?;
        let value: Value =
            serde_json::from_str(&text).map_err(|e| PluginError::Manifest(e.to_string()))?;
        let manifest = validate_plugin_manifest(&value).map_err(PluginError::Manifest)?;
        if manifest.id != expected_id {
            return Err(PluginError::Manifest(format!(
                "plugin id mismatch: config entry '{expected_id}' points at manifest id '{}'",
                manifest.id
            )));
        }
        if manifest
            .command
            .as_ref()
            .map(|c| c.is_empty())
            .unwrap_or(true)
        {
            return Err(PluginError::Manifest(format!(
                "plugin '{}' has no 'command' argv; any-language plugins must declare one",
                manifest.id
            )));
        }
        let requested: HashSet<String> = manifest
            .permissions
            .clone()
            .unwrap_or_default()
            .into_iter()
            .collect();
        let granted: HashSet<String> = match operator_grant {
            Some(list) => requested
                .intersection(&list.iter().cloned().collect())
                .cloned()
                .collect(),
            None => requested,
        };
        let old = self.plugins.lock().await.get(expected_id).cloned();
        let (logs, suppressed_log_lines, restart_count, host_callback_bucket) = match &old {
            Some(old) => (
                old.logs.lock().unwrap().clone(),
                old.suppressed_log_lines.load(Ordering::SeqCst),
                old.restart_count.load(Ordering::SeqCst) + 1,
                // Reload must not reset the callback rate limit.
                old.host_callback_bucket
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .clone(),
            ),
            None => (LogBuffer::default(), 0, 0, TokenBucket::new()),
        };
        // Build the replacement before stopping the old
        // generation so its lifecycle lock can be held from
        // before it becomes visible in the registry (below).
        let process = Arc::new(PluginProcess {
            id: manifest.id.clone(),
            directory: directory.to_path_buf(),
            manifest: Some(manifest),
            granted,
            inner: Mutex::new(ProcessInner {
                child: None,
                pid: None,
                next_id: 1,
                status: PluginStatus::Stopped,
                declarations: Arc::new(DeclaredSet::default()),
                last_known: None,
                auto_restarts: VecDeque::new(),
                last_error: None,
                malformed_lines: 0,
            }),
            stdin: Mutex::new(None),
            host_callback_slots: Arc::new(tokio::sync::Semaphore::new(MAX_HOST_CALLBACK_TASKS)),
            dropped_host_callbacks: AtomicU64::new(0),
            pending: StdMutex::new(HashMap::new()),
            lifecycle: Mutex::new(()),
            #[cfg(test)]
            lifecycle_waiters: AtomicUsize::new(0),
            #[cfg(test)]
            stdin_waiters: AtomicUsize::new(0),
            #[cfg(test)]
            inner_waiters: AtomicUsize::new(0),
            generation: AtomicU64::new(0),
            running_generation: AtomicU64::new(0),
            terminal: AtomicBool::new(false),
            write_poisoned_generation: AtomicU64::new(0),
            logs: StdMutex::new(logs),
            suppressed_log_lines: AtomicU64::new(suppressed_log_lines),
            host_callback_bucket: StdMutex::new(host_callback_bucket),
            restart_count: AtomicU64::new(restart_count),
            auto_restart: self.auto_restart,
            initial_settings: StdMutex::new(initial_settings),
        });
        // Hold the replacement's lifecycle lock from before
        // it is registered through seeding and spawning:
        // nobody else can see it yet, so this never queues,
        // and a stop/restart that re-resolves onto it after
        // the insert queues behind the spawn instead of
        // stopping the unspawned replacement that this reload
        // would then spawn past.
        let _new_lifecycle = process.lock_lifecycle().await;
        // Hold the old incarnation's lifecycle lock through
        // the compare-and-swap insert below. Dropping it
        // after stopping the old generation but before the
        // insert let a stop/restart queued on it acquire the
        // lock while the registry still pointed at the old
        // incarnation, pass its recheck, and then stop or
        // respawn that incarnation in parallel with the
        // replacement. With the lock held through the
        // insert, such a caller acquires it only once the
        // registry points at the replacement, rechecks
        // stale, and re-resolves onto the replacement.
        let old_lifecycle = match &old {
            Some(old) => Some(old.lock_lifecycle().await),
            None => None,
        };
        // Recheck after queueing on the old lifecycle lock:
        // the registration this reload captured may have been
        // replaced while it queued (a start that registered
        // the id is the `None` case, caught by the insert
        // compare-and-swap below). Acting on the stale
        // incarnation would clear the current registration's
        // exposures and stop a process the registry no longer
        // points at, so refuse with a retry error and leave
        // the current registration untouched.
        if let Some(old) = &old {
            if !self.is_current_registration(old).await {
                return Err(PluginError::Manifest(format!(
                    "plugin '{expected_id}' registration changed during reload; retry the reload"
                )));
            }
        }
        // First commit point: stopping the old generation.
        // Manifest validation and the recheck above stay
        // side-effect free, and the claim is after the
        // lifecycle queue, so a refusal here leaves the
        // running plugin alone.
        Self::claim_commit_guard(expected_id, commit_guard, "reload")?;
        if let Some(old) = &old {
            self.clear_exposures_for(expected_id);
            shutdown_process_inner_locked(old.clone(), self.write_timeout, true).await;
        }
        // Recheck shutdown before registering the replacement:
        // a shutdown that began while the old generation was
        // stopping snapshot only the old registration, so
        // inserting (and spawning) now would resurrect the
        // plugin past it as an orphan. The stopped old
        // registration stays visible; an explicit reload or
        // restart after the shutdown revives it.
        if self.shutdown_began_since(epoch_at_entry) {
            return Err(Self::shutting_down_error(expected_id));
        }
        // Epoch recheck before registering/seeding the
        // replacement: authority that ended while the old
        // generation stopped must not seed settings or spawn.
        // The stopped old registration stays visible.
        Self::claim_commit_guard(expected_id, commit_guard, "reload")?;
        process.log("reloaded: registration replaced from re-read config/manifest".to_string());
        {
            // Compare-and-swap insert: replace only the exact
            // registration this reload shut down (or the absence
            // it observed). A start/record-failed that registered
            // the id in between is never overwritten — overwriting
            // it would orphan its process the same way two
            // racing reloads used to.
            let mut plugins = self.plugins.lock().await;
            let current = plugins.get(expected_id);
            let unchanged = match (&old, current) {
                (Some(old), Some(current)) => Arc::ptr_eq(old, current),
                (None, None) => true,
                _ => false,
            };
            if !unchanged {
                return Err(PluginError::Manifest(format!(
                    "plugin '{expected_id}' registration changed during reload; retry the reload"
                )));
            }
            plugins.insert(process.id.clone(), process.clone());
        }
        if old.is_none() {
            // No registration was stopped, but stale exposures
            // for this id (if any) must not carry into the new
            // one. Cleared only after the compare-and-swap
            // proved the id was still unregistered, so a start
            // that registered it in between keeps its
            // exposures; the replacement has not spawned and
            // its lifecycle lock is held above, so no exposure
            // of its own can exist yet.
            self.clear_exposures_for(expected_id);
        }
        // The registry now points at the replacement: a
        // stop/restart queued on the old incarnation can
        // acquire its lifecycle lock, recheck stale, and
        // re-resolve onto the replacement, queueing on the
        // replacement lifecycle lock held above.
        drop(old_lifecycle);
        // Epoch recheck before seeding settings (the insert
        // queued on the registry lock since the last claim):
        // a refusal leaves the replacement registered and
        // stopped, unseeded and unspawned.
        Self::claim_commit_guard(expected_id, commit_guard, "reload")?;
        if let Err(e) = self.seed_initial_settings(&process).await {
            process.mark_failed(&e.to_string()).await;
            return Err(e);
        }
        // The replacement lifecycle lock has been held since
        // before the insert (see above).
        if self.shutdown_began_since(epoch_at_entry) {
            // Shutdown began after the insert, so its snapshot
            // includes this registration and its stop task is
            // queued on this lifecycle lock; stop terminally
            // here instead of spawning into the drain. The
            // registration stays (stopped) for list/logs and a
            // post-shutdown restart/reload.
            shutdown_process_inner_locked(process.clone(), self.write_timeout, true).await;
            return Err(Self::shutting_down_error(expected_id));
        }
        // Epoch recheck at the spawn point (settings seeding
        // awaited since the insert): same terminal stop as
        // the shutdown branch, registration stays stopped.
        if let Err(e) = Self::claim_commit_guard(expected_id, commit_guard, "reload") {
            shutdown_process_inner_locked(process.clone(), self.write_timeout, true).await;
            return Err(e);
        }
        self.spawn_and_initialize_locked(&process).await?;
        if self.shutdown_began_since(epoch_at_entry) {
            // Shutdown began during initialize; same contract as
            // a racing start: stop the new generation rather
            // than reporting a reload already being torn down.
            shutdown_process_inner_locked(process.clone(), self.write_timeout, true).await;
            return Err(Self::shutting_down_error(expected_id));
        }
        // Authority ended during initialize: stop the fresh
        // generation instead of reporting a reload the
        // session no longer had authority to commit.
        if let Err(e) = Self::claim_commit_guard(expected_id, commit_guard, "reload") {
            shutdown_process_inner_locked(process.clone(), self.write_timeout, true).await;
            return Err(e);
        }
        self.reopen_hook_worker(epoch_at_entry);
        Ok(process.info().await)
    }

    /// Stop one plugin terminally: no auto-respawn until an
    /// explicit restart revives it. Idempotent.
    pub async fn stop(&self, id: &str) -> Result<PluginInfo> {
        self.stop_gated(id, None).await
    }

    /// [`Self::stop`] behind a commit guard (the daemon
    /// `plugin.stop` path): the guard is claimed after
    /// queueing on the lifecycle lock, before exposures are
    /// cleared or the generation is stopped terminally — so
    /// a session evicted/attenuated (epoch moved) or a
    /// handler aborted before the claim (gate cancelled)
    /// while the stop queued refuses with the running
    /// generation untouched (not terminal, exposures and
    /// child intact). Stop has no later commit point to
    /// recheck: once claimed, the terminal stop is the
    /// commit, and the daemon's detached gated unit lets it
    /// run to completion even if the handler then aborts or
    /// the epoch moves — including across
    /// `shutdown_process_inner_locked`'s terminal store and
    /// its `inner`-lock await, where aborting the stop
    /// itself would strand the plugin terminal yet still
    /// `Running` with a live child. Mirrors the
    /// restart/reload claim placement.
    pub async fn stop_gated(
        &self,
        id: &str,
        commit_guard: Option<agents_core::CommitGuard>,
    ) -> Result<PluginInfo> {
        // Re-resolve the id if a reload replaces the
        // registration while this stop queues on the old
        // incarnation's lifecycle lock: stopping the stale
        // incarnation would clear the current registration's
        // exposures (keyed by id) and report `Stopped` while
        // the current registration keeps running. The commit
        // guard is claimed only on the attempt that passes
        // the recheck, after its queue.
        for _attempt in 0..MAX_LIFECYCLE_REGISTRATION_ATTEMPTS {
            let process = self.get(id).await?;
            let _lifecycle = process.lock_lifecycle().await;
            if !self.is_current_registration(&process).await {
                drop(_lifecycle);
                continue;
            }
            // Commit point: nothing above touched the generation
            // (terminal flag, exposures, child all still the
            // running generation's), so a refusal here leaves it
            // running as-is.
            Self::claim_commit_guard(&process.id, commit_guard.as_ref(), "stop")?;
            self.clear_exposures_for(&process.id);
            shutdown_process_inner_locked(process.clone(), self.write_timeout, true).await;
            return Ok(process.info().await);
        }
        Err(Self::registration_changed_error(id, "stop"))
    }

    /// Stop the hook worker and every plugin in parallel: one
    /// plugin ignoring `shutdown` (2s grace, then group-kill)
    /// does not serialize the rest. Each plugin is marked
    /// terminal under its lifecycle lock, so a respawn or
    /// restart racing the shutdown either completes first
    /// (and is then stopped) or is refused; nothing resurrects
    /// afterwards. The manager stays reusable: a start or
    /// explicit restart issued after this returns works.
    /// Aborting this future mid-drain also leaves the manager
    /// usable: the active count is RAII, so it cannot leak
    /// and refuse every later lifecycle transition forever,
    /// and each stop task's shutdown guard group-kills its
    /// plugin (grandchildren included) instead of dropping
    /// only the leader handle mid-grace.
    pub async fn shutdown_all(&self) {
        self.shutdown_epoch.fetch_add(1, Ordering::SeqCst);
        // Queued hook jobs predate this shutdown: stale
        // their epoch so the worker drops any it dequeues
        // before the abort below lands, and none can be
        // delivered to a generation started after revival.
        self.hook_epoch.fetch_add(1, Ordering::SeqCst);
        self.shutdown_active.fetch_add(1, Ordering::SeqCst);
        let _shutdown_active = ShutdownActiveGuard(&self.shutdown_active);
        // Every exposure's owning generation is stopping.
        // Clear up front so in-flight opens cannot promote,
        // and again at the end for any reservation made
        // while the shutdown was draining.
        self.lock_exposures().clear();
        // Close + abort the hook worker first so no new hook
        // starts against stopping plugins; queued hooks drop.
        // `hook_worker_closed` is set under the same lock
        // dispatch checks it under, so a racing dispatch
        // either queued before this close (and drops with
        // the abort) or refuses — it never respawns the
        // worker past the shutdown.
        {
            let mut slot = self.hook_tx.lock().unwrap();
            self.hook_worker_closed.store(true, Ordering::SeqCst);
            *slot = None;
        }
        if let Some(worker) = self.hook_worker.lock().unwrap().take() {
            worker.abort();
        }
        let processes: Vec<_> = self.plugins.lock().await.values().cloned().collect();
        let mut set = JoinSet::new();
        for process in processes {
            let write_timeout = self.write_timeout;
            set.spawn(async move {
                let _lifecycle = process.lock_lifecycle().await;
                shutdown_process_inner_locked(process.clone(), write_timeout, true).await;
            });
        }
        while set.join_next().await.is_some() {}
        self.lock_exposures().clear();
        // `_shutdown_active` decrements here, and on abort.
    }
}

/// RAII for [`PluginManager::shutdown_active`]: aborting a
/// `shutdown_all` future must not leak the count, or every
/// later start/restart/reload refuses as "shutting down"
/// forever and the manager is wedged.
struct ShutdownActiveGuard<'a>(&'a AtomicUsize);

impl Drop for ShutdownActiveGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// RAII for one generation being shut down: armed the moment
/// `shutdown_process_inner_locked` takes the child out of
/// `inner`, disarmed only after its final group-kill. The
/// shutdown then awaits the `shutdown`-frame write and the
/// 2s exit grace; aborting there (an aborted `shutdown_all`
/// drops its JoinSet, aborting each stop task; an aborted
/// `stop`/restart drops the future directly) dropped the
/// local `Child`, whose `kill_on_drop` reaches only the
/// leader — a grandchild survived in the process group, and
/// a later shutdown saw no child (`had_child` false) and
/// refused to group-kill the stored pid for fear of reuse,
/// orphaning the grandchild for good. Dropping an armed
/// guard group-kills the captured pid while the caller still
/// holds the child handle (guard declared after `child`, so
/// it drops first and the pid cannot have been reused
/// before the kill) and clears the stored pid when this
/// shutdown still owns the generation. `try_lock` only, no
/// runtime needed: dropping outside a runtime or during
/// runtime shutdown must not panic.
struct ShutdownAbortGuard {
    process: Arc<PluginProcess>,
    /// The generation the shutdown bumped to; a successor
    /// generation's stored pid is never cleared by this guard.
    generation: u64,
    pid: Option<u32>,
    armed: bool,
}

impl ShutdownAbortGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for ShutdownAbortGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        kill_process_group(self.pid);
        if self.process.generation.load(Ordering::SeqCst) == self.generation {
            if let Ok(mut inner) = self.process.inner.try_lock() {
                if self.process.generation.load(Ordering::SeqCst) == self.generation
                    && inner.pid == self.pid
                {
                    inner.pid = None;
                }
            }
        }
    }
}

/// RAII for a spawned-but-unpublished child: armed the
/// moment spawn returns, disarmed under the `inner`/`stdin`
/// hold that publishes child/pid/stdin. Between spawn and
/// publish the caller awaits those locks; aborting there
/// dropped the local `Child`, whose `kill_on_drop` reaches
/// only the leader — a grandchild the plugin already forked
/// survived in its process group, and shutdown saw no pid
/// to group-kill. Dropping an armed guard group-kills the
/// captured pid while the caller still holds the child
/// handle (guard declared after `child`, so it drops first
/// and the pid cannot have been reused). No runtime needed.
struct SpawnPublishGuard {
    pid: Option<u32>,
    armed: bool,
}

impl SpawnPublishGuard {
    fn new(pid: Option<u32>) -> Self {
        SpawnPublishGuard { pid, armed: true }
    }

    /// Ownership published to `inner`/`stdin`; the
    /// generation's own guards own teardown from here.
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for SpawnPublishGuard {
    fn drop(&mut self) {
        if self.armed {
            kill_process_group(self.pid);
        }
    }
}

/// RAII for a published-but-uninitialized generation: armed
/// when spawn publishes the child/pid/stdin, disarmed under
/// the `inner` hold that sets `Running`. If the
/// start/restart/reload future is aborted during
/// `initialize` (or during the failure teardown that follows
/// it), `Drop` group-kills the captured pid and synchronously
/// settles the registration as `Failed` with a `last_error`,
/// instead of leaving a live uninitialized process reported
/// `Stopped`. No `tokio::spawn` in `Drop`: dropping outside a
/// runtime or during runtime shutdown must not panic, so the
/// settle is `try_lock`-only. Generation-scoped: a successor
/// generation (or a terminal stop/shutdown that superseded
/// this one) is never killed or settled by a stale guard.
/// The one generation bump this guard still owns is the
/// failure teardown's own bump (non-terminal, no successor
/// can exist yet under the lifecycle lock), so aborting that
/// teardown settles the same way. A generation already
/// settled `Failed`/`Crashed` by the failure closure or the
/// reader is left exactly as recorded.
struct InitializeAbortGuard {
    process: Arc<PluginProcess>,
    generation: u64,
    /// Pid captured at publish; the only group this guard may
    /// kill, never a successor's.
    pid: Option<u32>,
    armed: bool,
}

impl Drop for InitializeAbortGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let process = &self.process;
        let owns_generation = |current: u64| {
            current == self.generation
                || (current == self.generation + 1 && !process.terminal.load(Ordering::SeqCst))
        };
        if !owns_generation(process.generation.load(Ordering::SeqCst)) {
            return;
        }
        const ERROR: &str = "plugin start cancelled during initialize";
        let (child, pending) = match process.inner.try_lock() {
            Ok(mut inner) => {
                // Recheck under `inner`: a stop/shutdown that
                // superseded this generation after the check
                // above owns the settle, not this guard.
                if !owns_generation(process.generation.load(Ordering::SeqCst))
                    || inner.status != PluginStatus::Stopped
                {
                    return;
                }
                inner.status = PluginStatus::Failed;
                process.running_generation.store(0, Ordering::SeqCst);
                inner.last_error = Some(ERROR.to_string());
                inner.declarations = Arc::new(DeclaredSet::default());
                if inner.pid == self.pid {
                    inner.pid = None;
                }
                let child = inner.child.take();
                // Lock order `inner` -> `pending` / `stdin`,
                // as at publish. A wedged writer holding stdin
                // keeps the tagged stream for the next spawn's
                // teardown to replace; the group-kill below
                // still lands.
                let pending: Vec<Pending> = process
                    .lock_pending()
                    .extract_if(|_, pending| pending.generation == self.generation)
                    .map(|(_, pending)| pending)
                    .collect();
                if let Ok(mut stdin) = process.stdin.try_lock() {
                    if stdin
                        .as_ref()
                        .is_some_and(|(tag, _, _)| *tag == self.generation)
                    {
                        *stdin = None;
                    }
                }
                (child, pending)
            }
            Err(_) => {
                // `inner` is contended at the abort instant:
                // still group-kill the captured generation so
                // no live uninitialized process survives; the
                // reader EOF then settles status/pending.
                kill_process_group(self.pid);
                process.log(format!("failed to start: {ERROR}"));
                return;
            }
        };
        // Kill while the child handle is still held (not yet
        // dropped/reaped), so the pid cannot have been reused;
        // dropping it afterwards reaps via `kill_on_drop`.
        kill_process_group(self.pid);
        drop(child);
        for pending in pending {
            let _ = pending.tx.send(Err((-32000, ERROR.to_string())));
        }
        process.log(format!("failed to start: {ERROR}"));
    }
}

/// RAII: cancellation of a request future (caller dropped it)
/// must not leak its pending entry — it would count against
/// `MAX_PENDING_REQUESTS` forever. Removal is synchronous
/// (`pending` is a std mutex) — no `tokio::spawn` in `Drop`,
/// so dropping the guard outside a runtime or during runtime
/// shutdown cannot panic.
struct PendingGuard {
    process: Arc<PluginProcess>,
    id: u64,
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        self.process.remove_pending(self.id);
    }
}

/// RAII for a stdin write: if the write future is cancelled
/// mid-frame, the pipe may hold a partial frame. Poison that
/// generation's stream synchronously, then kill the process
/// group and clear stdin (same posture as write error /
/// timeout) so the next frame cannot append to the fragment
/// and corrupt both.
///
/// `Drop` must never panic: the old implementation called
/// `tokio::spawn`, which panics outside a runtime / during
/// runtime shutdown. The handle is captured at construction
/// (inside the runtime) and used only when the synchronous
/// fast path cannot take `inner` — normally the cancelled
/// `write_line` future still holds `inner` while this guard
/// drops, so cleanup is deferred to a task on the captured
/// handle, which waits for `inner` and rechecks the
/// generation under it (a respawned successor is never
/// killed or cleared). If `inner` is free — e.g. the guard
/// outlived its runtime — cleanup runs inline. If neither is
/// available, the generation-scoped poison still refuses any
/// later write to the corrupt stream.
struct WriteGuard {
    process: Arc<PluginProcess>,
    generation: u64,
    /// Pid captured with this generation's stdin stream.
    /// The only group this guard may kill: reading a shared
    /// pid cell at drop time could name a successor that a
    /// respawn published while this writer was wedged.
    pid: Option<u32>,
    armed: bool,
    handle: Option<tokio::runtime::Handle>,
}

impl WriteGuard {
    fn new(process: Arc<PluginProcess>, generation: u64, pid: Option<u32>) -> Self {
        WriteGuard {
            process,
            generation,
            pid,
            armed: true,
            handle: tokio::runtime::Handle::try_current().ok(),
        }
    }
}

impl Drop for WriteGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        // Poison first, synchronously and generation-scoped:
        // even if the kill/clear below can never run (runtime
        // already gone), no later write reuses this stream,
        // and a stale guard cannot poison a successor.
        self.process
            .write_poisoned_generation
            .fetch_max(self.generation, Ordering::SeqCst);
        if self.process.generation.load(Ordering::SeqCst) == self.generation {
            kill_process_group(self.pid);
            if let Ok(mut stdin) = self.process.stdin.try_lock() {
                if stdin
                    .as_ref()
                    .is_some_and(|(tag, _, _)| *tag == self.generation)
                {
                    *stdin = None;
                }
                return;
            }
        } else {
            return;
        }
        if let Some(handle) = &self.handle {
            let process = self.process.clone();
            let generation = self.generation;
            handle.spawn(async move {
                if process.generation.load(Ordering::SeqCst) == generation {
                    let mut stdin = process.lock_stdin().await;
                    if stdin.as_ref().is_some_and(|(tag, _, _)| *tag == generation) {
                        *stdin = None;
                    }
                }
            });
        }
    }
}

/// Epoch predicate for a contribution call issued by a
/// daemon session: captured atomically with the caller
/// grants, rechecked before any respawn, before the frame
/// is serialized, and inside `write_line` after the stdin
/// lock is taken, immediately before the write. Eviction/
/// attenuation aborts the handler task, but an abort only
/// lands at an await point, and this call can queue on the
/// declaration/inner/stdin locks past the abort — without
/// the predicate the plugin write (a tool call, tunnel
/// open, worktree cut, provider session) could still land
/// under revoked authority. `None` is the unguarded
/// local/CLI/hook/cleanup path.
fn check_authority(
    plugin_id: &str,
    authority: Option<&agents_core::AuthorityEpochSnapshot>,
) -> Result<()> {
    if authority.is_some_and(|snapshot| !snapshot.is_current()) {
        return Err(PluginError::PermissionDenied {
            plugin: plugin_id.to_string(),
            message: "session authority changed before the plugin call was sent".to_string(),
        });
    }
    Ok(())
}

/// Issue one host->plugin request and await its response.
/// The returned guard charges the result clone's retained
/// bytes (see `charge_plugin_response_clone`): the caller
/// holds it until its surface's serialized cap check has
/// run, so an oversize result is charged for exactly as
/// long as it is retained.
async fn request_process(
    process: &Arc<PluginProcess>,
    method: &str,
    params: Value,
    timeout: Duration,
    write_timeout: Duration,
    generation: Option<u64>,
    authority: Option<&agents_core::AuthorityEpochSnapshot>,
) -> Result<ChargedPluginResult> {
    let stdin_present = process
        .lock_stdin()
        .await
        .as_ref()
        .is_some_and(|(tag, _, _)| Some(*tag) == generation);
    let (id, rx, generation) = {
        let mut inner = process.lock_inner().await;
        let current = process.generation.load(Ordering::SeqCst);
        // `generation: Some` is the initialize request for a
        // generation that is not `Running` yet; ordinary
        // requests require a running, non-terminal plugin.
        let allowed = match generation {
            Some(expected) => expected == current && stdin_present,
            None => {
                inner.status == PluginStatus::Running && !process.terminal.load(Ordering::SeqCst)
            }
        };
        if !allowed {
            return Err(PluginError::NotRunning {
                plugin: process.id.clone(),
                message: inner
                    .last_error
                    .clone()
                    .unwrap_or_else(|| format!("status {:?}", inner.status)),
            });
        }
        // Cap check + insert under one pending lock hold (and
        // `inner`, so shutdown's drain either precedes this
        // insert and the status check above refused it, or
        // follows and drains this entry).
        let mut pending = process.lock_pending();
        if pending.len() >= MAX_PENDING_REQUESTS {
            return Err(PluginError::Rpc {
                plugin: process.id.clone(),
                code: -32000,
                message: format!("plugin has {MAX_PENDING_REQUESTS} requests already in flight"),
            });
        }
        let id = inner.next_id;
        inner.next_id = inner.next_id.wrapping_add(1);
        let (tx, rx) = oneshot::channel();
        pending.insert(
            id,
            Pending {
                tx,
                generation: current,
            },
        );
        (id, rx, current)
    };
    let _pending_guard = PendingGuard {
        process: process.clone(),
        id,
    };
    // Epoch predicate before serializing the frame (params
    // can be attachment-sized) and again inside `write_line`
    // after the stdin lock, immediately before the write:
    // queueing on either lock is where an eviction lands.
    if let Err(e) = check_authority(&process.id, authority) {
        process.remove_pending(id);
        return Err(e);
    }
    let line = serde_json::to_string(&json!({
        "jsonrpc": "2.0", "id": id, "method": method, "params": params
    }))
    .unwrap();
    if let Err(e) = write_line(process, &line, write_timeout, generation, authority).await {
        process.remove_pending(id);
        return Err(e);
    }
    match tokio::time::timeout(timeout, rx).await {
        Ok(Ok(Ok(value))) => Ok(value),
        Ok(Ok(Err((code, message)))) => Err(PluginError::Rpc {
            plugin: process.id.clone(),
            code,
            message,
        }),
        Ok(Err(_)) => Err(PluginError::NotRunning {
            plugin: process.id.clone(),
            message: "plugin process exited".to_string(),
        }),
        Err(_) => {
            process.remove_pending(id);
            Err(PluginError::Timeout {
                plugin: process.id.clone(),
                millis: timeout.as_millis() as u64,
            })
        }
    }
}

/// Kill a plugin's whole process group (Unix: `kill -pgid`).
/// The child leads its own group (spawn sets `process_group(0)`),
/// so this reaches grandchildren. Elsewhere there is no group;
/// callers also `start_kill` the leader.
fn kill_process_group(pid: Option<u32>) {
    #[cfg(unix)]
    if let Some(pid) = pid {
        if pid > 1 {
            // SAFETY: pid is our spawned child and group leader;
            // negative pid targets its process group.
            unsafe {
                libc::kill(-(pid as i32), libc::SIGKILL);
            }
        }
    }
    #[cfg(not(unix))]
    let _ = pid;
}

/// `initialize` result `protocolVersion`: required, and exactly the
/// integer [`PLUGIN_PROTOCOL_VERSION`]. Missing and wrong-typed
/// (string, float, null, negative) are distinguished from an
/// integer this host does not speak, so a plugin author can tell a
/// malformed result from a version skew.
/// Bound a plugin-supplied name echoed into an error.
fn echo_capped(value: &str) -> &str {
    if value.len() <= 256 {
        return value;
    }
    let mut end = 256;
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    &value[..end]
}

fn validate_protocol_version(plugin_id: &str, value: &Value) -> std::result::Result<(), String> {
    match value.get("protocolVersion") {
        None => Err(format!(
            "plugin '{plugin_id}' initialize result is missing required 'protocolVersion' (integer {PLUGIN_PROTOCOL_VERSION})"
        )),
        Some(raw) => match raw.as_u64() {
            Some(version) if version == PLUGIN_PROTOCOL_VERSION as u64 => Ok(()),
            Some(version) => Err(format!(
                "plugin '{plugin_id}' protocolVersion {version} unsupported (host speaks {PLUGIN_PROTOCOL_VERSION})"
            )),
            None => Err(format!(
                "plugin '{plugin_id}' protocolVersion must be the integer {PLUGIN_PROTOCOL_VERSION}, got {}",
                match raw {
                    Value::Null => "null",
                    Value::Bool(_) => "a boolean",
                    Value::Number(_) => "a non-integer number",
                    Value::String(_) => "a string",
                    Value::Array(_) => "an array",
                    Value::Object(_) => "an object",
                }
            )),
        },
    }
}

/// Caps on one plugin's `initialize` declarations. A declaration
/// set is retained for the plugin's lifetime and echoed in
/// `plugin.list`, so every collection and text field is bounded;
/// anything past a cap fails startup instead of being truncated
/// or dropped.
const MAX_DECLARED_TOOLS: usize = 128;
const MAX_DECLARED_HOOKS: usize = 64;
const MAX_DECLARED_CAPABILITIES: usize = 64;
const MAX_DECLARED_USAGE_SOURCES: usize = 32;
const MAX_DECLARED_TUNNEL_PROVIDERS: usize = 32;
const MAX_DECLARED_PROVIDERS: usize = 32;
const MAX_DECLARED_NAME_CHARS: usize = 128;
const MAX_DECLARED_TEXT_CHARS: usize = 1024;
const MAX_DECLARED_DOCS_URL_CHARS: usize = 2048;
const MAX_TOOL_INPUT_SCHEMA_BYTES: usize = 64 * 1024;
const MAX_DECLARATIONS_BYTES: usize = 1024 * 1024;

/// Hook names the daemon actually emits (docs/plugins.md).
/// Declaring any other name (e.g. `agent.created`) fails
/// startup instead of registering a hook that never fires.
const KNOWN_HOOKS: [&str; 3] = ["agent.state", "agent.removed", "agent.attention"];

/// Capability names a plugin may declare, one per declaration
/// collection: `tools`, `hooks`, `usage` (`usageSources`),
/// `tunnel` (`tunnelProviders`), `worktree`
/// (`worktreeManager`), `provider` (`providers`). The declared
/// set must exactly match the non-empty collections.
const KNOWN_CAPABILITIES: [&str; 6] = ["tools", "hooks", "usage", "tunnel", "worktree", "provider"];

/// The validated declaration set from one `initialize` result.
/// `capabilities` is validated against the collections but not
/// retained: nothing in the runtime gates on the plugin's
/// self-reported list, the collections themselves are the
/// declaration.
struct InitializeDeclarations {
    tools: Vec<PluginToolDefinition>,
    hooks: Vec<String>,
    usage_sources: Vec<PluginUsageSource>,
    tunnel_providers: Vec<PluginTunnelProvider>,
    worktree_manager: Option<PluginWorktreeManager>,
    providers: Vec<PluginProviderContribution>,
}

fn invalid_declaration(plugin_id: &str, message: String) -> PluginError {
    PluginError::Manifest(format!(
        "plugin '{plugin_id}' declared invalid initialize: {message}"
    ))
}

/// A declared name/id: 1..=128 chars, ASCII alphanumeric first,
/// then alphanumerics, `.`, `_`, or `-`. Tool names, hook names,
/// capabilities, and contribution ids all share this shape, so a
/// name can never carry whitespace, a slash, or a control char
/// into logs, RPC params, or operator surfaces.
fn validate_declared_name(plugin_id: &str, field: &str, name: &str) -> Result<()> {
    let valid = !name.is_empty()
        && name.chars().count() <= MAX_DECLARED_NAME_CHARS
        && name
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphanumeric())
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'));
    if !valid {
        return Err(invalid_declaration(
            plugin_id,
            format!(
                "{field} '{}' must be 1..={MAX_DECLARED_NAME_CHARS} chars of [A-Za-z0-9._-], starting alphanumeric",
                echo_capped(name)
            ),
        ));
    }
    Ok(())
}

fn validate_declared_text(
    plugin_id: &str,
    field: &str,
    text: Option<&str>,
    require_non_empty: bool,
) -> Result<()> {
    let Some(text) = text else { return Ok(()) };
    if text.chars().count() > MAX_DECLARED_TEXT_CHARS {
        return Err(invalid_declaration(
            plugin_id,
            format!("{field} exceeds {MAX_DECLARED_TEXT_CHARS} chars"),
        ));
    }
    if require_non_empty && text.trim().is_empty() {
        return Err(invalid_declaration(
            plugin_id,
            format!("{field} must not be empty"),
        ));
    }
    Ok(())
}

/// `docsUrl` is echoed to operators as a link to follow, so it
/// must be an absolute `https` URL with a host and no embedded
/// credentials.
fn validate_docs_url(plugin_id: &str, field: &str, url: Option<&str>) -> Result<()> {
    let Some(url) = url else { return Ok(()) };
    let authority = url
        .strip_prefix("https://")
        .map(|rest| rest.split(['/', '?', '#']).next().unwrap_or_default());
    let valid = url.chars().count() <= MAX_DECLARED_DOCS_URL_CHARS
        && url.is_ascii()
        && !url.chars().any(|c| c.is_whitespace() || c.is_control())
        && authority.is_some_and(|host| {
            !host.is_empty()
                && !host.contains('@')
                && host
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | ':' | '[' | ']'))
        });
    if !valid {
        return Err(invalid_declaration(
            plugin_id,
            format!(
                "{field} must be an https URL with a host, no credentials, at most {MAX_DECLARED_DOCS_URL_CHARS} chars"
            ),
        ));
    }
    Ok(())
}

/// Every `requiredPermissions` entry must be a known daemon
/// permission, listed once, and a subset of what the manifest
/// requested. The manifest is the operator-reviewed request; a
/// declaration asking for more than it is a plugin bug, not a
/// grant to negotiate at call time. (The operator grant may still
/// attenuate below the manifest; calls then fail as before.)
fn validate_required_permissions(
    plugin_id: &str,
    field: &str,
    permissions: &[String],
    requested: &HashSet<String>,
) -> Result<()> {
    let mut seen = HashSet::new();
    for permission in permissions {
        if !agents_host::session_authorization::is_daemon_permission(permission) {
            return Err(invalid_declaration(
                plugin_id,
                format!(
                    "{field}.requiredPermissions names unknown permission '{}'",
                    echo_capped(permission)
                ),
            ));
        }
        if !seen.insert(permission) {
            return Err(invalid_declaration(
                plugin_id,
                format!(
                    "{field}.requiredPermissions lists '{}' twice",
                    echo_capped(permission)
                ),
            ));
        }
        if !requested.contains(permission) {
            return Err(invalid_declaration(
                plugin_id,
                format!(
                    "{field}.requiredPermissions '{}' is not requested in the manifest",
                    echo_capped(permission)
                ),
            ));
        }
    }
    Ok(())
}

/// One string-list declaration (`capabilities`, `hooks`): absent
/// means empty; present must be an array of unique names within
/// the cap. Anything else fails startup — a silently dropped or
/// deduplicated declaration would hide a plugin bug.
fn parse_name_list(plugin_id: &str, value: &Value, field: &str, cap: usize) -> Result<Vec<String>> {
    let Some(declared) = value.get(field) else {
        return Ok(Vec::new());
    };
    let Some(items) = declared.as_array() else {
        return Err(invalid_declaration(
            plugin_id,
            format!("{field} must be an array of names"),
        ));
    };
    if items.len() > cap {
        return Err(invalid_declaration(
            plugin_id,
            format!("{field} declares {} entries, cap is {cap}", items.len()),
        ));
    }
    let mut seen = HashSet::new();
    let mut names = Vec::with_capacity(items.len());
    for item in items {
        let Some(name) = item.as_str() else {
            return Err(invalid_declaration(
                plugin_id,
                format!(
                    "{field} entry is not a string, got {}",
                    json_type_name(item)
                ),
            ));
        };
        validate_declared_name(plugin_id, field, name)?;
        if !seen.insert(name.to_string()) {
            return Err(invalid_declaration(
                plugin_id,
                format!("{field} lists '{name}' twice"),
            ));
        }
        names.push(name.to_string());
    }
    Ok(names)
}

/// Reject a declaration object carrying an explicit `null` field:
/// absent and null are different statements, and the optional
/// fields would otherwise deserialize null as absent, hiding the
/// plugin bug strict parsing exists to surface.
fn reject_null_fields(plugin_id: &str, field: &str, entry: &Value) -> Result<()> {
    let Some(object) = entry.as_object() else {
        return Err(invalid_declaration(
            plugin_id,
            format!("{field} must be an object"),
        ));
    };
    for (key, value) in object {
        if value.is_null() {
            return Err(invalid_declaration(
                plugin_id,
                format!(
                    "{field}.{} must not be null; omit the field instead",
                    echo_capped(key)
                ),
            ));
        }
    }
    Ok(())
}

/// One object-collection declaration (`tools`, `usageSources`,
/// `tunnelProviders`, `providers`): absent means empty; present
/// must be an array within the cap whose entries deserialize
/// strictly (`deny_unknown_fields` on the declaration structs).
fn parse_declaration_collection<T: DeserializeOwned>(
    plugin_id: &str,
    value: &Value,
    field: &str,
    cap: usize,
) -> Result<Vec<T>> {
    let Some(declared) = value.get(field) else {
        return Ok(Vec::new());
    };
    let Some(items) = declared.as_array() else {
        return Err(invalid_declaration(
            plugin_id,
            format!("{field} must be an array"),
        ));
    };
    if items.len() > cap {
        return Err(invalid_declaration(
            plugin_id,
            format!("{field} declares {} entries, cap is {cap}", items.len()),
        ));
    }
    let mut out = Vec::with_capacity(items.len());
    for (index, item) in items.iter().enumerate() {
        reject_null_fields(plugin_id, &format!("{field}[{index}]"), item)?;
        // Borrowed deserialize: `&Value` is a deserializer,
        // so the entry tree is read in place instead of
        // cloned whole (inputSchema included) per entry.
        let parsed: T = T::deserialize(item).map_err(|e| {
            invalid_declaration(
                plugin_id,
                format!(
                    "{field}[{index}] is invalid: {}",
                    echo_capped(&e.to_string())
                ),
            )
        })?;
        out.push(parsed);
    }
    Ok(out)
}

fn check_unique_ids<'a>(
    plugin_id: &str,
    field: &str,
    ids: impl Iterator<Item = &'a str>,
) -> Result<()> {
    let mut seen = HashSet::new();
    for id in ids {
        if !seen.insert(id) {
            return Err(invalid_declaration(
                plugin_id,
                format!("{field} declares duplicate id '{}'", echo_capped(id)),
            ));
        }
    }
    Ok(())
}

/// JSON Schema `type` names the host understands in a tool
/// `inputSchema` property.
const KNOWN_JSON_TYPES: [&str; 7] = [
    "string", "integer", "number", "boolean", "object", "array", "null",
];

/// The `type` names in one property schema: a single name or a
/// union array of names. `None` for any other shape.
fn schema_type_names(value: &Value) -> Option<Vec<&str>> {
    match value {
        Value::String(name) => Some(vec![name.as_str()]),
        Value::Array(items) => items.iter().map(Value::as_str).collect(),
        _ => None,
    }
}

/// Validate the `inputSchema` subset the host enforces at call
/// time (`validate_tool_arguments`): `properties`, `required`,
/// `additionalProperties`, and top-level property `type`s. A
/// malformed form of an enforced keyword fails startup rather
/// than being silently unenforced; other JSON Schema keywords
/// are the plugin's own contract and pass through unchecked.
fn validate_tool_input_schema(plugin_id: &str, field: &str, schema: &Value) -> Result<()> {
    // Tool arguments are an object (plugin.tool.call
    // `arguments`), and consumers (MCP clients) require an
    // object schema: a string/array schema, or `type` other
    // than "object", is a declaration bug that must fail
    // startup, not reach a client.
    let Some(object) = schema.as_object() else {
        return Err(invalid_declaration(
            plugin_id,
            format!("{field}.inputSchema must be an object with \"type\": \"object\""),
        ));
    };
    if object.get("type").and_then(Value::as_str) != Some("object") {
        return Err(invalid_declaration(
            plugin_id,
            format!("{field}.inputSchema must be an object with \"type\": \"object\""),
        ));
    }
    let additional = match object.get("additionalProperties") {
        None => None,
        Some(Value::Bool(allowed)) => Some(*allowed),
        Some(_) => {
            return Err(invalid_declaration(
                plugin_id,
                format!("{field}.inputSchema.additionalProperties must be a boolean"),
            ))
        }
    };
    let properties = match object.get("properties") {
        None => None,
        Some(Value::Object(properties)) => Some(properties),
        Some(_) => {
            return Err(invalid_declaration(
                plugin_id,
                format!("{field}.inputSchema.properties must be an object"),
            ))
        }
    };
    if let Some(properties) = properties {
        for (name, property) in properties {
            let Some(property) = property.as_object() else {
                return Err(invalid_declaration(
                    plugin_id,
                    format!(
                        "{field}.inputSchema.properties.'{}' must be an object",
                        echo_capped(name)
                    ),
                ));
            };
            if let Some(declared) = property.get("type") {
                let names = schema_type_names(declared).unwrap_or_default();
                let mut seen = HashSet::new();
                if names.is_empty()
                    || names
                        .iter()
                        .any(|name| !KNOWN_JSON_TYPES.contains(name) || !seen.insert(name))
                {
                    return Err(invalid_declaration(
                        plugin_id,
                        format!(
                            "{field}.inputSchema.properties.'{}'.type must be one of {} (or an array of them, listed once)",
                            echo_capped(name),
                            KNOWN_JSON_TYPES.join(", ")
                        ),
                    ));
                }
            }
        }
    }
    let required = match object.get("required") {
        None => Vec::new(),
        Some(Value::Array(items)) => {
            let mut seen = HashSet::new();
            let mut names = Vec::with_capacity(items.len());
            for item in items {
                let Some(name) = item.as_str().filter(|name| !name.is_empty()) else {
                    return Err(invalid_declaration(
                        plugin_id,
                        format!(
                            "{field}.inputSchema.required must be an array of non-empty strings"
                        ),
                    ));
                };
                if !seen.insert(name) {
                    return Err(invalid_declaration(
                        plugin_id,
                        format!(
                            "{field}.inputSchema.required lists '{}' twice",
                            echo_capped(name)
                        ),
                    ));
                }
                names.push(name);
            }
            names
        }
        Some(_) => {
            return Err(invalid_declaration(
                plugin_id,
                format!("{field}.inputSchema.required must be an array of non-empty strings"),
            ))
        }
    };
    // A required argument the schema also forbids can never be
    // satisfied; surface the contradiction at startup.
    if additional == Some(false) {
        for name in required {
            if !properties.is_some_and(|properties| properties.contains_key(name)) {
                return Err(invalid_declaration(
                    plugin_id,
                    format!(
                        "{field}.inputSchema.required '{}' is not in properties but additionalProperties is false",
                        echo_capped(name)
                    ),
                ));
            }
        }
    }
    Ok(())
}

fn json_type_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(number) if number.is_i64() || number.is_u64() => "integer",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

fn json_type_matches(value: &Value, name: &str) -> bool {
    match name {
        "string" => value.is_string(),
        "integer" => value.as_i64().is_some() || value.as_u64().is_some(),
        "number" => value.is_number(),
        "boolean" => value.is_boolean(),
        "object" => value.is_object(),
        "array" => value.is_array(),
        "null" => value.is_null(),
        _ => false,
    }
}

/// The first 16 names in sorted order, each echo-capped,
/// joined for an error message. Partial selection instead
/// of sorting the whole set: the caller may hand over
/// arbitrarily many argument/property names and only the
/// first 16 sorted are ever shown. Names come from JSON
/// object keys, so they are unique and the selected set is
/// exactly the 16 smallest.
fn join_first_sorted_names(mut names: Vec<&str>) -> String {
    if names.len() > 16 {
        names.select_nth_unstable(15);
        names.truncate(16);
    }
    names.sort_unstable();
    names
        .iter()
        .map(|name| echo_capped(name))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Host-side check of one tool call's arguments against the
/// declared `inputSchema` subset: every `required` key
/// present, no unknown keys when `additionalProperties` is
/// `false`, and top-level property `type`s. A tool with no
/// schema (or a schema without those keywords) accepts any
/// argument object; richer validation stays the plugin's job.
/// Rejection is `-32602` before the call reaches the plugin.
fn validate_tool_arguments(
    plugin_id: &str,
    tool: &PluginToolDefinition,
    arguments: &Value,
) -> Result<()> {
    let Some(schema) = &tool.input_schema else {
        return Ok(());
    };
    let invalid = |message: String| PluginError::Rpc {
        plugin: plugin_id.to_string(),
        code: -32602,
        message,
    };
    let Some(arguments) = arguments.as_object() else {
        return Err(invalid("tool arguments must be a JSON object".to_string()));
    };
    let Some(schema) = schema.as_object() else {
        return Ok(());
    };
    if let Some(required) = schema.get("required").and_then(Value::as_array) {
        for name in required.iter().filter_map(Value::as_str) {
            if !arguments.contains_key(name) {
                return Err(invalid(format!(
                    "tool '{}' requires argument '{}'",
                    echo_capped(&tool.name),
                    echo_capped(name)
                )));
            }
        }
    }
    let properties = schema.get("properties").and_then(Value::as_object);
    if schema.get("additionalProperties") == Some(&Value::Bool(false)) {
        let unknown: Vec<&str> = arguments
            .keys()
            .map(String::as_str)
            .filter(|name| !properties.is_some_and(|properties| properties.contains_key(*name)))
            .collect();
        if !unknown.is_empty() {
            let known = match properties {
                Some(properties) if !properties.is_empty() => {
                    join_first_sorted_names(properties.keys().map(String::as_str).collect())
                }
                _ => "none".to_string(),
            };
            return Err(invalid(format!(
                "unknown argument(s) for tool '{}': {} (known: {known})",
                echo_capped(&tool.name),
                join_first_sorted_names(unknown)
            )));
        }
    }
    if let Some(properties) = properties {
        for (name, value) in arguments {
            let Some(declared) = properties
                .get(name)
                .and_then(Value::as_object)
                .and_then(|property| property.get("type"))
            else {
                continue;
            };
            let names = schema_type_names(declared).unwrap_or_default();
            if !names
                .iter()
                .any(|expected| json_type_matches(value, expected))
            {
                return Err(invalid(format!(
                    "argument '{}' for tool '{}' must be {}, got {}",
                    echo_capped(name),
                    echo_capped(&tool.name),
                    names
                        .iter()
                        .map(|expected| echo_capped(expected))
                        .collect::<Vec<_>>()
                        .join(" or "),
                    json_type_name(value)
                )));
            }
        }
    }
    Ok(())
}

/// Strictly parse and validate every declaration in an
/// `initialize` result. Absent collections mean none; a present
/// but invalid collection, entry, or field fails startup rather
/// than being dropped, defaulted, or truncated. Unknown
/// top-level keys, hook names, and capabilities fail startup,
/// and `capabilities` must exactly match the non-empty
/// collections (absent means the empty set). The total
/// serialized size of all declaration fields is capped before
/// any entry is parsed.
fn parse_initialize_declarations(
    plugin_id: &str,
    value: &Value,
    requested: &HashSet<String>,
) -> Result<InitializeDeclarations> {
    let Some(object) = value.as_object() else {
        return Err(invalid_declaration(
            plugin_id,
            "result must be an object".to_string(),
        ));
    };
    // Unknown top-level keys fail startup: a typo'd collection
    // name (`toolz`, `usageSource`) must not silently declare
    // nothing. Checked before the size cap so the error names
    // the key however large its value is.
    for key in object.keys() {
        if !matches!(
            key.as_str(),
            "protocolVersion"
                | "capabilities"
                | "tools"
                | "hooks"
                | "usageSources"
                | "tunnelProviders"
                | "providers"
                | "worktreeManager"
        ) {
            return Err(invalid_declaration(
                plugin_id,
                format!(
                    "unknown top-level key '{}' in initialize result",
                    echo_capped(key)
                ),
            ));
        }
    }
    // Capped counting walk per field with the remaining
    // budget: traversal aborts as soon as the total passes
    // the cap (and no map key is ever cloned to measure
    // it), so a hostile multi-megabyte declaration costs a
    // bounded prefix walk, not a full recursive measure.
    let mut total = 0usize;
    for field in [
        "capabilities",
        "tools",
        "hooks",
        "usageSources",
        "tunnelProviders",
        "providers",
        "worktreeManager",
    ] {
        if let Some(declared) = value.get(field) {
            let remaining = MAX_DECLARATIONS_BYTES - total;
            total += agents_core::serialized_len_capped(declared, remaining);
            if total > MAX_DECLARATIONS_BYTES {
                return Err(invalid_declaration(
                    plugin_id,
                    format!("declarations total exceeds {MAX_DECLARATIONS_BYTES} bytes (1 MiB)"),
                ));
            }
        }
    }

    let capabilities =
        parse_name_list(plugin_id, value, "capabilities", MAX_DECLARED_CAPABILITIES)?;
    for capability in &capabilities {
        if !KNOWN_CAPABILITIES.contains(&capability.as_str()) {
            return Err(invalid_declaration(
                plugin_id,
                format!(
                    "capabilities names unknown capability '{capability}' (known: {})",
                    KNOWN_CAPABILITIES.join(", ")
                ),
            ));
        }
    }
    let hooks = parse_name_list(plugin_id, value, "hooks", MAX_DECLARED_HOOKS)?;
    for hook in &hooks {
        if !KNOWN_HOOKS.contains(&hook.as_str()) {
            return Err(invalid_declaration(
                plugin_id,
                format!(
                    "hooks names unknown hook '{hook}' (known: {})",
                    KNOWN_HOOKS.join(", ")
                ),
            ));
        }
    }

    let tools: Vec<PluginToolDefinition> =
        parse_declaration_collection(plugin_id, value, "tools", MAX_DECLARED_TOOLS)?;
    check_unique_ids(plugin_id, "tools", tools.iter().map(|t| t.name.as_str()))?;
    for (index, tool) in tools.iter().enumerate() {
        let field = format!("tools[{index}]");
        validate_declared_name(plugin_id, &format!("{field}.name"), &tool.name)?;
        validate_declared_text(
            plugin_id,
            &format!("{field}.description"),
            Some(&tool.description),
            false,
        )?;
        if let Some(schema) = &tool.input_schema {
            validate_tool_input_schema(plugin_id, &field, schema)?;
            if agents_core::serialized_len_capped(schema, MAX_TOOL_INPUT_SCHEMA_BYTES)
                > MAX_TOOL_INPUT_SCHEMA_BYTES
            {
                return Err(invalid_declaration(
                    plugin_id,
                    format!(
                        "{field}.inputSchema exceeds {MAX_TOOL_INPUT_SCHEMA_BYTES} bytes (64 KiB)"
                    ),
                ));
            }
        }
        validate_required_permissions(plugin_id, &field, &tool.required_permissions, requested)?;
    }

    let usage_sources: Vec<PluginUsageSource> =
        parse_declaration_collection(plugin_id, value, "usageSources", MAX_DECLARED_USAGE_SOURCES)?;
    check_unique_ids(
        plugin_id,
        "usageSources",
        usage_sources.iter().map(|s| s.id.as_str()),
    )?;
    for (index, source) in usage_sources.iter().enumerate() {
        let field = format!("usageSources[{index}]");
        validate_declared_name(plugin_id, &format!("{field}.id"), &source.id)?;
        validate_declared_text(
            plugin_id,
            &format!("{field}.name"),
            source.name.as_deref(),
            true,
        )?;
        validate_declared_text(
            plugin_id,
            &format!("{field}.description"),
            source.description.as_deref(),
            false,
        )?;
        validate_required_permissions(plugin_id, &field, &source.required_permissions, requested)?;
    }

    let tunnel_providers: Vec<PluginTunnelProvider> = parse_declaration_collection(
        plugin_id,
        value,
        "tunnelProviders",
        MAX_DECLARED_TUNNEL_PROVIDERS,
    )?;
    check_unique_ids(
        plugin_id,
        "tunnelProviders",
        tunnel_providers.iter().map(|p| p.id.as_str()),
    )?;
    for (index, provider) in tunnel_providers.iter().enumerate() {
        let field = format!("tunnelProviders[{index}]");
        validate_declared_name(plugin_id, &format!("{field}.id"), &provider.id)?;
        validate_declared_text(
            plugin_id,
            &format!("{field}.label"),
            provider.label.as_deref(),
            true,
        )?;
        validate_declared_text(
            plugin_id,
            &format!("{field}.description"),
            provider.description.as_deref(),
            false,
        )?;
        validate_docs_url(
            plugin_id,
            &format!("{field}.docsUrl"),
            provider.docs_url.as_deref(),
        )?;
        validate_required_permissions(
            plugin_id,
            &field,
            &provider.required_permissions,
            requested,
        )?;
    }

    let providers: Vec<PluginProviderContribution> =
        parse_declaration_collection(plugin_id, value, "providers", MAX_DECLARED_PROVIDERS)?;
    check_unique_ids(
        plugin_id,
        "providers",
        providers.iter().map(|p| p.id.as_str()),
    )?;
    for (index, provider) in providers.iter().enumerate() {
        let field = format!("providers[{index}]");
        validate_declared_name(plugin_id, &format!("{field}.id"), &provider.id)?;
        validate_declared_text(
            plugin_id,
            &format!("{field}.label"),
            provider.label.as_deref(),
            true,
        )?;
        validate_declared_text(
            plugin_id,
            &format!("{field}.description"),
            provider.description.as_deref(),
            false,
        )?;
        validate_docs_url(
            plugin_id,
            &format!("{field}.docsUrl"),
            provider.docs_url.as_deref(),
        )?;
        validate_required_permissions(
            plugin_id,
            &field,
            &provider.required_permissions,
            requested,
        )?;
    }

    // `worktreeManager: null` stays the explicit "none" the
    // runtime has always accepted; any other non-object fails.
    let worktree_manager: Option<PluginWorktreeManager> = match value.get("worktreeManager") {
        None | Some(Value::Null) => None,
        Some(entry) => {
            reject_null_fields(plugin_id, "worktreeManager", entry)?;
            let manager: PluginWorktreeManager = PluginWorktreeManager::deserialize(entry)
                .map_err(|e| {
                    invalid_declaration(
                        plugin_id,
                        format!(
                            "worktreeManager is invalid: {}",
                            echo_capped(&e.to_string())
                        ),
                    )
                })?;
            validate_required_permissions(
                plugin_id,
                "worktreeManager",
                &manager.required_permissions,
                requested,
            )?;
            Some(manager)
        }
    };

    // `capabilities` is the summary of the collections, so it
    // must match them exactly: a capability with no collection
    // behind it, and a collection with no capability naming
    // it, are both declaration bugs. Checked last so a
    // malformed collection reports its own error first.
    // Absent `capabilities` is the empty set, so a plugin
    // declaring anything must name it.
    let mut expected: Vec<&str> = Vec::new();
    if !tools.is_empty() {
        expected.push("tools");
    }
    if !hooks.is_empty() {
        expected.push("hooks");
    }
    if !usage_sources.is_empty() {
        expected.push("usage");
    }
    if !tunnel_providers.is_empty() {
        expected.push("tunnel");
    }
    if worktree_manager.is_some() {
        expected.push("worktree");
    }
    if !providers.is_empty() {
        expected.push("provider");
    }
    let declared: HashSet<&str> = capabilities.iter().map(String::as_str).collect();
    if declared != expected.iter().copied().collect::<HashSet<_>>() {
        return Err(invalid_declaration(
            plugin_id,
            format!(
                "capabilities {capabilities:?} do not match the declared collections {expected:?}"
            ),
        ));
    }

    Ok(InitializeDeclarations {
        tools,
        hooks,
        usage_sources,
        tunnel_providers,
        worktree_manager,
        providers,
    })
}

struct HookJob {
    name: String,
    payload: Value,
    /// Hook epoch at dispatch (see
    /// `PluginManager::hook_epoch`): the worker drops the
    /// job instead of delivering it once the epoch has
    /// moved — a plugin generation started, or a shutdown
    /// began, after the event was queued.
    epoch: u64,
    request_timeout: Duration,
    write_timeout: Duration,
    /// Retained-byte reservation against
    /// [`MAX_HOOK_QUEUE_RETAINED_BYTES`], released when
    /// the job is dropped: after the worker finishes it,
    /// when the worker drops it as stale, when a refused
    /// dispatch drops it unsent, or when the queue is
    /// torn down with jobs still in it.
    _charge: HookQueueCharge,
}

/// RAII reservation in the hook queue's retained-byte
/// budget. `try_reserve` is a CAS loop so concurrent
/// dispatchers cannot jointly overrun the budget; the
/// counter only ever holds reservations that fit, so it
/// never exceeds the budget.
struct HookQueueCharge {
    counter: Arc<AtomicUsize>,
    bytes: usize,
}

impl HookQueueCharge {
    fn try_reserve(counter: &Arc<AtomicUsize>, bytes: usize) -> Option<Self> {
        let mut current = counter.load(Ordering::SeqCst);
        loop {
            if bytes > MAX_HOOK_QUEUE_RETAINED_BYTES.saturating_sub(current) {
                return None;
            }
            match counter.compare_exchange_weak(
                current,
                current + bytes,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => {
                    return Some(HookQueueCharge {
                        counter: counter.clone(),
                        bytes,
                    })
                }
                Err(actual) => current = actual,
            }
        }
    }
}

impl Drop for HookQueueCharge {
    fn drop(&mut self) {
        self.counter.fetch_sub(self.bytes, Ordering::SeqCst);
    }
}

/// Count one dropped hook event and return the log line
/// to emit, coalesced: the first drop and every 1000th
/// log, carrying the running total. Shared by
/// `dispatch_hook` refusals and the worker's stale-epoch
/// drops so both coalesce into one count.
fn note_hook_drop(dropped_counter: &AtomicU64, hook: &str, reason: &str) -> Option<String> {
    let dropped = dropped_counter.fetch_add(1, Ordering::SeqCst) + 1;
    if dropped == 1 || dropped.is_multiple_of(1000) {
        Some(format!(
            "daemon: plugin hook '{}' dropped: {reason} ({dropped} dropped total)",
            log_field(hook)
        ))
    } else {
        None
    }
}

fn log_hook_drop(dropped_counter: &AtomicU64, hook: &str, reason: &str) {
    if let Some(line) = note_hook_drop(dropped_counter, hook, reason) {
        eprintln!("{line}");
    }
}

/// Invoke `hook` on every running plugin that declared it and
/// holds the `workspace.read` grant, with bounded
/// concurrency ([`MAX_CONCURRENT_HOOK_INVOCATIONS`] at a
/// time, the rest queued — spawning every target at once
/// cloned the payload per plugin and retained one result
/// per plugin). Results are sorted by plugin id. Ungranted
/// plugins are skipped, not errored. With `retain_results`
/// the caller keeps the successful values, so they share
/// the aggregate retained budget
/// ([`MAX_PLUGIN_HOOK_LIST_RETAINED_BYTES`], charged in
/// completion order; an over-budget result becomes an
/// error entry in its slot and is dropped at once).
/// Without it (the queued worker, which only logs
/// failures) each successful value is dropped on
/// completion and replaced by `Null`, so a dispatch never
/// accumulates results nobody reads and delivery is never
/// refused by the retained budget. With `epoch` (the
/// queued worker's dispatch stamp) each invocation
/// rechecks it before writing: a generation that started
/// after the job was dequeued — while target collection
/// or an earlier plugin's invocation awaited — must not
/// receive the stale event, so that invocation is
/// skipped silently instead of erroring.
async fn emit_hook_to_plugins(
    plugins: &Mutex<BTreeMap<String, Arc<PluginProcess>>>,
    hook: &str,
    payload: Value,
    request_timeout: Duration,
    write_timeout: Duration,
    retain_results: bool,
    epoch: Option<(Arc<AtomicU64>, u64)>,
) -> Vec<(String, Result<Value>)> {
    let processes: Vec<_> = plugins.lock().await.values().cloned().collect();
    let mut targets = Vec::new();
    for process in processes {
        if !process.granted.contains(HOOK_REQUIRED_PERMISSION) {
            continue;
        }
        let declared = {
            let inner = process.lock_inner().await;
            inner.status == PluginStatus::Running
                && inner.declarations.hooks.iter().any(|h| h == hook)
        };
        if declared {
            targets.push(process);
        }
    }
    targets.sort_by(|a, b| a.id.cmp(&b.id));
    // Queued invocations hold only the shared payload; the
    // per-plugin clone happens inside the future, so it is
    // made only once a concurrency slot frees and at most
    // `MAX_CONCURRENT_HOOK_INVOCATIONS` clones (and
    // in-flight results) exist at once.
    let hook: Arc<str> = Arc::from(hook);
    let payload = Arc::new(payload);
    let invocations: Vec<_> = targets
        .into_iter()
        .map(|process| {
            let hook = hook.clone();
            let payload = payload.clone();
            let epoch = epoch.clone();
            async move {
                if let Some((current_epoch, stamped_epoch)) = &epoch {
                    if current_epoch.load(Ordering::SeqCst) != *stamped_epoch {
                        return (process.id.clone(), Ok(Value::Null));
                    }
                }
                let result = request_process(
                    &process,
                    "plugin.hook.invoke",
                    json!({ "name": &*hook, "payload": (*payload).clone() }),
                    request_timeout,
                    write_timeout,
                    None,
                    None,
                )
                .await
                .and_then(|(result, _result_guard)| {
                    // Charge holds through the cap check; the
                    // dispatch's aggregate retained budget
                    // accounts the result from here.
                    check_serialized_cap(
                        &process.id,
                        &result,
                        MAX_PLUGIN_CONTRIBUTION_RESULT_BYTES,
                        -32000,
                        "hook result exceeds the 1 MiB serialized cap",
                    )?;
                    Ok(result)
                });
                (process.id.clone(), result)
            }
        })
        .collect();
    // Aggregate retained budget, charged in completion
    // order as each invocation lands (see
    // `MAX_PLUGIN_HOOK_LIST_RETAINED_BYTES`): an
    // over-budget result is replaced by its error entry
    // and dropped before a queued invocation starts, so
    // the dispatch accumulates at most the budget plus
    // the bounded in-flight results — never one near-cap
    // (and, node-dense, many-times-larger retained)
    // result per plugin. No total deadline: a queued
    // invocation still gets its own request timeout once
    // it starts, as every target did when all ran at once.
    let mut retained_bytes = 0usize;
    let results = run_bounded_until(
        invocations,
        MAX_CONCURRENT_HOOK_INVOCATIONS,
        None,
        move |_slot, (plugin_id, result)| match result {
            Err(e) => (plugin_id, Err(e)),
            Ok(_value) if !retain_results => (plugin_id, Ok(Value::Null)),
            Ok(value) => {
                let remaining = MAX_PLUGIN_HOOK_LIST_RETAINED_BYTES - retained_bytes;
                let charged = agents_core::retained_len_capped(&value, remaining);
                if charged > remaining {
                    return (
                        plugin_id.clone(),
                        Err(PluginError::Rpc {
                            plugin: plugin_id,
                            code: -32000,
                            message: "hook result dropped: dispatch exceeds the 4 MiB \
                                      aggregate retained cap"
                                .to_string(),
                        }),
                    );
                }
                retained_bytes += charged;
                (plugin_id, Ok(value))
            }
        },
    )
    .await;
    results
        .into_iter()
        .map(|entry| entry.expect("hook dispatch has no total deadline"))
        .collect()
}

/// Bounded hook worker: jobs run one at a time (hook order is
/// preserved), plugins within a job run with bounded
/// concurrency. Results are not retained — only failures
/// are logged, never fatal. A job whose epoch stamp is
/// stale (a plugin generation started, or a shutdown
/// began, after it was queued) is dropped with the
/// coalesced drop log instead of being delivered to a
/// generation that did not exist at dispatch; dropping it
/// releases its retained-byte charge.
async fn hook_worker(
    plugins: Arc<Mutex<BTreeMap<String, Arc<PluginProcess>>>>,
    mut rx: mpsc::Receiver<HookJob>,
    hook_epoch: Arc<AtomicU64>,
    hook_dropped: Arc<AtomicU64>,
) {
    while let Some(job) = rx.recv().await {
        if job.epoch != hook_epoch.load(Ordering::SeqCst) {
            log_hook_drop(
                &hook_dropped,
                &job.name,
                "stale epoch (plugin generation changed since dispatch)",
            );
            continue;
        }
        for (plugin_id, result) in emit_hook_to_plugins(
            &plugins,
            &job.name,
            job.payload,
            job.request_timeout,
            job.write_timeout,
            false,
            Some((hook_epoch.clone(), job.epoch)),
        )
        .await
        {
            if let Err(e) = result {
                eprintln!(
                    "daemon: plugin '{}' hook '{}' failed: {}",
                    log_field(&plugin_id),
                    log_field(&job.name),
                    log_field(&e.to_string())
                );
            }
        }
    }
}

/// Stop one plugin generation: invalidate its readers first
/// (generation bump), fail pending requests at once, write
/// the `shutdown` notification with a bounded deadline, wait
/// a short grace, then group-kill. The group is killed even
/// when the leader exits on `shutdown`, so grandchildren it
/// spawned do not outlive it. The caller must hold
/// `process.lifecycle`. `terminal` marks a `shutdown_all`
/// stop that auto-restart must not resurrect; internal
/// teardowns (restart, respawn, failed initialize) pass
/// `false`.
async fn shutdown_process_inner_locked(
    process: Arc<PluginProcess>,
    write_timeout: Duration,
    terminal: bool,
) {
    if terminal {
        process.terminal.store(true, Ordering::SeqCst);
    }
    // Invalidate host-callback validity before the bump, so
    // no commit check can pass once teardown begins.
    process.running_generation.store(0, Ordering::SeqCst);
    let generation = process.generation.fetch_add(1, Ordering::SeqCst) + 1;
    let (mut child, pid, pending) = {
        let mut inner = process.lock_inner().await;
        inner.status = PluginStatus::Stopped;
        let pending: Vec<Pending> = process.drain_pending();
        (inner.child.take(), inner.pid, pending)
    };
    // Armed until the final group-kill below: aborting this
    // future across the shutdown-frame write or the exit
    // grace must group-kill, not just drop the leader handle
    // into `kill_on_drop` and orphan grandchildren (a later
    // shutdown sees no child and will not kill the stored
    // pid). Declared after `child`, so on abort it drops
    // first, while the pid still names our group. Only armed
    // when the leader was still ours: with no child, a stored
    // pid could name an unrelated reused group.
    let had_child = child.is_some();
    let group_pid = if had_child {
        pid.or_else(|| child.as_ref().and_then(|c| c.id()))
    } else {
        None
    };
    let mut abort_guard = ShutdownAbortGuard {
        process: process.clone(),
        generation,
        pid: group_pid,
        armed: had_child,
    };
    // Never queue behind a wedged write for the shutdown
    // frame: if a writer holds stdin, skip the frame (the
    // group-kill below still lands) and leave the tagged
    // stream for the next spawn to replace.
    let stdin = process
        .stdin
        .try_lock()
        .ok()
        .and_then(|mut guard| guard.take())
        .map(|(_, _, stdin)| stdin);
    for pending in pending {
        let _ = pending
            .tx
            .send(Err((-32000, "plugin shutting down".to_string())));
    }
    // A poisoned stream may hold a partial frame; appending the
    // shutdown frame would corrupt both. Skip the write and go
    // straight to drop/kill.
    let poisoned = process.write_poisoned_generation.load(Ordering::SeqCst) == generation - 1;
    if let Some(mut stdin) = stdin.filter(|_| !poisoned) {
        // Bounded: a plugin that stopped reading stdin (pipe full)
        // must not wedge shutdown behind this write.
        let deadline = write_timeout.min(Duration::from_secs(1));
        let write = async {
            stdin
                .write_all(b"{\"jsonrpc\":\"2.0\",\"method\":\"shutdown\",\"params\":{}}\n")
                .await?;
            stdin.flush().await
        };
        let _ = tokio::time::timeout(deadline, write).await;
        drop(stdin);
    }
    // Only group-kill when the leader was still ours at shutdown
    // start: it was reaped by us just now, so the pid cannot
    // have been reused yet, and grandchildren die with it. When
    // the child is already gone (crash path killed the group and
    // cleared the pid), a stored pid could name an unrelated
    // reused group — never kill it.
    if let Some(child) = child.as_mut() {
        if tokio::time::timeout(Duration::from_secs(2), child.wait())
            .await
            .is_err()
        {
            kill_process_group(group_pid);
            let _ = child.start_kill();
            let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
        }
    }
    if had_child {
        kill_process_group(group_pid);
    }
    // The group-kill has landed; an abort across the final
    // `inner` lock await below has nothing left to orphan
    // (the stored pid is cleared by the next shutdown's
    // generation check if this one never reaches it).
    abort_guard.disarm();
    let mut inner = process.lock_inner().await;
    if process.generation.load(Ordering::SeqCst) == generation {
        inner.pid = None;
    }
}

/// A generation's stdout reader reached EOF (or an oversize
/// line). Only the current generation may change status, fail
/// pending requests, or kill the process group: a stale
/// reader — a grandchild that held the old pipe open past a
/// respawn — must not mark the new generation crashed, drain
/// its requests, or group-kill its pid when the pipe finally
/// closes.
/// `kill_reason` is set when the reader stopped on a line it
/// must not parse (oversize, or parse expansion past the
/// shared budget): group-kill the plugin and record why,
/// instead of treating it as a clean stdout close.
async fn reader_exited(process: &Arc<PluginProcess>, generation: u64, kill_reason: Option<&str>) {
    if let Some(reason) = kill_reason {
        let taken = {
            let mut inner = process.lock_inner().await;
            if process.generation.load(Ordering::SeqCst) != generation {
                None
            } else {
                inner.last_error = Some(reason.to_string());
                Some((inner.child.take(), inner.pid.take()))
            }
        };
        if let Some((mut child, pid)) = taken {
            // Group-kill + reap outside the lock so status and
            // shutdown are not wedged behind the wait.
            kill_process_group(pid.or_else(|| child.as_ref().and_then(|c| c.id())));
            if let Some(child) = child.as_mut() {
                let _ = child.start_kill();
                let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
            }
        }
    }
    // Crash path: group-kill now, while the pid still names
    // our leader's group, then forget it. Keeping the pid for
    // a later shutdown risks SIGKILLing an unrelated group
    // after pid reuse in a long-lived daemon. A clean
    // shutdown bumps the generation first and owns its own
    // group-kill, so only a still-current generation whose
    // leader was running (or still initializing) is a crash.
    let stdin_present = process
        .lock_stdin()
        .await
        .as_ref()
        .is_some_and(|(tag, _, _)| *tag == generation);
    let (crash_pid, mut crash_child, pending) = {
        let mut inner = process.lock_inner().await;
        if process.generation.load(Ordering::SeqCst) != generation {
            return;
        }
        let crash_pid = if inner.status == PluginStatus::Running
            || (inner.status == PluginStatus::Stopped && stdin_present)
        {
            inner.status = PluginStatus::Crashed;
            process.running_generation.store(0, Ordering::SeqCst);
            if inner.last_error.is_none() {
                inner.last_error = Some("plugin stdout closed".to_string());
            }
            inner.pid.take()
        } else {
            None
        };
        // Take the child handle on the crash path too: leaving
        // it for a later list/restart/shutdown kept a zombie
        // per crashed plugin indefinitely in a daemon nobody
        // polls. Reaped below, outside the lock.
        let crash_child = if crash_pid.is_some() || inner.status == PluginStatus::Crashed {
            inner.child.take()
        } else {
            None
        };
        let pending: Vec<Pending> = process
            .lock_pending()
            .extract_if(|_, pending| pending.generation == generation)
            .map(|(_, pending)| pending)
            .collect();
        (crash_pid, crash_child, pending)
    };
    kill_process_group(crash_pid);
    if let Some(child) = crash_child.as_mut() {
        let _ = child.start_kill();
        let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
    }
    for pending in pending {
        let _ = pending
            .tx
            .send(Err((-32000, "plugin process exited".to_string())));
    }
}

/// Resolve a manifest command program. An explicit path
/// (absolute, or relative to the plugin directory) is the
/// plugin's own executable and passes through — spawn fails
/// visibly if it is missing/non-executable. A bare name must
/// resolve through the trusted PATH (absolute entries only);
/// `None` fails the start instead of falling back to a
/// bare-name search the plugin cwd or a relative PATH entry
/// could steer.
fn resolve_program(directory: &Path, program: &str) -> Option<PathBuf> {
    let path = Path::new(program);
    if path.is_absolute() {
        Some(path.to_path_buf())
    } else if program.contains('/') {
        Some(directory.join(path))
    } else {
        agents_core::subprocess::resolve_trusted_program(program)
    }
}

async fn write_line(
    process: &Arc<PluginProcess>,
    line: &str,
    timeout: Duration,
    generation: u64,
    authority: Option<&agents_core::AuthorityEpochSnapshot>,
) -> Result<()> {
    // Refuse a stale caller before queueing on the stdin
    // lock, and recheck under it below: the lock wait (up
    // to the write timeout behind a wedged writer) is
    // exactly where an eviction lands.
    check_authority(&process.id, authority)?;
    // The stdin lock alone serializes frames; `inner` is
    // never held across the write, so a plugin that stopped
    // reading cannot wedge status/shutdown/pending behind
    // the write timeout. Generation + poison are checked
    // before and rechecked under the stdin lock (the tag
    // must still be this generation's stream).
    let mut guard = match tokio::time::timeout(timeout, process.lock_stdin()).await {
        Ok(guard) => guard,
        Err(_) => {
            return Err(PluginError::Timeout {
                plugin: process.id.clone(),
                millis: timeout.as_millis() as u64,
            })
        }
    };
    if process.generation.load(Ordering::SeqCst) != generation
        || guard.as_ref().is_some_and(|(tag, _, _)| *tag != generation)
    {
        return Err(PluginError::NotRunning {
            plugin: process.id.clone(),
            message: "plugin generation superseded".to_string(),
        });
    }
    if process.write_poisoned_generation.load(Ordering::SeqCst) == generation {
        return Err(PluginError::NotRunning {
            plugin: process.id.clone(),
            message: "stdin poisoned by a cancelled write".to_string(),
        });
    }
    // Final epoch predicate, synchronous with the write
    // below (no await between this check and `write_all`
    // starting): a refusal here writes nothing, poisons
    // nothing, and kills nothing — the stream stays usable
    // for every other caller.
    check_authority(&process.id, authority)?;
    let Some((_, pid, stdin)) = guard.as_mut() else {
        return Err(PluginError::NotRunning {
            plugin: process.id.clone(),
            message: "stdin closed".to_string(),
        });
    };
    // RAII: if this write future is cancelled mid-frame, the
    // pipe may hold a partial frame. Poison the stream and
    // kill the process group (same posture as write error /
    // timeout below) so the next frame cannot append to the
    // fragment and corrupt both.
    // Capture this generation's pid with its stream: the
    // error/timeout kills below (and the guard's) may only
    // ever target this group, never a successor a respawn
    // published while this write was wedged on the lock.
    let pid = *pid;
    let mut write_guard = WriteGuard::new(process.clone(), generation, pid);
    let mut frame = Vec::with_capacity(line.len() + 1);
    frame.extend_from_slice(line.as_bytes());
    frame.push(b'\n');
    let write = async {
        stdin.write_all(&frame).await?;
        stdin.flush().await
    };
    let result = tokio::time::timeout(timeout, write).await;
    write_guard.armed = false;
    match result {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => {
            // A failed write may leave a partial frame in the
            // pipe; the next frame would append to it and both
            // would be lost. Kill the process instead of reusing
            // a corrupt stream — the reader EOF path settles
            // status/pending and auto-restart may respawn.
            kill_process_group(pid);
            *guard = None;
            Err(PluginError::Io {
                plugin: process.id.clone(),
                message: e.to_string(),
            })
        }
        Err(_) => {
            // Timed-out write: same partial-frame corruption.
            kill_process_group(pid);
            *guard = None;
            Err(PluginError::Timeout {
                plugin: process.id.clone(),
                millis: timeout.as_millis() as u64,
            })
        }
    }
}

/// Is `generation` still the current, running generation?
/// Both halves under one `inner` hold: a callback blocked
/// acquiring `inner` while a stop/restart completes must not
/// be admitted by the successor's `Running` status, and a
/// generation that stopped (or crashed) without a successor
/// must not dispatch either.
async fn generation_running(process: &Arc<PluginProcess>, generation: u64) -> bool {
    let inner = process.lock_inner().await;
    process.generation.load(Ordering::SeqCst) == generation && inner.status == PluginStatus::Running
}

async fn handle_plugin_line(
    process: &Arc<PluginProcess>,
    generation: u64,
    host: Option<Arc<dyn PluginHost>>,
    settings: Option<PluginSettingsStore>,
    parse_budget: &Arc<agents_core::parse_budget::ParseBudget>,
    line: &str,
    parsed: Option<Value>,
) {
    // A stale generation's output is dropped whole: no host
    // callbacks, no settings writes, no pending resolution,
    // no log or malformed accounting against its successor.
    if process.generation.load(Ordering::SeqCst) != generation {
        return;
    }
    let mut value: Value = match parsed {
        Some(v) => v,
        None => {
            // Reader already failed to parse this line;
            // reparse only to name the error for the log.
            let e = serde_json::from_str::<Value>(line).unwrap_err();
            let mut inner = process.lock_inner().await;
            if process.generation.load(Ordering::SeqCst) != generation {
                return;
            }
            inner.malformed_lines += 1;
            drop(inner);
            process.log_bucketed(|| format!("malformed stdout line ignored: {e}"));
            return;
        }
    };
    // Strict envelope types: a non-object frame, a wrong-typed
    // method/id/params, or a jsonrpc version this host does not
    // speak is malformed — never reinterpreted as a response or
    // a notification by falling through the type checks.
    let malformed = |process: &Arc<PluginProcess>| {
        let process = process.clone();
        async move {
            let mut inner = process.lock_inner().await;
            if process.generation.load(Ordering::SeqCst) == generation {
                inner.malformed_lines += 1;
            }
            drop(inner);
            process.log_bucketed(|| {
                "malformed stdout line ignored: invalid JSON-RPC envelope".to_string()
            });
        }
    };
    if !value.is_object()
        || value
            .get("jsonrpc")
            .is_some_and(|v| v.as_str() != Some("2.0"))
        || value
            .get("method")
            .is_some_and(|m| !m.is_string() || m.as_str().is_some_and(|m| m.len() > 128))
        || value
            .get("id")
            .is_some_and(|id| !(id.is_number() || id.as_str().is_some_and(|id| id.len() <= 256)))
        || value
            .get("params")
            .is_some_and(|p| !(p.is_object() || p.is_array()))
    {
        malformed(process).await;
        return;
    }
    let id = value.get("id").cloned();
    // Method is capped at 128 bytes by the envelope check
    // above; owning it lets `params` move out of the frame
    // tree instead of cloning the whole subtree (a
    // `host.settings.set` settings object rode that clone,
    // then cloned again for the echo).
    let method_owned = value
        .get("method")
        .and_then(|m| m.as_str())
        .map(str::to_string);
    if let Some(method) = method_owned.as_deref() {
        // Plugin → host request or notification.
        let mut params = value
            .as_object_mut()
            .and_then(|object| object.remove("params"))
            .unwrap_or(Value::Null);
        if id.is_none() {
            if method == "plugin.log" || method == "plugin.event" {
                if !params.is_object() {
                    malformed(process).await;
                    return;
                }
                if process.generation.load(Ordering::SeqCst) == generation {
                    process.log_bucketed(|| {
                        format!(
                            "{method}: {}",
                            format_params_capped(&params, MAX_LOG_LINE_BYTES)
                        )
                    });
                }
            }
            return;
        }
        // Re-check before dispatching a host callback, with
        // generation and status read under one `inner` hold:
        // this task may have blocked acquiring `inner` while
        // a stop/restart completed, and the successor's
        // `Running` must never admit a stale generation's
        // callback. No host callbacks before initialize
        // completes either: status is Stopped until
        // declarations validate, and a plugin must not reach
        // host services (or write settings) from a generation
        // that may still fail initialization.
        let (current, running) = {
            let inner = process.lock_inner().await;
            (
                process.generation.load(Ordering::SeqCst) == generation,
                inner.status == PluginStatus::Running,
            )
        };
        if !current {
            return;
        }
        if !running {
            let response = json!({"jsonrpc":"2.0","id":id,"error":{"code":-32000,"message":"plugin is not initialized yet"}});
            let _ = write_line(
                process,
                &response.to_string(),
                Duration::from_secs(10),
                generation,
                None,
            )
            .await;
            return;
        }
        // The host-callback token bucket was charged in the
        // reader before this task spawned (unknown/denied
        // methods count too: they still cost reader work);
        // excess callbacks already got a rate_limited reply
        // there and never reach this handler.
        let response = match host_method_permission(method) {
            None => {
                json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":format!("unknown host method '{}'", echo_capped(method))}})
            }
            Some(permission) if !process.granted.contains(permission) => {
                json!({"jsonrpc":"2.0","id":id,"error":{"code":-32003,"message":format!("permission denied: plugin was not granted '{permission}'")}})
            }
            Some(_) if method == "host.settings.get" || method == "host.settings.set" => {
                // Served by the runtime itself: a plugin only ever
                // reaches its own settings file.
                let result = match &settings {
                    None => Err(PluginError::Io {
                        plugin: process.id.clone(),
                        message: "plugin settings storage unavailable (no core home)".to_string(),
                    }),
                    Some(store) if method == "host.settings.get" => {
                        // Recheck immediately before dispatch:
                        // the callback is not registered for
                        // cancellation, so a stop/restart that
                        // landed after the gate above must be
                        // caught here, not by the reply write.
                        if generation_running(process, generation).await {
                            store
                                .get_async(&process.id)
                                .await
                                .map(|settings| json!({ "settings": settings }))
                        } else {
                            Err(PluginError::NotRunning {
                                plugin: process.id.clone(),
                                message: "plugin generation superseded".to_string(),
                            })
                        }
                    }
                    Some(store) => {
                        // Borrowed 64 KiB pre-cap on the
                        // settings subtree before it moves out
                        // of params: an over-cap (or non-object)
                        // value refuses with the exact -32602
                        // `set` reports, never copied first.
                        match validate_plugin_settings_borrowed(
                            &process.id,
                            params.get("settings").unwrap_or(&Value::Null),
                        ) {
                            Err(e) => Err(e),
                            Ok(()) => {
                                let value = params
                                    .as_object_mut()
                                    .and_then(|object| object.remove("settings"))
                                    .unwrap_or(Value::Null);
                                // The generation/Running recheck
                                // runs inside the blocking closure,
                                // immediately before the write: a
                                // stop/restart while the write sat
                                // in the blocking queue must not
                                // let the stale settings change
                                // land. The write returns the
                                // settings for the echo, so no
                                // echo clone is kept either.
                                let callback_process = process.clone();
                                store
                                    .set_async_if(&process.id, value, move || {
                                        callback_process.generation.load(Ordering::SeqCst)
                                            == generation
                                            && callback_process.inner.blocking_lock().status
                                                == PluginStatus::Running
                                    })
                                    .await
                                    .map(|settings| json!({ "settings": settings }))
                            }
                        }
                    }
                };
                match result {
                    Ok(result) => json!({"jsonrpc":"2.0","id":id,"result":result}),
                    Err(e) => {
                        let (code, message) = match &e {
                            PluginError::Rpc { code, message, .. } => {
                                (*code, bounded_plugin_error(message))
                            }
                            _ => (-32000, bounded_plugin_error(&e.to_string())),
                        };
                        json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})
                    }
                }
            }
            Some(_) => match &host {
                None => {
                    json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"host services unavailable"}})
                }
                Some(host) => {
                    // Recheck immediately before dispatch (see
                    // settings above): an unregistered callback
                    // task that was blocked while its generation
                    // stopped and a successor reached Running
                    // must not reach the host at all.
                    if !generation_running(process, generation).await {
                        json!({"jsonrpc":"2.0","id":id,"error":{"code":-32000,"message":"plugin generation superseded"}})
                    } else {
                        match host
                            .handle(
                                &process.id,
                                method,
                                params,
                                PluginGenerationValidity::for_process(process, generation),
                            )
                            .await
                        {
                            Ok(result) => json!({"jsonrpc":"2.0","id":id,"result":result}),
                            Err(e) => {
                                let (code, message) = match &e {
                                    PluginError::Rpc { code, message, .. } => {
                                        (*code, bounded_plugin_error(message))
                                    }
                                    _ => (-32000, bounded_plugin_error(&e.to_string())),
                                };
                                json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})
                            }
                        }
                    }
                }
            },
        };
        let _ = write_line(
            process,
            &response.to_string(),
            Duration::from_secs(10),
            generation,
            None,
        )
        .await;
        return;
    }
    // Response to a host request.
    if let Some(id) = id.as_ref().and_then(|v| v.as_u64()) {
        let pending = {
            let mut pending = process.lock_pending();
            match pending.get(&id) {
                Some(entry) if entry.generation == generation => pending.remove(&id),
                _ => None,
            }
        };
        if let Some(pending) = pending {
            if let Some(error) = value.get("error") {
                let code = error.get("code").and_then(|c| c.as_i64()).unwrap_or(-32000);
                let message = bounded_plugin_error(
                    error
                        .get("message")
                        .and_then(|m| m.as_str())
                        .unwrap_or("plugin error"),
                );
                let _ = pending.tx.send(Err((code, message)));
            } else {
                // Charge the clone's retained bytes before
                // cloning it out of the parsed tree: past
                // this send the result sits in the
                // requester's oneshot, outside the reader's
                // parse guard, until that surface runs its
                // 1 MiB cap check (see
                // `charge_plugin_response_clone`). Refusal
                // settles the request with an error and
                // clones nothing.
                let result = value.get("result").unwrap_or(&Value::Null);
                match charge_plugin_response_clone(parse_budget, result) {
                    Some(pair) => {
                        let _ = pending.tx.send(Ok(pair));
                    }
                    None => {
                        let _ = pending.tx.send(Err((
                            -32000,
                            "plugin response retained bytes exceeded shared budget".to_string(),
                        )));
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plugin_line_parse_charge_counts_expansion() {
        // A number-dense stdout line charges its expansion and
        // a second concurrent one is refused (reader kills the
        // plugin); a string-heavy line of the same raw size
        // charges ~2x raw and fits beside the first.
        let budget = agents_core::parse_budget::ParseBudget::new(16 * 1024 * 1024);
        let mut dense = String::from("{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":[");
        while dense.len() < 256 * 1024 {
            dense.push_str("0,");
        }
        dense.push_str("0]}");
        let first = charge_plugin_line_parse(&budget, &dense).expect("first line fits");
        assert!(first.charged_bytes() > dense.len() * 16);
        assert!(
            charge_plugin_line_parse(&budget, &dense).is_none(),
            "second concurrent dense line refused"
        );
        let text = format!(
            "{{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":\"{}\"}}",
            "x".repeat(dense.len())
        );
        let text_guard =
            charge_plugin_line_parse(&budget, &text).expect("string-heavy line fits beside");
        assert!(text_guard.charged_bytes() < text.len() * 3);
        drop(text_guard);
        drop(first);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[tokio::test]
    async fn plugin_response_clone_is_charged_before_retention() {
        // The result clone sent to a pending requester used
        // to leave the reader uncharged: up to
        // MAX_PENDING_REQUESTS oversize clones could sit in
        // oneshots awaiting their surface's 1 MiB cap check.
        // Now the clone pays its retained estimate against
        // the shared budget before it is made, the guard
        // travels with it, and a clone that does not fit
        // settles the request with an error instead.
        async fn respond(
            process: &Arc<PluginProcess>,
            budget: &Arc<agents_core::parse_budget::ParseBudget>,
            id: u64,
            result: Value,
        ) -> std::result::Result<ChargedPluginResult, (i64, String)> {
            let (tx, rx) = oneshot::channel();
            process
                .lock_pending()
                .insert(id, Pending { tx, generation: 1 });
            let envelope = json!({"jsonrpc": "2.0", "id": id, "result": result});
            handle_plugin_line(process, 1, None, None, budget, "", Some(envelope)).await;
            rx.await.expect("response settles the pending request")
        }

        let process = test_process();
        let budget = agents_core::parse_budget::ParseBudget::new(6 * 1024 * 1024);
        let big = json!({ "blob": "x".repeat(4 * 1024 * 1024) });
        let (value, guard) = respond(&process, &budget, 7, big.clone())
            .await
            .expect("first oversize clone fits the budget");
        // The reader's tree is gone; the charge is the
        // retained clone's alone, held by the requester.
        assert!(budget.used_bytes() > 4 * 1024 * 1024);
        let charged = budget.used_bytes();
        let err = respond(&process, &budget, 8, big)
            .await
            .expect_err("second retained clone exceeds the budget");
        assert_eq!(err.0, -32000);
        assert!(err.1.contains("retained bytes"), "{}", err.1);
        assert_eq!(
            budget.used_bytes(),
            charged,
            "refusal cloned/charged nothing"
        );
        drop(guard);
        drop(value);
        assert_eq!(budget.used_bytes(), 0);

        // Node-dense but under the 1 MiB serialized cap: the
        // retained charge prices the expansion, so it is
        // refused where a serialized check would pass it.
        let dense = Value::Array(vec![json!(0); 100_000]);
        assert!(
            agents_core::serialized_len_capped(&dense, MAX_PLUGIN_CONTRIBUTION_RESULT_BYTES)
                <= MAX_PLUGIN_CONTRIBUTION_RESULT_BYTES
        );
        let err = respond(&process, &budget, 9, dense)
            .await
            .expect_err("dense clone exceeds the retained budget");
        assert_eq!(err.0, -32000);
        assert_eq!(budget.used_bytes(), 0);
    }

    const PLUGIN_PY: &str = r#"
import fcntl, json, os, subprocess, sys, time
mode = os.environ.get("PLUGIN_MODE", "echo")
init_settings = {}
def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n"); sys.stdout.flush()
for line in sys.stdin:
    msg = json.loads(line)
    method = msg.get("method")
    if method is None:
        err = msg.get("error") or {}
        if "rate_limited" in str(err.get("message", "")):
            with open("rate-limited", "a") as f:
                f.write("1\n")
        continue
    if method == "shutdown":
        if mode in ("ignore-shutdown", "grandchild-ignore-shutdown"):
            time.sleep(30)
        break
    if method == "initialize":
        init_settings = msg["params"].get("settings", {})
        with open("spawn-count", "a") as f:
            f.write("1\n")
        spawn_no = len(open("spawn-count").readlines())
        if "pidfile" in mode:
            with open("pids", "a") as f:
                f.write(str(os.getpid()) + "\n")
        if mode == "grandchild-stdout" and not os.path.exists("grandchild-spawned"):
            open("grandchild-spawned", "w").write("1")
            # Detached (own session, so group-kill cannot reach
            # it) but inherits stdout: writes forged lines after
            # the leader crashed and a new generation respawned.
            script = (
                "import time,sys;"
                "time.sleep(1.2);"
                "sys.stdout.write('forged-malformed'+chr(10));"
                "sys.stdout.write('{\"jsonrpc\":\"2.0\",\"method\":\"plugin.log\",\"params\":{\"forged\":true}}'+chr(10));"
                "sys.stdout.write('{\"jsonrpc\":\"2.0\",\"id\":777,\"method\":\"host.agent.list\",\"params\":{}}' + chr(10));"
                "sys.stdout.flush();time.sleep(0.2)"
            )
            subprocess.Popen([sys.executable, "-c", script], start_new_session=True, stdin=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if mode.startswith("slow-init") and spawn_no >= 2:
            time.sleep(0.8)
        if mode.startswith("delayed-init") and spawn_no == 1:
            time.sleep(3)
        if mode == "never-init" or (mode == "crash-then-never-init" and spawn_no >= 2):
            # Never answers initialize: the host's initialize
            # deadline is the only thing that settles the start.
            time.sleep(30)
        if mode == "exit-on-init":
            os._exit(1)
        if mode == "usage-crash-initfail" and spawn_no == 2:
            send({"jsonrpc":"2.0","id":msg["id"],"error":{"code":-32000,"message":"init boom v2"}})
            continue
        if mode == "init-fail-once" and spawn_no == 1:
            send({"jsonrpc":"2.0","id":msg["id"],"error":{"code":-32000,"message":"init boom"}})
            continue
        if mode == "garbage":
            sys.stdout.write("this is not json\n"); sys.stdout.flush()
        if mode == "stderr-blank-flood":
            for i in range(200):
                sys.stderr.write("flood %d\n" % i)
                sys.stdout.write("\n")
            sys.stderr.flush(); sys.stdout.flush()
        result = {"protocolVersion":1,"capabilities":["tools","hooks"],"tools":[{"name":"echo","description":"echo","requiredPermissions":["workspace.read"]},{"name":"hostcall","description":"call host","requiredPermissions":[]}],"hooks":["agent.state"]}
        if mode in ("usage", "usage-crash-initfail", "usage-slow", "usage-big"):
            result["capabilities"].append("usage")
            result["usageSources"] = [{"id":"quota","name":"Quota","requiredPermissions":["daemon.read"]}]
        if mode == "usage-big-mixed":
            result["capabilities"].append("usage")
            result["usageSources"] = [{"id":sid,"name":sid,"requiredPermissions":["daemon.read"]} for sid in ("a-big","b-ok","c-ok")]
        if mode == "usage-aggregate":
            result["capabilities"].append("usage")
            result["usageSources"] = [{"id":"s%d" % i,"name":"s%d" % i,"requiredPermissions":["daemon.read"]} for i in range(8)]
        if mode == "usage-slow-many":
            # Declared out of order on purpose: reports must
            # come back sorted by source id.
            result["capabilities"].append("usage")
            result["usageSources"] = [{"id":sid,"name":sid,"requiredPermissions":["daemon.read"]} for sid in ("s2","s0","s3","s1")]
        if mode.startswith("tunnel"):
            result["capabilities"].append("tunnel")
            result["tunnelProviders"] = [{"id":"edge","label":"Edge","requiredPermissions":["daemon.read"]}]
        if mode.startswith("provider"):
            result["capabilities"].append("provider")
            result["providers"] = [{"id":"acme","label":"Acme","hasStatus":True,"hasCatalog":True,"hasSession":True,"requiredPermissions":["daemon.read"]},{"id":"bare","label":"Bare","requiredPermissions":["daemon.read"]}]
        if mode == "slow-hook":
            result["hooks"] = ["agent.state"]
        if mode == "bad-hooks-dup":
            result["hooks"] = ["agent.state", "agent.state"]
        if mode == "bad-hooks-empty":
            result["hooks"] = [""]
        if mode == "bad-hooks-nonstring":
            result["hooks"] = [42]
        if mode == "bad-hooks-nonarray":
            result["hooks"] = "agent.state"
        if mode == "bad-hooks-unknown":
            result["hooks"] = ["agent.created"]
        if mode == "bad-top-level-key":
            result["toolz"] = []
        if mode == "bad-capability-unknown":
            result["capabilities"].append("bogus")
        if mode == "bad-capability-mismatch":
            result["capabilities"] = ["tools"]
        if mode == "schema-tool":
            result["tools"][0]["inputSchema"] = {"type":"object","properties":{"cwd":{"type":"string"},"limit":{"type":"integer"}},"required":["cwd"],"additionalProperties":False}
        if mode == "bad-capabilities":
            result["capabilities"] = "tools"
        if mode == "bad-tools-nonarray":
            result["tools"] = "echo"
        if mode == "bad-tool-unknown-field":
            result["tools"][0]["bogus"] = 1
        if mode == "bad-required-permission":
            result["tools"][0]["requiredPermissions"] = ["daemon.manage"]
        if mode == "bad-usage-nonarray":
            result["usageSources"] = {"id":"quota"}
        if mode == "bad-provider-docs-url":
            result["providers"] = [{"id":"acme","label":"Acme","docsUrl":"http://example.test/docs","requiredPermissions":[]}]
        if mode in ("grandchild", "grandchild-ignore-shutdown"):
            gc = subprocess.Popen(["sh", "-c", "sleep 1; touch grandchild-marker"])
            open("grandchild-pid", "w").write(str(gc.pid))
        if mode.startswith("worktree"):
            result["capabilities"].append("worktree")
            result["worktreeManager"] = {"hasRemove":True,"hasRestore":False,"requiredPermissions":["workspace.write"]}
        if mode == "slow-init-v2" and spawn_no >= 2:
            result["tools"] = [{"name":"echo2","description":"echo2","requiredPermissions":["workspace.read"]}]
        send({"jsonrpc":"2.0","id":msg["id"],"result":result})
        if mode == "deaf":
            time.sleep(8)
        if mode == "deaf-crash-once" and spawn_no == 1:
            # Detached grandchild inherits stdio (so the stdin
            # pipe keeps a reader and stdout never EOFs) but
            # never reads; the leader then exits, leaving a
            # wedged writer facing a dead generation.
            subprocess.Popen([sys.executable, "-c", "import time;time.sleep(8)"], start_new_session=True)
            time.sleep(1)
            os._exit(3)
    elif method == "plugin.tool.call":
        name = msg["params"]["name"]
        if mode == "crash":
            os._exit(3)
        if mode in ("crash-once", "grandchild-stdout", "crash-then-never-init") and not os.path.exists("crashed-once"):
            open("crashed-once", "w").write("1")
            os._exit(3)
        if mode == "slow":
            time.sleep(2)
        if mode == "slow-tool":
            time.sleep(10)
        if mode == "big-tool-result":
            send({"jsonrpc":"2.0","id":msg["id"],"result":{"blob":"x"*(1024*1024)}})
        elif name == "hostcall" and mode == "settings-set-delayed":
            time.sleep(0.8)
            send({"jsonrpc":"2.0","id":901,"method":"host.settings.set","params":{"settings":{"bumped":True}}})
            set_reply = json.loads(sys.stdin.readline())
            send({"jsonrpc":"2.0","id":msg["id"],"result":{"set":set_reply}})
        elif name == "hostcall" and mode == "settings":
            send({"jsonrpc":"2.0","id":900,"method":"host.settings.get","params":{}})
            got = json.loads(sys.stdin.readline())
            current = got.get("result", {}).get("settings", {})
            merged = dict(current); merged["bumped"] = True; merged["init"] = init_settings
            send({"jsonrpc":"2.0","id":901,"method":"host.settings.set","params":{"settings":merged}})
            set_reply = json.loads(sys.stdin.readline())
            send({"jsonrpc":"2.0","id":msg["id"],"result":{"got":got,"set":set_reply}})
        elif name == "hostcall" and mode == "flood":
            for i in range(300):
                send({"jsonrpc":"2.0","id":1000+i,"method":"host.agent.list","params":{}})
            send({"jsonrpc":"2.0","id":msg["id"],"result":{"flooded":300}})
        elif name == "hostcall":
            if mode == "hostcall-delayed":
                time.sleep(0.8)
            send({"jsonrpc":"2.0","id":900,"method":"host.agent.list","params":{}})
            reply = json.loads(sys.stdin.readline())
            send({"jsonrpc":"2.0","id":msg["id"],"result":{"hostReply":reply}})
        else:
            send({"jsonrpc":"2.0","id":msg["id"],"result":{"echo":msg["params"]["arguments"]}})
    elif method == "plugin.hook.invoke":
        if mode in ("slow-hook", "hook-record"):
            with open("hook-events", "a") as f:
                f.write(str(msg["params"]["payload"].get("agentId")) + "\n")
        if mode == "slow-hook":
            open("hook-started", "w").write("1")
            time.sleep(msg["params"]["payload"].get("sleep", 1))
            open("hook-done", "w").write("1")
        if mode == "big-hook-result":
            send({"jsonrpc":"2.0","id":msg["id"],"result":{"blob":"x"*(1024*1024)}})
        elif mode == "dense-hook-result":
            # Shared concurrency counter (its directory rides
            # the hook payload): record current/peak overlap,
            # hold the invocation open, then answer a
            # node-dense result (~40 KiB serialized, ~1.25 MiB
            # retained-charged).
            shared = msg["params"]["payload"]["sharedDir"]
            def read_counter(name):
                try:
                    return int(open(os.path.join(shared, name)).read() or 0)
                except (FileNotFoundError, ValueError):
                    return 0
            def bump(delta):
                with open(os.path.join(shared, "lock"), "a+") as lock:
                    fcntl.flock(lock, fcntl.LOCK_EX)
                    current = read_counter("current") + delta
                    # Compute before opening for write: opening
                    # truncates, so reading inside the write
                    # argument would see an empty file.
                    updates = {"current": current}
                    if delta > 0:
                        updates["started"] = read_counter("started") + 1
                        updates["peak"] = max(read_counter("peak"), current)
                    for name, value in updates.items():
                        with open(os.path.join(shared, name), "w") as f:
                            f.write(str(value))
            bump(1)
            # Barrier: hold until 8 invocations have started
            # (later waves see the total already reached), so
            # peak overlap is recorded deterministically
            # instead of depending on process wake-up stagger.
            deadline = time.time() + 3
            while read_counter("started") < 8 and time.time() < deadline:
                time.sleep(0.02)
            time.sleep(0.8)
            bump(-1)
            open("hook-done", "w").write("1")
            send({"jsonrpc":"2.0","id":msg["id"],"result":[0]*20000})
        else:
            send({"jsonrpc":"2.0","id":msg["id"],"result":{"hook":msg["params"]["name"],"payload":msg["params"]["payload"]}})
    elif method == "plugin.tunnel.status":
        if mode == "tunnel-big":
            send({"jsonrpc":"2.0","id":msg["id"],"result":{"status":"ready","blob":"x"*(1024*1024)}})
        else:
            send({"jsonrpc":"2.0","id":msg["id"],"result":{"status":"ready","provider":msg["params"]["providerId"]}})
    elif method == "plugin.tunnel.open":
        with open("tunnel-opened", "a") as f:
            f.write(msg["params"]["exposureId"] + "\n")
        if mode == "tunnel-slow":
            time.sleep(0.5)
        if mode == "tunnel-flaky":
            with open("tunnel-open-count", "a") as f:
                f.write("1\n")
            attempt = len(open("tunnel-open-count").readlines())
            if attempt == 1:
                send({"jsonrpc":"2.0","id":msg["id"],"error":{"code":-32000,"message":"open boom"}})
                continue
            if attempt == 2:
                send({"jsonrpc":"2.0","id":msg["id"],"result":"not-an-object"})
                continue
        t = msg["params"]["target"]
        if mode == "tunnel-big":
            send({"jsonrpc":"2.0","id":msg["id"],"result":{"status":"ready","url":"https://"+t["id"]+".example.test","blob":"x"*(1024*1024)}})
        else:
            send({"jsonrpc":"2.0","id":msg["id"],"result":{"status":"ready","url":"https://"+t["id"]+".example.test","target":t,"exposure":msg["params"]["exposureId"]}})
    elif method == "plugin.tunnel.close":
        with open("tunnel-closed", "a") as f:
            f.write(msg["params"]["exposureId"] + "\n")
        if mode == "tunnel-close-unknown":
            send({"jsonrpc":"2.0","id":msg["id"],"error":{"code":-32602,"message":"unknown tunnel exposure " + msg["params"]["exposureId"]}})
            continue
        if mode == "tunnel-close-slow":
            time.sleep(0.5)
        if mode == "tunnel-big":
            send({"jsonrpc":"2.0","id":msg["id"],"result":{"status":"closed","blob":"x"*(1024*1024)}})
        else:
            send({"jsonrpc":"2.0","id":msg["id"],"result":{"status":"closed","exposure":msg["params"]["exposureId"]}})
    elif method in ("plugin.worktree.create","plugin.worktree.remove","plugin.worktree.restore"):
        if mode == "worktree-slow":
            time.sleep(0.6)
        if mode == "worktree-big":
            send({"jsonrpc":"2.0","id":msg["id"],"result":{"op":method,"worktreeRoot":os.getcwd(),"blob":"x"*(1024*1024)}})
        else:
            send({"jsonrpc":"2.0","id":msg["id"],"result":{"op":method,"request":msg["params"]["request"],"worktreeRoot":os.getcwd()}})
    elif method == "plugin.provider.status":
        if mode == "provider-slow-session":
            time.sleep(0.6)
        if mode == "provider-big":
            send({"jsonrpc":"2.0","id":msg["id"],"result":{"status":"ready","blob":"x"*(1024*1024)}})
        else:
            send({"jsonrpc":"2.0","id":msg["id"],"result":{"status":"ready","provider":msg["params"]["providerId"]}})
    elif method == "plugin.provider.catalog":
        if mode == "provider-big":
            send({"jsonrpc":"2.0","id":msg["id"],"result":{"models":[{"id":"acme-1"}],"blob":"x"*(1024*1024)}})
        else:
            send({"jsonrpc":"2.0","id":msg["id"],"result":{"models":[{"id":"acme-1","label":"Acme 1"}],"modes":[{"id":"default"}]}})
    elif method == "plugin.provider.session.run":
        if mode == "provider-slow-session":
            time.sleep(0.6)
        if mode == "provider-big-session-result":
            send({"jsonrpc":"2.0","id":msg["id"],"result":{"status":"completed","text":"x"*(1024*1024)}})
        else:
            send({"jsonrpc":"2.0","id":msg["id"],"result":{"status":"completed","text":"ran: "+msg["params"]["request"]["prompt"],"session":msg["params"]["sessionId"]}})
    elif method == "plugin.usage.check":
        if mode.startswith("usage-slow"):
            time.sleep(0.6)
        if mode == "usage-crash-initfail" and not os.path.exists("usage-crashed"):
            open("usage-crashed", "w").write("1")
            os._exit(3)
        if mode == "usage-big" or msg["params"]["sourceId"] == "a-big":
            send({"jsonrpc":"2.0","id":msg["id"],"result":{"source":msg["params"]["sourceId"],"blob":"x"*(1024*1024)}})
        elif mode == "usage-aggregate":
            send({"jsonrpc":"2.0","id":msg["id"],"result":{"source":msg["params"]["sourceId"],"usedPercent":42,"blob":"x"*(700*1024)}})
        else:
            send({"jsonrpc":"2.0","id":msg["id"],"result":{"source":msg["params"]["sourceId"],"usedPercent":42,"resetsAt":"2026-12-13T00:00:00Z"}})
    elif method == "plugin.ping":
        send({"jsonrpc":"2.0","id":msg["id"],"result":{"pong":True}})
"#;

    struct StubHost;
    #[async_trait::async_trait]
    impl PluginHost for StubHost {
        async fn handle(
            &self,
            _id: &str,
            method: &str,
            _p: Value,
            _validity: PluginGenerationValidity,
        ) -> Result<Value> {
            Ok(json!({"method": method, "agents": []}))
        }
    }

    fn write_plugin(mode: &str, permissions: &[&str]) -> tempfile::TempDir {
        write_plugin_with_id(mode, permissions, "test-plugin")
    }

    fn write_plugin_with_id(mode: &str, permissions: &[&str], id: &str) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("plugin.py"), PLUGIN_PY).unwrap();
        // The base fixture always declares the `echo` tool
        // requiring workspace.read, and a declaration's
        // requiredPermissions must be a subset of the manifest
        // request, so the manifest always requests it too. Tests
        // that need it ungranted pass an operator grant instead.
        let mut manifest_permissions: Vec<&str> = permissions.to_vec();
        if !manifest_permissions.contains(&"workspace.read") {
            manifest_permissions.push("workspace.read");
        }
        std::fs::write(
            dir.path().join(MANIFEST_FILENAME),
            json!({
                "id": id,
                "name": "Test Plugin",
                "command": ["python3", "plugin.py"],
                "permissions": manifest_permissions,
                "env": {"PLUGIN_MODE": mode}
            })
            .to_string(),
        )
        .unwrap();
        dir
    }

    fn perms(list: &[&str]) -> HashSet<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    fn spawn_count(dir: &tempfile::TempDir) -> usize {
        std::fs::read_to_string(dir.path().join("spawn-count"))
            .map(|text| text.lines().count())
            .unwrap_or(0)
    }

    struct CountingHost(std::sync::atomic::AtomicUsize);
    #[async_trait::async_trait]
    impl PluginHost for CountingHost {
        async fn handle(
            &self,
            _id: &str,
            method: &str,
            _p: Value,
            _validity: PluginGenerationValidity,
        ) -> Result<Value> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(json!({"method": method, "agents": []}))
        }
    }

    #[tokio::test]
    async fn spawn_initialize_tool_hook_and_shutdown() {
        let dir = write_plugin("echo", &["workspace.read"]);
        let manager = PluginManager::new(Some(Arc::new(StubHost)), None);
        let info = manager.start_plugin(dir.path(), None).await.unwrap();
        assert_eq!(info.status, PluginStatus::Running);
        assert_eq!(info.tools.len(), 2);
        let result = manager
            .call_tool(
                "test-plugin",
                "echo",
                json!({"hello": "world"}),
                &perms(&["workspace.read"]),
            )
            .await
            .unwrap();
        assert_eq!(result["echo"]["hello"], "world");
        let hooks = manager.emit_hook("agent.state", json!({"id": "a1"})).await;
        assert_eq!(hooks.len(), 1);
        assert_eq!(hooks[0].1.as_ref().unwrap()["payload"]["id"], "a1");
        manager.shutdown_all().await;
        assert_eq!(manager.list().await[0].status, PluginStatus::Stopped);
    }

    #[tokio::test]
    async fn has_no_contribution_echoes_are_capped() {
        // Hostile tool/source/tunnel/provider ids echo back
        // capped at 256 bytes, never frame-sized.
        let dir = write_plugin("echo", &["workspace.read"]);
        let manager = PluginManager::new(Some(Arc::new(StubHost)), None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        let hostile = "x".repeat(100_000);
        let perms = perms(&["workspace.read"]);
        let errors = [
            manager
                .call_tool("test-plugin", &hostile, json!({}), &perms)
                .await
                .unwrap_err(),
            manager
                .check_usage("test-plugin", &hostile, &perms)
                .await
                .unwrap_err(),
            match manager
                .tunnel_provider("test-plugin", &hostile, &perms, None)
                .await
            {
                Err(e) => e,
                Ok(_) => panic!("hostile tunnel provider must refuse"),
            },
            match manager
                .provider_contribution(
                    "test-plugin",
                    &hostile,
                    "plugin.provider.status",
                    &perms,
                    None,
                )
                .await
            {
                Err(e) => e,
                Ok(_) => panic!("hostile provider must refuse"),
            },
        ];
        for err in errors {
            let message = err.to_string();
            assert!(message.contains("has no"), "{message}");
            assert!(message.len() < 400, "echo unbounded: {}", message.len());
            assert!(message.contains(&"x".repeat(256)));
            assert!(!message.contains(&"x".repeat(257)));
        }
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn gated_tool_call_refuses_epoch_bump_while_queued_on_stdin() {
        // The contribution call queues behind the stdin
        // lock; the issuing session is evicted/attenuated
        // (epoch bump) while it waits. Releasing the lock
        // must refuse before serialize/write — the tool
        // never runs — and the stream stays usable for a
        // fresh-epoch call.
        use std::sync::atomic::AtomicU64;
        let dir = write_plugin("echo", &["workspace.read"]);
        let manager = Arc::new(PluginManager::new(None, None));
        manager.start_plugin(dir.path(), None).await.unwrap();
        let process = manager.get("test-plugin").await.unwrap();
        let epoch = Arc::new(AtomicU64::new(1));
        let snapshot = agents_core::AuthorityEpochSnapshot::capture(epoch.clone());
        let stdin_guard = process.stdin.lock().await;
        let call = {
            let manager = manager.clone();
            tokio::spawn(async move {
                manager
                    .call_tool_gated(
                        "test-plugin",
                        "echo",
                        json!({"hello": "stale"}),
                        &perms(&["workspace.read"]),
                        Some(snapshot),
                    )
                    .await
            })
        };
        // The call is queued on the stdin lock; evict while
        // it waits there.
        wait_stdin_waiters(&process, 1).await;
        epoch.fetch_add(1, Ordering::SeqCst);
        drop(stdin_guard);
        let err = call.await.unwrap().unwrap_err();
        assert!(
            matches!(err, PluginError::PermissionDenied { .. }),
            "stale gated call was not refused: {err}"
        );
        assert!(
            process.lock_pending().is_empty(),
            "refused call leaked its pending entry"
        );
        // Fresh epoch on the same stream succeeds.
        let fresh = agents_core::AuthorityEpochSnapshot::capture(epoch.clone());
        let result = manager
            .call_tool_gated(
                "test-plugin",
                "echo",
                json!({"hello": "fresh"}),
                &perms(&["workspace.read"]),
                Some(fresh),
            )
            .await
            .unwrap();
        assert_eq!(result["echo"]["hello"], "fresh");
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn gated_tunnel_open_stale_epoch_releases_reservation_without_close() {
        // Epoch already stale at the write: the open frame
        // never reaches the plugin, the reserved slot
        // releases, and no detached close is sent for an
        // exposure that never opened.
        use std::sync::atomic::AtomicU64;
        let dir = write_plugin("tunnel-slow", &["daemon.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        let epoch = Arc::new(AtomicU64::new(1));
        let snapshot = agents_core::AuthorityEpochSnapshot::capture(epoch.clone());
        epoch.fetch_add(1, Ordering::SeqCst);
        let err = manager
            .tunnel_open_gated(
                "test-plugin",
                "edge",
                tunnel_target(),
                &perms(&["daemon.read"]),
                Some(snapshot),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::PermissionDenied { .. }), "{err}");
        assert!(
            manager.lock_exposures().is_empty(),
            "stale open leaked its reservation"
        );
        assert!(
            !dir.path().join("tunnel-opened").exists(),
            "stale open reached the plugin"
        );
        // A fresh open still gets a slot and succeeds.
        let fresh = agents_core::AuthorityEpochSnapshot::capture(epoch.clone());
        manager
            .tunnel_open_gated(
                "test-plugin",
                "edge",
                tunnel_target(),
                &perms(&["daemon.read"]),
                Some(fresh),
            )
            .await
            .unwrap();
        assert_eq!(manager.lock_exposures().len(), 1);
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn gated_tunnel_open_epoch_bump_in_flight_refuses_promotion_and_closes_detached() {
        // The epoch moves while the plugin is settling the
        // open (it records the exposure, then sleeps): the
        // promotion recheck must refuse with
        // PermissionDenied instead of handing out a live
        // exposure, the reservation must not stay tracked,
        // and — unlike the pre-write refusal — the guard
        // stays armed, so a detached close tears down the
        // exposure the plugin did open.
        use std::sync::atomic::AtomicU64;
        let dir = write_plugin("tunnel-slow", &["daemon.read"]);
        let manager = Arc::new(PluginManager::new(None, None));
        manager.start_plugin(dir.path(), None).await.unwrap();
        let epoch = Arc::new(AtomicU64::new(1));
        let snapshot = agents_core::AuthorityEpochSnapshot::capture(epoch.clone());
        let opening = {
            let manager = manager.clone();
            tokio::spawn(async move {
                manager
                    .tunnel_open_gated(
                        "test-plugin",
                        "edge",
                        tunnel_target(),
                        &perms(&["daemon.read"]),
                        Some(snapshot),
                    )
                    .await
            })
        };
        // Wait until the plugin actually received the open
        // (it sleeps 0.5s before answering), then evict.
        let wait_started = Instant::now();
        let exposure_id = loop {
            if let Ok(text) = std::fs::read_to_string(dir.path().join("tunnel-opened")) {
                if let Some(line) = text.lines().next() {
                    break line.to_string();
                }
            }
            assert!(
                wait_started.elapsed() < Duration::from_secs(10),
                "plugin never received the open"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        epoch.fetch_add(1, Ordering::SeqCst);
        let err = opening.await.unwrap().unwrap_err();
        assert!(matches!(err, PluginError::PermissionDenied { .. }), "{err}");
        assert!(
            manager.lock_exposures().is_empty(),
            "refused promotion left the exposure tracked"
        );
        // The armed guard's detached close reached the plugin
        // for exactly the exposure it opened.
        wait_for_file_line(&dir.path().join("tunnel-closed"), &exposure_id).await;
        // Slot and stream stay usable: a fresh-epoch open
        // succeeds and promotes.
        let fresh = agents_core::AuthorityEpochSnapshot::capture(epoch.clone());
        manager
            .tunnel_open_gated(
                "test-plugin",
                "edge",
                tunnel_target(),
                &perms(&["daemon.read"]),
                Some(fresh),
            )
            .await
            .unwrap();
        assert_eq!(manager.lock_exposures().len(), 1);
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn permission_denied_for_caller_and_ungranted_plugin() {
        let dir = write_plugin("echo", &["workspace.read"]);
        let manager = PluginManager::new(None, None);
        // Operator grants nothing: manifest request is attenuated away.
        manager.start_plugin(dir.path(), Some(&[])).await.unwrap();
        let err = manager
            .call_tool(
                "test-plugin",
                "echo",
                json!({}),
                &perms(&["workspace.read"]),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::PermissionDenied { .. }), "{err}");
        manager.shutdown_all().await;

        let dir = write_plugin("echo", &["workspace.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        let err = manager
            .call_tool("test-plugin", "echo", json!({}), &perms(&[]))
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::PermissionDenied { .. }), "{err}");
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn host_callback_permission_gated() {
        // Granted workspace.read: host.agent.list succeeds.
        let dir = write_plugin("echo", &["workspace.read"]);
        let manager = PluginManager::new(Some(Arc::new(StubHost)), None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        let result = manager
            .call_tool("test-plugin", "hostcall", json!({}), &perms(&[]))
            .await
            .unwrap();
        assert_eq!(result["hostReply"]["result"]["method"], "host.agent.list");
        manager.shutdown_all().await;

        // Requested but not granted by the operator: host reply is
        // a permission error, plugin still alive.
        let dir = write_plugin("echo", &[]);
        let manager = PluginManager::new(Some(Arc::new(StubHost)), None);
        manager.start_plugin(dir.path(), Some(&[])).await.unwrap();
        let result = manager
            .call_tool("test-plugin", "hostcall", json!({}), &perms(&[]))
            .await
            .unwrap();
        assert_eq!(result["hostReply"]["error"]["code"], -32003);
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn host_callback_validity_tracks_generation_lifecycle() {
        // The validity handle handed to the host is current
        // for the issuing generation, goes stale when that
        // generation is restarted away (the successor's own
        // callback gets a fresh, current handle), and goes
        // stale again at shutdown.
        struct CapturingHost {
            validity: StdMutex<Option<PluginGenerationValidity>>,
        }
        #[async_trait::async_trait]
        impl PluginHost for CapturingHost {
            async fn handle(
                &self,
                _id: &str,
                method: &str,
                _p: Value,
                validity: PluginGenerationValidity,
            ) -> Result<Value> {
                *self.validity.lock().unwrap() = Some(validity);
                Ok(json!({"method": method, "agents": []}))
            }
        }
        let host = Arc::new(CapturingHost {
            validity: StdMutex::new(None),
        });
        let dir = write_plugin("echo", &["workspace.read"]);
        let manager = PluginManager::new(Some(host.clone()), None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        manager
            .call_tool("test-plugin", "hostcall", json!({}), &perms(&[]))
            .await
            .unwrap();
        let first = host.validity.lock().unwrap().clone().unwrap();
        assert!(first.is_current(), "issuing generation not current");
        manager.restart("test-plugin").await.unwrap();
        assert!(
            !first.is_current(),
            "restarted-away generation still current"
        );
        manager
            .call_tool("test-plugin", "hostcall", json!({}), &perms(&[]))
            .await
            .unwrap();
        let second = host.validity.lock().unwrap().clone().unwrap();
        assert!(second.is_current(), "successor generation not current");
        assert!(!first.is_current(), "predecessor revived by successor");
        manager.shutdown_all().await;
        assert!(!second.is_current(), "generation current past shutdown");
    }

    #[test]
    fn settings_borrowed_precap_exact_errors() {
        // The host-callback pre-cap runs borrowed on the
        // params subtree and must refuse with the exact
        // -32602 shape/message `set` reports, before the
        // value moves out of params.
        for (value, message) in [
            (json!([1]), "settings must be a JSON object"),
            (
                json!({ "blob": "x".repeat(MAX_PLUGIN_SETTINGS_BYTES) }),
                "settings exceed 65536 byte limit",
            ),
        ] {
            match validate_plugin_settings_borrowed("test-plugin", &value).unwrap_err() {
                PluginError::Rpc {
                    code, message: got, ..
                } => {
                    assert_eq!(code, -32602);
                    assert_eq!(got, message);
                }
                other => panic!("expected -32602 Rpc refusal, got {other:?}"),
            }
        }
        validate_plugin_settings_borrowed("test-plugin", &json!({ "theme": "dark" })).unwrap();
    }

    #[test]
    fn settings_set_refuses_oversize_nested_and_compact_leaving_file_intact() {
        let home = tempfile::tempdir().unwrap();
        let store = PluginSettingsStore::new(home.path());
        store
            .set("test-plugin", &json!({ "theme": "dark" }))
            .unwrap();
        let path = home.path().join("plugin-settings/test-plugin.json");
        let before = std::fs::read(&path).unwrap();

        // Nested: compact form is ~1.5 KiB (the charge
        // passes), but pretty indentation expands it past
        // the 64 KiB cap. Refused as over-cap, file intact —
        // the cap is on the stored document, not only on
        // the compact charge.
        let mut nested = json!(1);
        for _ in 0..256 {
            nested = json!({ "a": nested });
        }
        assert!(
            agents_core::serialized_len_capped(&nested, MAX_PLUGIN_SETTINGS_BYTES)
                <= MAX_PLUGIN_SETTINGS_BYTES,
            "compact nested form must fit, so the pretty cap is what refuses"
        );
        let err = store.set("test-plugin", &nested).unwrap_err();
        match err {
            PluginError::Rpc { code, message, .. } => {
                assert_eq!(code, -32602);
                assert!(message.contains("exceed"), "{message}");
            }
            other => panic!("expected over-cap Rpc refusal, got {other:?}"),
        }
        assert_eq!(std::fs::read(&path).unwrap(), before, "file intact");
        assert_eq!(
            store.get("test-plugin").unwrap(),
            json!({ "theme": "dark" })
        );

        // Compact-oversize: refused by the charge before any
        // pretty render, file still intact.
        let big = json!({ "blob": "x".repeat(MAX_PLUGIN_SETTINGS_BYTES) });
        assert!(store.set("test-plugin", &big).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), before, "file intact");
    }

    #[test]
    fn pretty_render_propagates_serialize_failure_and_caps_output() {
        // A serializer that emits partial output and then
        // fails: the render must surface that failure, never
        // an empty/partial string a caller could write as
        // success. (`Value` and the manifest structs cannot
        // fail serialization, so this is exercised at the
        // generic render the settings write goes through;
        // `set` writes only after an `Ok` render.)
        struct PartialThenFail;
        impl Serialize for PartialThenFail {
            fn serialize<S: serde::Serializer>(
                &self,
                serializer: S,
            ) -> std::result::Result<S::Ok, S::Error> {
                use serde::ser::SerializeSeq;
                let mut seq = serializer.serialize_seq(None)?;
                seq.serialize_element(&"x".repeat(1024))?;
                Err(serde::ser::Error::custom("boom after partial output"))
            }
        }
        match to_string_pretty_capped(&PartialThenFail, MAX_PLUGIN_SETTINGS_BYTES) {
            Err(PrettyRenderError::Serialize(e)) => {
                assert!(e.to_string().contains("boom"), "{e}");
            }
            other => panic!("expected serialize failure, got {other:?}"),
        }

        // Over-cap pretty output is its own refusal, and an
        // exact-fit document still renders.
        let value = json!({ "a": "x".repeat(100) });
        assert!(matches!(
            to_string_pretty_capped(&value, 16),
            Err(PrettyRenderError::OverCap)
        ));
        let rendered = to_string_pretty_capped(&value, usize::MAX).unwrap();
        assert_eq!(
            to_string_pretty_capped(&value, rendered.len()).unwrap(),
            rendered
        );
        assert!(matches!(
            to_string_pretty_capped(&value, rendered.len() - 1),
            Err(PrettyRenderError::OverCap)
        ));
    }

    #[tokio::test]
    async fn info_view_matches_info_wire_shape() {
        // The borrowed listing view must serialize byte-
        // identically to the owned PluginInfo, or the
        // BoundedRows pre-check would price a different row
        // than the one materialized.
        let dir = write_plugin("echo", &["workspace.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        let infos = manager.list().await;
        let mut views = Vec::new();
        manager
            .visit_info_views(|view| {
                views.push(serde_json::to_value(view).unwrap());
                true
            })
            .await;
        assert_eq!(views.len(), infos.len());
        for (view, info) in views.iter().zip(&infos) {
            assert_eq!(*view, serde_json::to_value(info).unwrap());
        }
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn stored_settings_win_over_overcap_seed_and_clear_it() {
        // A stored object wins over the config seed: an
        // over-cap seed on reload neither refuses the start
        // nor overwrites the stored value, and is cleared
        // instead of retained.
        let home = tempfile::tempdir().unwrap();
        let dir = write_plugin("settings", &["daemon.read", "daemon.manage"]);
        let manager = PluginManager::new(None, Some(home.path().to_path_buf()));
        manager
            .start_plugin_with_settings(dir.path(), None, Some(json!({"theme": "dark"})))
            .await
            .unwrap();
        let over_cap = json!({ "blob": "x".repeat(MAX_PLUGIN_SETTINGS_BYTES) });
        manager
            .replace_registration(dir.path(), "test-plugin", None, Some(over_cap))
            .await
            .unwrap();
        assert_eq!(
            manager.settings("test-plugin").await.unwrap()["theme"],
            "dark"
        );
        let process = manager.get("test-plugin").await.unwrap();
        assert!(
            process.initial_settings.lock().unwrap().is_none(),
            "stored-wins seed retained"
        );
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn settings_seed_get_set_and_persist_across_restart() {
        let home = tempfile::tempdir().unwrap();
        let dir = write_plugin("settings", &["daemon.read", "daemon.manage"]);
        let manager = PluginManager::new(None, Some(home.path().to_path_buf()));
        manager
            .start_plugin_with_settings(dir.path(), None, Some(json!({"theme": "dark"})))
            .await
            .unwrap();
        // Seed is visible at initialize and through host.settings.get;
        // the plugin then writes its own object back.
        let result = manager
            .call_tool("test-plugin", "hostcall", json!({}), &perms(&[]))
            .await
            .unwrap();
        assert_eq!(result["got"]["result"]["settings"]["theme"], "dark");
        assert_eq!(result["set"]["result"]["settings"]["bumped"], true);
        assert_eq!(result["set"]["result"]["settings"]["init"]["theme"], "dark");
        // Operator view + file mode.
        let stored = manager.settings("test-plugin").await.unwrap();
        assert_eq!(stored["theme"], "dark");
        assert_eq!(stored["bumped"], true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(home.path().join("plugin-settings/test-plugin.json"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
            // The settings directory itself is private too.
            let dir_mode = std::fs::metadata(home.path().join("plugin-settings"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(dir_mode, 0o700);
        }
        // Restart: stored settings win over a different config seed.
        manager.shutdown_all().await;
        let manager = PluginManager::new(None, Some(home.path().to_path_buf()));
        manager
            .start_plugin_with_settings(dir.path(), None, Some(json!({"theme": "light"})))
            .await
            .unwrap();
        assert_eq!(
            manager.settings("test-plugin").await.unwrap()["theme"],
            "dark"
        );
        // Operator replace + validation.
        manager
            .set_settings("test-plugin", json!({"theme": "solarized"}))
            .await
            .unwrap();
        assert_eq!(
            manager.settings("test-plugin").await.unwrap()["theme"],
            "solarized"
        );
        assert!(manager
            .set_settings("test-plugin", json!(["not", "an", "object"]))
            .await
            .is_err());
        assert!(manager.settings("unknown-plugin").await.is_err());

        // Gated operator replace: an epoch that moved before
        // the write closure runs (eviction/attenuation while
        // queued on the blocking pool) refuses as a
        // permission denial and leaves the file untouched;
        // a current epoch commits.
        let epoch_counter = Arc::new(AtomicU64::new(0));
        let stale = agents_core::AuthorityEpochSnapshot::capture(epoch_counter.clone());
        epoch_counter.fetch_add(1, Ordering::SeqCst);
        let err = manager
            .set_settings_gated("test-plugin", json!({"theme": "revoked"}), Some(stale))
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::PermissionDenied { .. }), "{err}");
        assert_eq!(
            manager.settings("test-plugin").await.unwrap()["theme"],
            "solarized",
            "stale-epoch settings.set landed"
        );
        manager
            .set_settings_gated(
                "test-plugin",
                json!({"theme": "gated"}),
                Some(agents_core::AuthorityEpochSnapshot::capture(
                    epoch_counter.clone(),
                )),
            )
            .await
            .unwrap();
        assert_eq!(
            manager.settings("test-plugin").await.unwrap()["theme"],
            "gated"
        );
        manager.shutdown_all().await;

        // Without daemon.manage the plugin cannot write settings.
        let home = tempfile::tempdir().unwrap();
        let dir = write_plugin("settings", &["daemon.read"]);
        let manager = PluginManager::new(None, Some(home.path().to_path_buf()));
        manager.start_plugin(dir.path(), None).await.unwrap();
        let result = manager
            .call_tool("test-plugin", "hostcall", json!({}), &perms(&[]))
            .await
            .unwrap();
        assert_eq!(result["set"]["error"]["code"], -32003);
        manager.shutdown_all().await;
    }

    #[test]
    fn protocol_version_missing_invalid_unsupported_distinguished() {
        assert!(validate_protocol_version("p", &json!({"protocolVersion": 1})).is_ok());
        let missing = validate_protocol_version("p", &json!({})).unwrap_err();
        assert!(missing.contains("missing required"), "{missing}");
        for bad in [json!("1"), json!(1.0), json!(null), json!(-1), json!(true)] {
            let err = validate_protocol_version("p", &json!({"protocolVersion": bad})).unwrap_err();
            assert!(err.contains("must be the integer 1"), "{err}");
        }
        for version in [0, 2] {
            let err =
                validate_protocol_version("p", &json!({"protocolVersion": version})).unwrap_err();
            assert!(err.contains("unsupported"), "{err}");
        }
    }

    #[test]
    fn git_url_password_rejected_every_scheme_without_echo() {
        for url in [
            "https://user:pw123@example.com/r.git",
            "https://token123@example.com/r.git",
            "http://user:pw123@example.com/r.git",
            "ssh://git:pw123@example.com/r.git",
            "git://user:pw123@example.com/r.git",
            "file://user:pw123@example.com/r.git",
            "user:pw123@example.com:r.git",
            "HTTPS://token123@example.com/r.git",
            "Https://user:pw123@example.com/r.git",
        ] {
            let err = validate_git_url("p", url).unwrap_err().to_string();
            assert!(!err.contains("pw123"), "password echoed: {err}");
            assert!(!err.contains("token123"), "token echoed: {err}");
        }
        for url in [
            "https://example.com/r.git",
            "ssh://git@example.com/r.git",
            "git@example.com:r.git",
            "file:///tmp/r.git",
            "/tmp/r.git",
            "./r.git",
        ] {
            assert!(validate_git_url("p", url).is_ok(), "{url}");
        }
    }

    #[test]
    fn git_url_plaintext_rejected_off_loopback() {
        // http:// and git:// substitute plugin code under a
        // network attacker; only loopback (local dev) survives.
        for url in [
            "http://example.com/r.git",
            "HTTP://example.com/r.git",
            "git://example.com/r.git",
            "http://192.168.1.10/r.git",
            "http://10.0.0.5:8080/r.git",
            "git://[2001:db8::1]/r.git",
            // Userinfo/host confusion must not read as loopback.
            "git://localhost@example.com/r.git",
            "http://localhost.evil.example/r.git",
            "http://127.0.0.1.evil.example/r.git",
        ] {
            let err = validate_git_url("p", url).unwrap_err().to_string();
            assert!(err.contains("plaintext"), "{url}: {err}");
        }
        for url in [
            "http://localhost/r.git",
            "http://localhost:8080/r.git",
            "http://dev.localhost/r.git",
            "http://127.0.0.1/r.git",
            "http://127.5.0.9:9418/r.git",
            "git://[::1]/r.git",
            "git://localhost/r.git",
            "https://example.com/r.git",
            "ssh://git@example.com/r.git",
        ] {
            assert!(validate_git_url("p", url).is_ok(), "{url}");
        }
    }

    #[test]
    fn resolve_program_bare_name_fails_closed() {
        let dir = Path::new("/plugins/example");
        // Bare name no trusted PATH entry provides: None, never
        // the bare name for a cwd/PATH search to steer.
        assert_eq!(
            resolve_program(dir, "definitely-not-a-real-binary-xyz"),
            None
        );
        // Explicit paths are the plugin's own executable.
        assert_eq!(
            resolve_program(dir, "./plugin-bin"),
            Some(dir.join("./plugin-bin"))
        );
        assert_eq!(
            resolve_program(dir, "/opt/plugin/bin"),
            Some(PathBuf::from("/opt/plugin/bin"))
        );
        // A bare name that does resolve is absolute.
        if let Some(sh) = resolve_program(dir, "sh") {
            assert!(sh.is_absolute(), "{sh:?}");
        }
    }

    #[tokio::test]
    async fn corrupt_settings_fail_start_and_operator_read_until_repaired() {
        let home = tempfile::tempdir().unwrap();
        let dir = write_plugin("echo", &["workspace.read"]);
        let settings_dir = home.path().join("plugin-settings");
        std::fs::create_dir_all(&settings_dir).unwrap();
        std::fs::write(settings_dir.join("test-plugin.json"), "{not json").unwrap();
        let manager = PluginManager::new(None, Some(home.path().to_path_buf()));
        let err = manager
            .start_plugin_with_settings(dir.path(), None, Some(json!({"theme": "dark"})))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("not valid JSON"), "{err}");
        // Visible failed entry; operator read surfaces the same error.
        assert_eq!(manager.list().await[0].status, PluginStatus::Failed);
        assert!(manager.settings("test-plugin").await.is_err());
        // Operator replace repairs without reading the corrupt file,
        // then restart initializes with the repaired object.
        manager
            .set_settings("test-plugin", json!({"theme": "repaired"}))
            .await
            .unwrap();
        manager.restart("test-plugin").await.unwrap();
        assert_eq!(
            manager.settings("test-plugin").await.unwrap()["theme"],
            "repaired"
        );
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn usage_source_contribution_check_and_list() {
        let dir = write_plugin("usage", &["daemon.read"]);
        let manager = PluginManager::new(None, None);
        let info = manager.start_plugin(dir.path(), None).await.unwrap();
        assert_eq!(info.usage_sources.len(), 1);
        assert_eq!(info.usage_sources[0].id, "quota");
        let report = manager
            .check_usage("test-plugin", "quota", &perms(&["daemon.read"]))
            .await
            .unwrap();
        assert_eq!(report["usedPercent"], 42);
        assert_eq!(report["pluginId"], "test-plugin");
        assert_eq!(report["sourceId"], "quota");
        // Caller without the required permission is denied.
        let err = manager
            .check_usage("test-plugin", "quota", &perms(&[]))
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::PermissionDenied { .. }), "{err}");
        // Unknown source is an explicit error, not an empty report.
        assert!(manager
            .check_usage("test-plugin", "nope", &perms(&["daemon.read"]))
            .await
            .is_err());
        let reports = manager.list_usage_reports(&perms(&["daemon.read"])).await;
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0]["usedPercent"], 42);
        manager.shutdown_all().await;

        // Operator grants nothing: source still declared, check denied
        // because the plugin itself was not granted daemon.read.
        let dir = write_plugin("usage", &["daemon.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), Some(&[])).await.unwrap();
        let err = manager
            .check_usage("test-plugin", "quota", &perms(&["daemon.read"]))
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::PermissionDenied { .. }), "{err}");
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn plugin_list_and_usage_reports_are_id_ordered() {
        // Start in reverse id order; listings must follow plugin
        // id, not start/HashMap order.
        let dirs: Vec<_> = ["c-plugin", "b-plugin", "a-plugin"]
            .iter()
            .map(|id| write_plugin_with_id("usage", &["daemon.read"], id))
            .collect();
        let manager = PluginManager::new(None, None);
        for dir in &dirs {
            manager.start_plugin(dir.path(), None).await.unwrap();
        }
        let listed: Vec<String> = manager.list().await.iter().map(|p| p.id.clone()).collect();
        assert_eq!(listed, vec!["a-plugin", "b-plugin", "c-plugin"]);
        let reports = manager.list_usage_reports(&perms(&["daemon.read"])).await;
        let reported: Vec<&str> = reports
            .iter()
            .map(|r| r["pluginId"].as_str().unwrap())
            .collect();
        assert_eq!(reported, vec!["a-plugin", "b-plugin", "c-plugin"]);
        assert!(reports.iter().all(|r| r["sourceId"] == "quota"));
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn disabled_manager_lists_empty_and_names_plugins_disabled() {
        // `pluginsEnabled: false`: list/reports are empty
        // success; a named lookup is Disabled (wire
        // `plugins_disabled`), not NotFound. Clearing the flag
        // (reload after enabling) restores NotFound.
        let manager = PluginManager::new(None, None);
        manager.set_plugins_disabled(true);
        assert!(manager.list().await.is_empty());
        assert!(manager
            .list_usage_reports(&perms(&["daemon.read"]))
            .await
            .is_empty());
        let err = manager.logs("echo").await.unwrap_err();
        assert!(matches!(err, PluginError::Disabled(_)), "{err:?}");
        manager.set_plugins_disabled(false);
        let err = manager.logs("echo").await.unwrap_err();
        assert!(matches!(err, PluginError::NotFound(_)), "{err:?}");
    }

    #[tokio::test]
    async fn list_usage_reports_respawns_crashed_and_failed_but_not_stopped() {
        // Generation 1 declares a usage source, then crashes on
        // the first check. Generation 2 fails initialize (so the
        // registration lands in `Failed` with last-known
        // declarations retained). Generation 3 is healthy.
        let dir = write_plugin("usage-crash-initfail", &["daemon.read"]);
        let mut manager = PluginManager::new(None, None);
        // Inject a tiny restart backoff: the second respawn
        // waits base (200ms in production) after the first,
        // and a fixed sleep past it flaked under load.
        manager.restart_backoff_base = Duration::from_millis(5);
        manager.restart_backoff_cap = Duration::from_millis(5);
        manager.start_plugin(dir.path(), None).await.unwrap();
        assert_eq!(spawn_count(&dir), 1);
        assert!(manager
            .check_usage("test-plugin", "quota", &perms(&["daemon.read"]))
            .await
            .is_err());
        assert_eq!(manager.list().await[0].status, PluginStatus::Crashed);

        // Unauthorized caller: authorization runs against the
        // last-known declarations before any respawn, so listing
        // yields an error entry and spawns nothing.
        let reports = manager.list_usage_reports(&perms(&[])).await;
        assert_eq!(reports.len(), 1, "{reports:?}");
        assert!(reports[0]["error"].is_string(), "{reports:?}");
        assert_eq!(spawn_count(&dir), 1, "unauthorized list respawned");

        // Authorized: listing respawns the crashed plugin; this
        // generation fails initialize, so the entry is an error
        // and the registration is now `Failed`, not gone.
        let reports = manager.list_usage_reports(&perms(&["daemon.read"])).await;
        assert_eq!(reports.len(), 1, "{reports:?}");
        assert!(reports[0]["error"].is_string(), "{reports:?}");
        assert_eq!(spawn_count(&dir), 2);
        assert_eq!(manager.list().await[0].status, PluginStatus::Failed);

        // Failed (not stopped/terminal) also respawns from
        // last-known on the next authorized list. Condition-
        // wait on the spawn count instead of sleeping out the
        // backoff: a list inside the backoff window returns
        // an error entry and spawns nothing, so retrying is
        // safe until generation 3 lands.
        let deadline = Instant::now() + Duration::from_secs(10);
        let reports = loop {
            let reports = manager.list_usage_reports(&perms(&["daemon.read"])).await;
            if spawn_count(&dir) == 3 {
                break reports;
            }
            assert!(
                Instant::now() < deadline,
                "failed plugin never respawned: {reports:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        assert_eq!(reports.len(), 1, "{reports:?}");
        assert_eq!(reports[0]["usedPercent"], 42, "{reports:?}");
        assert_eq!(reports[0]["pluginId"], "test-plugin");
        assert_eq!(reports[0]["sourceId"], "quota");
        assert_eq!(spawn_count(&dir), 3);
        assert_eq!(manager.list().await[0].status, PluginStatus::Running);

        // Stopped/terminal: listing skips it and never resurrects.
        manager.stop("test-plugin").await.unwrap();
        let reports = manager.list_usage_reports(&perms(&["daemon.read"])).await;
        assert!(reports.is_empty(), "{reports:?}");
        assert_eq!(spawn_count(&dir), 3, "stopped plugin respawned");
        manager.shutdown_all().await;
        let reports = manager.list_usage_reports(&perms(&["daemon.read"])).await;
        assert!(reports.is_empty(), "{reports:?}");
        assert_eq!(spawn_count(&dir), 3, "shut-down plugin respawned");
    }

    #[tokio::test]
    async fn run_bounded_until_caps_concurrency_and_preserves_order() {
        let current = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        // Later items finish first once started, so completion
        // order differs from slot order.
        let futures: Vec<_> = (0..20usize)
            .map(|index| {
                let current = current.clone();
                let peak = peak.clone();
                async move {
                    let now = current.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(10 + (20 - index) as u64)).await;
                    current.fetch_sub(1, Ordering::SeqCst);
                    index
                }
            })
            .collect();
        let results = run_bounded_until(
            futures,
            MAX_CONCURRENT_USAGE_CHECKS,
            Some(tokio::time::Instant::now() + Duration::from_secs(10)),
            |_slot, value| value,
        )
        .await;
        assert_eq!(
            results,
            (0..20usize).map(Some).collect::<Vec<_>>(),
            "slot order not preserved"
        );
        assert_eq!(
            peak.load(Ordering::SeqCst),
            MAX_CONCURRENT_USAGE_CHECKS,
            "concurrency cap not reached or exceeded"
        );

        // Deadline: finished slots keep their value, in-flight
        // and never-started slots come back empty instead of
        // extending the run.
        let started = Instant::now();
        let futures: Vec<_> = (0..5usize)
            .map(|index| async move {
                if index == 0 {
                    index
                } else {
                    tokio::time::sleep(Duration::from_secs(30)).await;
                    index
                }
            })
            .collect();
        let results = run_bounded_until(
            futures,
            2,
            Some(tokio::time::Instant::now() + Duration::from_millis(150)),
            |_slot, value| value,
        )
        .await;
        assert_eq!(results, vec![Some(0), None, None, None, None]);
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "deadline did not bound the run: {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn list_usage_reports_slow_sources_hit_total_deadline_in_order() {
        // Four sources that each sleep 0.6s in the plugin,
        // checked under a 250ms total deadline: every source
        // gets a deadline error entry in sorted order and the
        // listing returns near the deadline, not after
        // 4 x per-request timeouts.
        let dir = write_plugin("usage-slow-many", &["daemon.read"]);
        let mut manager = PluginManager::new(None, None);
        manager.usage_list_timeout = Duration::from_millis(250);
        manager.start_plugin(dir.path(), None).await.unwrap();
        let started = Instant::now();
        let reports = manager.list_usage_reports(&perms(&["daemon.read"])).await;
        let elapsed = started.elapsed();
        let source_ids: Vec<&str> = reports
            .iter()
            .map(|r| r["sourceId"].as_str().unwrap())
            .collect();
        assert_eq!(source_ids, vec!["s0", "s1", "s2", "s3"], "{reports:?}");
        assert!(
            reports.iter().all(|r| {
                r["pluginId"] == "test-plugin"
                    && r["error"]
                        .as_str()
                        .is_some_and(|e| e.contains("list deadline"))
            }),
            "{reports:?}"
        );
        assert!(
            elapsed < Duration::from_secs(2),
            "listing ignored its total deadline: {elapsed:?}"
        );
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn list_usage_reports_checks_slow_plugins_concurrently() {
        // Six plugins whose one source each sleeps 0.6s:
        // sequential checking would take ~3.6s; bounded
        // concurrency overlaps them and keeps id order.
        let dirs: Vec<_> = (0..6)
            .map(|i| {
                write_plugin_with_id("usage-slow", &["daemon.read"], &format!("slow-{i}-plugin"))
            })
            .collect();
        let manager = PluginManager::new(None, None);
        for dir in &dirs {
            manager.start_plugin(dir.path(), None).await.unwrap();
        }
        let started = Instant::now();
        let reports = manager.list_usage_reports(&perms(&["daemon.read"])).await;
        let elapsed = started.elapsed();
        assert_eq!(reports.len(), 6, "{reports:?}");
        assert!(
            reports
                .iter()
                .all(|r| r["usedPercent"] == 42 && r["sourceId"] == "quota"),
            "{reports:?}"
        );
        let reported: Vec<&str> = reports
            .iter()
            .map(|r| r["pluginId"].as_str().unwrap())
            .collect();
        assert_eq!(
            reported,
            (0..6)
                .map(|i| format!("slow-{i}-plugin"))
                .collect::<Vec<_>>()
                .iter()
                .map(|id| id.as_str())
                .collect::<Vec<_>>()
        );
        assert!(
            elapsed < Duration::from_secs(2),
            "slow sources were checked sequentially: {elapsed:?}"
        );
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn tunnel_provider_contribution_status_open_close() {
        let dir = write_plugin("tunnel", &["daemon.read"]);
        let manager = PluginManager::new(None, None);
        let info = manager.start_plugin(dir.path(), None).await.unwrap();
        assert_eq!(info.tunnel_providers.len(), 1);
        assert_eq!(info.tunnel_providers[0].id, "edge");
        let status = manager
            .tunnel_status("test-plugin", "edge", &perms(&["daemon.read"]))
            .await
            .unwrap();
        assert_eq!(status["status"], "ready");
        assert_eq!(status["pluginId"], "test-plugin");
        assert_eq!(status["providerId"], "edge");
        let opened = manager
            .tunnel_open(
                "test-plugin",
                "edge",
                json!({"id": "web", "host": "127.0.0.1", "port": 3000}),
                &perms(&["daemon.read"]),
            )
            .await
            .unwrap();
        assert_eq!(opened["url"], "https://web.example.test");
        assert_eq!(opened["target"]["port"], 3000);
        let exposure = opened["exposureId"].as_str().unwrap().to_string();
        assert_eq!(opened["exposure"], exposure);
        let closed = manager
            .tunnel_close("test-plugin", "edge", &exposure, &perms(&["daemon.read"]))
            .await
            .unwrap();
        assert_eq!(closed["status"], "closed");
        assert_eq!(closed["exposureId"], exposure);
        // Caller without the required permission is denied.
        let err = manager
            .tunnel_status("test-plugin", "edge", &perms(&[]))
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::PermissionDenied { .. }), "{err}");
        // label/slug pass through when present and non-empty.
        let opened = manager
            .tunnel_open(
                "test-plugin",
                "edge",
                json!({"id": "web", "host": "127.0.0.1", "port": 3000,
                       "label": "Web dev", "slug": "web"}),
                &perms(&["daemon.read"]),
            )
            .await
            .unwrap();
        assert_eq!(opened["target"]["label"], "Web dev");
        assert_eq!(opened["target"]["slug"], "web");
        // Invalid target and unknown provider are explicit errors.
        // Blank or non-string label/slug are refused by the
        // manager, never passed to the plugin.
        for target in [
            json!({"id": "web", "host": "127.0.0.1", "port": 0}),
            json!({"id": "web", "host": "127.0.0.1", "port": 3000, "label": ""}),
            json!({"id": "web", "host": "127.0.0.1", "port": 3000, "label": "  "}),
            json!({"id": "web", "host": "127.0.0.1", "port": 3000, "label": 42}),
            json!({"id": "web", "host": "127.0.0.1", "port": 3000, "slug": ""}),
            json!({"id": "web", "host": "127.0.0.1", "port": 3000, "slug": null}),
            // Extra fields never pass through to the plugin,
            // however small; oversize/URL-shaped values refuse.
            json!({"id": "web", "host": "127.0.0.1", "port": 3000, "extra": "x"}),
            json!({"id": "x".repeat(257), "host": "127.0.0.1", "port": 3000}),
            json!({"id": "web", "host": "https://127.0.0.1", "port": 3000}),
            json!({"id": "web", "host": "user@127.0.0.1", "port": 3000}),
            json!({"id": "web", "host": "127.0.0.1", "port": 3000,
                   "label": "x".repeat(257)}),
            json!({"id": "web", "host": "127.0.0.1", "port": 3000,
                   "slug": "a/b"}),
            json!("not-an-object"),
        ] {
            assert!(
                manager
                    .tunnel_open("test-plugin", "edge", target, &perms(&["daemon.read"]))
                    .await
                    .is_err(),
                "invalid tunnel target accepted"
            );
        }
        assert!(manager
            .tunnel_status("test-plugin", "nope", &perms(&["daemon.read"]))
            .await
            .is_err());
        manager.shutdown_all().await;

        // Operator grants nothing: provider declared, status denied
        // because the plugin itself was not granted daemon.read.
        let dir = write_plugin("tunnel", &["daemon.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), Some(&[])).await.unwrap();
        let err = manager
            .tunnel_status("test-plugin", "edge", &perms(&["daemon.read"]))
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::PermissionDenied { .. }), "{err}");
        manager.shutdown_all().await;
    }

    #[test]
    fn tunnel_target_sanitized_to_allowlisted_fields() {
        let sanitized = PluginManager::validate_tunnel_target(
            "p",
            &json!({"id": "web", "host": "::1", "port": 3000,
                    "label": "Web dev", "slug": "web"}),
        )
        .unwrap();
        assert_eq!(
            sanitized,
            json!({"id": "web", "host": "::1", "port": 3000,
                   "label": "Web dev", "slug": "web"})
        );
        // Oversize ids refuse without echoing the value.
        let huge = "x".repeat(4096);
        let err = PluginManager::validate_contribution_id("p", "providerId", &huge).unwrap_err();
        assert!(!err.to_string().contains(&huge), "{err}");
    }

    fn tunnel_target() -> Value {
        json!({"id": "web", "host": "127.0.0.1", "port": 3000})
    }

    async fn fill_exposures(manager: &PluginManager, count: usize) {
        let mut exposures = manager.lock_exposures();
        for i in 0..count {
            exposures.insert(
                format!("exp-dummy-{i}"),
                TunnelExposure {
                    plugin_id: "test-plugin".to_string(),
                    provider_id: "edge".to_string(),
                    live: true,
                    closing: None,
                },
            );
        }
    }

    async fn open_exposure(manager: &PluginManager) -> String {
        manager
            .tunnel_open(
                "test-plugin",
                "edge",
                tunnel_target(),
                &perms(&["daemon.read"]),
            )
            .await
            .unwrap()["exposureId"]
            .as_str()
            .unwrap()
            .to_string()
    }

    #[tokio::test]
    async fn tunnel_open_cap_reservation_is_atomic_under_concurrency() {
        // One slot left, four concurrent slow opens: exactly
        // one reserves it and succeeds; the rest refuse at
        // the cap instead of all passing the check, awaiting
        // the plugin, and inserting past the cap.
        let dir = write_plugin("tunnel-slow", &["daemon.read"]);
        let manager = Arc::new(PluginManager::new(None, None));
        manager.start_plugin(dir.path(), None).await.unwrap();
        fill_exposures(&manager, MAX_TUNNEL_EXPOSURES - 1).await;
        let mut opens = Vec::new();
        for _ in 0..4 {
            let manager = manager.clone();
            opens.push(tokio::spawn(async move {
                manager
                    .tunnel_open(
                        "test-plugin",
                        "edge",
                        tunnel_target(),
                        &perms(&["daemon.read"]),
                    )
                    .await
            }));
        }
        let mut succeeded = 0;
        let mut capped = 0;
        for open in opens {
            match open.await.unwrap() {
                Ok(_) => succeeded += 1,
                Err(e) => {
                    assert!(e.to_string().contains("too many open"), "{e}");
                    capped += 1;
                }
            }
        }
        assert_eq!(succeeded, 1);
        assert_eq!(capped, 3);
        assert_eq!(manager.lock_exposures().len(), MAX_TUNNEL_EXPOSURES);
        manager.shutdown_all().await;
        assert!(manager.lock_exposures().is_empty());
    }

    #[tokio::test]
    async fn tunnel_open_reservation_released_on_error_and_stamp_failure() {
        // One slot left. Attempt 1: plugin error. Attempt 2:
        // non-object result (stamp validation). Neither may
        // leak the reserved slot: attempt 3 still gets it,
        // and only then is the cap full.
        let dir = write_plugin("tunnel-flaky", &["daemon.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        fill_exposures(&manager, MAX_TUNNEL_EXPOSURES - 1).await;
        let err = manager
            .tunnel_open(
                "test-plugin",
                "edge",
                tunnel_target(),
                &perms(&["daemon.read"]),
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("open boom"), "{err}");
        assert_eq!(
            manager.lock_exposures().len(),
            MAX_TUNNEL_EXPOSURES - 1,
            "plugin error leaked the reservation"
        );
        let err = manager
            .tunnel_open(
                "test-plugin",
                "edge",
                tunnel_target(),
                &perms(&["daemon.read"]),
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("non-object"), "{err}");
        assert_eq!(
            manager.lock_exposures().len(),
            MAX_TUNNEL_EXPOSURES - 1,
            "stamp failure leaked the reservation"
        );
        manager
            .tunnel_open(
                "test-plugin",
                "edge",
                tunnel_target(),
                &perms(&["daemon.read"]),
            )
            .await
            .unwrap();
        assert_eq!(manager.lock_exposures().len(), MAX_TUNNEL_EXPOSURES);
        let err = manager
            .tunnel_open(
                "test-plugin",
                "edge",
                tunnel_target(),
                &perms(&["daemon.read"]),
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("too many open"), "{err}");
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn tunnel_open_reservation_released_when_caller_aborts() {
        // Aborting the open future while the plugin request
        // is in flight must release the reserved slot
        // synchronously, every time: repeated aborts cannot
        // eat the cap, and a later open still succeeds.
        let dir = write_plugin("tunnel-slow", &["daemon.read"]);
        let manager = Arc::new(PluginManager::new(None, None));
        manager.start_plugin(dir.path(), None).await.unwrap();
        for attempt in 0..3 {
            let opening = {
                let manager = manager.clone();
                tokio::spawn(async move {
                    manager
                        .tunnel_open(
                            "test-plugin",
                            "edge",
                            tunnel_target(),
                            &perms(&["daemon.read"]),
                        )
                        .await
                })
            };
            // Wait until the reservation is actually held,
            // then abort mid-request (the plugin sleeps 0.5s).
            let wait_started = Instant::now();
            while manager.lock_exposures().is_empty() {
                assert!(
                    wait_started.elapsed() < Duration::from_secs(5),
                    "attempt {attempt}: reservation never appeared"
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            opening.abort();
            assert!(
                opening.await.unwrap_err().is_cancelled(),
                "attempt {attempt}: open task was not cancelled"
            );
            assert!(
                manager.lock_exposures().is_empty(),
                "attempt {attempt}: aborted open leaked its reservation"
            );
        }
        // The cap is fully restored: with all but one slot
        // filled, one more open (queued behind the aborted
        // requests in the plugin) still gets the last slot.
        fill_exposures(&manager, MAX_TUNNEL_EXPOSURES - 1).await;
        open_exposure(&manager).await;
        assert_eq!(manager.lock_exposures().len(), MAX_TUNNEL_EXPOSURES);
        manager.shutdown_all().await;
        assert!(manager.lock_exposures().is_empty());
    }

    /// Condition-wait with a deadline: poll `cond` until it
    /// holds, panicking with `what` instead of hanging (or
    /// sleeping a fixed delay and assuming) when it never
    /// does.
    async fn wait_until(what: &str, mut cond: impl FnMut() -> bool) {
        let started = Instant::now();
        while !cond() {
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "{what} never happened"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Wait until at least `expected` tasks are queued on
    /// the process's lifecycle lock.
    async fn wait_lifecycle_waiters(process: &PluginProcess, expected: usize) {
        wait_until("lifecycle waiter queueing", || {
            process.lifecycle_waiters.load(Ordering::SeqCst) >= expected
        })
        .await;
    }

    /// Wait until at least `expected` tasks are queued on
    /// the process's stdin lock.
    async fn wait_stdin_waiters(process: &PluginProcess, expected: usize) {
        wait_until("stdin waiter queueing", || {
            process.stdin_waiters.load(Ordering::SeqCst) >= expected
        })
        .await;
    }

    /// Await `fut` with a deadline: a lifecycle/shutdown
    /// await that wedges fails the test naming the step
    /// instead of hanging the suite until the CI timeout.
    async fn within<T>(what: &str, fut: impl std::future::Future<Output = T>) -> T {
        tokio::time::timeout(Duration::from_secs(10), fut)
            .await
            .unwrap_or_else(|_| panic!("{what} did not settle within 10s"))
    }

    /// Wait until at least `expected` tasks are queued on
    /// the process's inner lock.
    async fn wait_inner_waiters(process: &PluginProcess, expected: usize) {
        wait_until("inner waiter queueing", || {
            process.inner_waiters.load(Ordering::SeqCst) >= expected
        })
        .await;
    }

    /// Wait until the plugin's recorded grandchild pid is
    /// dead. The grandchild modes write `grandchild-pid`
    /// before the initialize reply, so the pid is known
    /// once start returns; a group-killed grandchild dies
    /// at once, while an orphaned one lives until its
    /// marker lands (~1s) and then exits — either way the
    /// marker assert after this wait is decided, without
    /// sleeping a fixed negative delay. Non-Unix has no
    /// pid probe, so it keeps the fixed wait past the
    /// marker deadline.
    async fn wait_grandchild_dead(dir: &tempfile::TempDir) {
        #[cfg(unix)]
        {
            let pid: i32 = std::fs::read_to_string(dir.path().join("grandchild-pid"))
                .expect("grandchild pid recorded at initialize")
                .trim()
                .parse()
                .expect("grandchild pid parses");
            wait_until("grandchild exit", || {
                // SAFETY: signal 0 only probes existence.
                unsafe { libc::kill(pid, 0) != 0 }
            })
            .await;
        }
        #[cfg(not(unix))]
        {
            let _ = dir;
            tokio::time::sleep(Duration::from_millis(1600)).await;
        }
    }

    async fn wait_for_spawn_count(dir: &tempfile::TempDir, expected: usize) {
        let started = Instant::now();
        while spawn_count(dir) != expected {
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "spawn count never reached {expected} (at {})",
                spawn_count(dir)
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    async fn wait_for_file_line(path: &std::path::Path, needle: &str) {
        let wait_started = Instant::now();
        loop {
            if std::fs::read_to_string(path)
                .is_ok_and(|text| text.lines().any(|line| line == needle))
            {
                return;
            }
            assert!(
                wait_started.elapsed() < Duration::from_secs(10),
                "{needle} never appeared in {}",
                path.display()
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn tunnel_open_abort_after_plugin_opened_sends_detached_close() {
        // The plugin recorded the open and is still settling
        // it when the caller aborts: releasing the reservation
        // alone would leak a live plugin-side exposure nothing
        // tracks. The guard must send a detached close by
        // exposure id (queued after the open on the same
        // stream), and the slot must be free.
        let dir = write_plugin("tunnel-slow", &["daemon.read"]);
        let manager = Arc::new(PluginManager::new(None, None));
        manager.start_plugin(dir.path(), None).await.unwrap();
        let opening = {
            let manager = manager.clone();
            tokio::spawn(async move {
                manager
                    .tunnel_open(
                        "test-plugin",
                        "edge",
                        tunnel_target(),
                        &perms(&["daemon.read"]),
                    )
                    .await
            })
        };
        // Wait until the plugin actually received the open
        // (it sleeps 0.5s before answering), then abort.
        let wait_started = Instant::now();
        let exposure_id = loop {
            if let Ok(text) = std::fs::read_to_string(dir.path().join("tunnel-opened")) {
                if let Some(line) = text.lines().next() {
                    break line.to_string();
                }
            }
            assert!(
                wait_started.elapsed() < Duration::from_secs(10),
                "plugin never received the open"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        opening.abort();
        assert!(opening.await.unwrap_err().is_cancelled());
        assert!(
            manager.lock_exposures().is_empty(),
            "aborted open leaked its reservation"
        );
        wait_for_file_line(&dir.path().join("tunnel-closed"), &exposure_id).await;
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn tunnel_close_abort_restores_live_entry_and_retry_settles() {
        // Claim-before-await: aborting a close the plugin is
        // still settling restores the entry to plain live
        // (not removed, not stuck claimed), a concurrent
        // second close during the claim refuses, and a retry
        // settles removal.
        let dir = write_plugin("tunnel-close-slow", &["daemon.read"]);
        let manager = Arc::new(PluginManager::new(None, None));
        manager.start_plugin(dir.path(), None).await.unwrap();
        let exposure = open_exposure(&manager).await;
        let closing = {
            let manager = manager.clone();
            let exposure = exposure.clone();
            tokio::spawn(async move {
                manager
                    .tunnel_close("test-plugin", "edge", &exposure, &perms(&["daemon.read"]))
                    .await
            })
        };
        // Wait until the plugin received the close (it sleeps
        // 0.5s before answering); the entry is claimed meanwhile.
        wait_for_file_line(&dir.path().join("tunnel-closed"), &exposure).await;
        {
            let exposures = manager.lock_exposures();
            let entry = exposures.get(&exposure).expect("claimed entry tracked");
            assert!(entry.live && entry.closing.is_some(), "entry not claimed");
        }
        assert!(
            manager
                .tunnel_close("test-plugin", "edge", &exposure, &perms(&["daemon.read"]))
                .await
                .is_err(),
            "concurrent second close accepted during claim"
        );
        closing.abort();
        assert!(closing.await.unwrap_err().is_cancelled());
        {
            let exposures = manager.lock_exposures();
            let entry = exposures.get(&exposure).expect("entry restored");
            assert!(entry.live && entry.closing.is_none(), "claim not restored");
        }
        // Retry settles: queued behind the aborted close in
        // the plugin, then removes the entry.
        let closed = manager
            .tunnel_close("test-plugin", "edge", &exposure, &perms(&["daemon.read"]))
            .await
            .unwrap();
        assert_eq!(closed["status"], "closed");
        assert!(manager.lock_exposures().is_empty());
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn tunnel_close_plugin_unknown_settles_removal() {
        // The plugin answers unknown-exposure (an earlier
        // aborted close already landed plugin-side): the
        // error surfaces, but the entry must not stay live
        // forever consuming the cap.
        let dir = write_plugin("tunnel-close-unknown", &["daemon.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        let exposure = open_exposure(&manager).await;
        let err = manager
            .tunnel_close("test-plugin", "edge", &exposure, &perms(&["daemon.read"]))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("unknown tunnel exposure"), "{err}");
        assert!(
            manager.lock_exposures().is_empty(),
            "plugin-unknown close left a live entry"
        );
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn tunnel_exposures_cleared_on_stop_restart_replace_and_shutdown() {
        let dir = write_plugin("tunnel", &["daemon.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        // Stop clears; the old id is no longer closable, and
        // a restart revives the plugin with a clean slate.
        let exposure = open_exposure(&manager).await;
        manager.stop("test-plugin").await.unwrap();
        assert!(manager.lock_exposures().is_empty(), "stop kept exposures");
        manager.restart("test-plugin").await.unwrap();
        assert!(
            manager
                .tunnel_close("test-plugin", "edge", &exposure, &perms(&["daemon.read"]))
                .await
                .is_err(),
            "pre-stop exposure still closable after restart"
        );
        // Restart clears.
        let exposure = open_exposure(&manager).await;
        manager.restart("test-plugin").await.unwrap();
        assert!(
            manager.lock_exposures().is_empty(),
            "restart kept exposures"
        );
        assert!(
            manager
                .tunnel_close("test-plugin", "edge", &exposure, &perms(&["daemon.read"]))
                .await
                .is_err(),
            "pre-restart exposure still closable"
        );
        // Replace-registration (reload) clears.
        let exposure = open_exposure(&manager).await;
        manager
            .replace_registration(dir.path(), "test-plugin", None, None)
            .await
            .unwrap();
        assert!(
            manager.lock_exposures().is_empty(),
            "replace_registration kept exposures"
        );
        assert!(
            manager
                .tunnel_close("test-plugin", "edge", &exposure, &perms(&["daemon.read"]))
                .await
                .is_err(),
            "pre-replace exposure still closable"
        );
        // Shutdown clears everything.
        open_exposure(&manager).await;
        assert_eq!(manager.lock_exposures().len(), 1);
        manager.shutdown_all().await;
        assert!(
            manager.lock_exposures().is_empty(),
            "shutdown kept exposures"
        );
    }

    #[tokio::test]
    async fn worktree_manager_contribution_create_remove_restore() {
        let dir = write_plugin("worktree", &["workspace.write"]);
        let manager = PluginManager::new(None, None);
        let info = manager.start_plugin(dir.path(), None).await.unwrap();
        let declared = info.worktree_manager.expect("worktree manager declared");
        assert!(declared.has_remove);
        assert!(!declared.has_restore);
        let created = manager
            .worktree_create(
                "test-plugin",
                json!({"cwd": "/repo", "action": "branch-off", "worktreeSlug": "feat-x"}),
                &perms(&["workspace.write"]),
            )
            .await
            .unwrap();
        assert_eq!(created["op"], "plugin.worktree.create");
        assert_eq!(created["pluginId"], "test-plugin");
        assert_eq!(created["request"]["worktreeSlug"], "feat-x");
        let removed = manager
            .worktree_remove(
                "test-plugin",
                json!({"worktreeRoot": "/tmp/wt-1"}),
                &perms(&["workspace.write"]),
            )
            .await
            .unwrap();
        assert_eq!(removed["op"], "plugin.worktree.remove");
        // Restore was not advertised: explicit error, not a fake success.
        assert!(manager
            .worktree_restore(
                "test-plugin",
                json!({"worktreeRoot": "/tmp/wt-1"}),
                &perms(&["workspace.write"]),
            )
            .await
            .is_err());
        // Caller without the required permission is denied, and a
        // request without any path is rejected before the plugin.
        let err = manager
            .worktree_create("test-plugin", json!({"cwd": "/repo"}), &perms(&[]))
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::PermissionDenied { .. }), "{err}");
        assert!(manager
            .worktree_create("test-plugin", json!({}), &perms(&["workspace.write"]))
            .await
            .is_err());
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn malformed_line_ignored_and_counted() {
        let dir = write_plugin("garbage", &["workspace.read"]);
        let manager = PluginManager::new(None, None);
        let info = manager.start_plugin(dir.path(), None).await.unwrap();
        assert_eq!(info.status, PluginStatus::Running);
        assert_eq!(manager.list().await[0].malformed_lines, 1);
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn timeout_and_crash_then_restart() {
        let dir = write_plugin("slow", &["workspace.read"]);
        let mut manager = PluginManager::new(None, None);
        manager.request_timeout = Duration::from_millis(200);
        manager.start_plugin(dir.path(), None).await.unwrap();
        let err = manager
            .call_tool(
                "test-plugin",
                "echo",
                json!({}),
                &perms(&["workspace.read"]),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::Timeout { .. }), "{err}");
        manager.shutdown_all().await;

        let dir = write_plugin("crash", &["workspace.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        let err = manager
            .call_tool(
                "test-plugin",
                "echo",
                json!({}),
                &perms(&["workspace.read"]),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                PluginError::Rpc { .. } | PluginError::NotRunning { .. }
            ),
            "{err}"
        );
        // Restart respawns (it will crash again on call, but initialize works).
        let info = manager.restart("test-plugin").await.unwrap();
        assert_eq!(info.status, PluginStatus::Running);
        assert_eq!(info.restart_count, 1);
        manager.shutdown_all().await;
    }

    /// A plugin that never answers `initialize` settles as
    /// the typed `Timeout` on a fresh start and again on the
    /// respawn a later call triggers — the two paths the CLI
    /// (local) and daemon (routed) map to `timeout`/124. The
    /// default-deadline arithmetic behind the routed CLI
    /// deadline is pinned alongside.
    #[tokio::test]
    async fn never_answering_initialize_times_out_fresh_and_on_respawn() {
        assert_eq!(
            PLUGIN_RESPAWN_REQUEST_WORST_CASE,
            (PLUGIN_INITIALIZE_TIMEOUT + PLUGIN_WRITE_TIMEOUT * 2)
                + (PLUGIN_REQUEST_TIMEOUT + PLUGIN_WRITE_TIMEOUT * 2),
        );
        assert!(PLUGIN_USAGE_LIST_TIMEOUT < PLUGIN_RESPAWN_REQUEST_WORST_CASE);
        let manager = PluginManager::new(None, None);
        assert_eq!(manager.initialize_timeout, PLUGIN_INITIALIZE_TIMEOUT);
        assert_eq!(manager.request_timeout, PLUGIN_REQUEST_TIMEOUT);
        assert_eq!(manager.write_timeout, PLUGIN_WRITE_TIMEOUT);
        assert_eq!(manager.usage_list_timeout, PLUGIN_USAGE_LIST_TIMEOUT);

        // Fresh start: initialize is never answered.
        let dir = write_plugin("never-init", &["workspace.read"]);
        let mut manager = PluginManager::new(None, None);
        manager.initialize_timeout = Duration::from_millis(200);
        let err = manager.start_plugin(dir.path(), None).await.unwrap_err();
        assert!(
            matches!(err, PluginError::Timeout { millis: 200, .. }),
            "{err}"
        );
        manager.shutdown_all().await;

        // Respawn: first generation initializes, crashes on
        // the tool call, and the respawned generation never
        // answers initialize. The setup generation gets a
        // generous initialize deadline (process spawn + IPC
        // handshake under parallel build load routinely
        // exceeds 200ms); the 200ms deadline under test is
        // installed only for the respawn.
        let dir = write_plugin("crash-then-never-init", &["workspace.read"]);
        let mut manager = PluginManager::new(None, None);
        manager.initialize_timeout = Duration::from_secs(30);
        manager.start_plugin(dir.path(), None).await.unwrap();
        let err = manager
            .call_tool(
                "test-plugin",
                "echo",
                json!({}),
                &perms(&["workspace.read"]),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                PluginError::Rpc { .. } | PluginError::NotRunning { .. }
            ),
            "{err}"
        );
        manager.initialize_timeout = Duration::from_millis(200);
        let err = manager
            .call_tool(
                "test-plugin",
                "echo",
                json!({}),
                &perms(&["workspace.read"]),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, PluginError::Timeout { millis: 200, .. }),
            "{err}"
        );
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn write_to_deaf_plugin_times_out() {
        let dir = write_plugin("deaf", &["workspace.read"]);
        let mut manager = PluginManager::new(None, None);
        manager.write_timeout = Duration::from_millis(300);
        manager.start_plugin(dir.path(), None).await.unwrap();
        // Far larger than the pipe buffer (within the tool
        // arguments cap): the plugin never reads, so the
        // write itself must hit the deadline instead of
        // wedging behind the stdin lock.
        let big = "x".repeat(200 * 1024);
        let started = std::time::Instant::now();
        let err = tokio::time::timeout(
            Duration::from_secs(10),
            manager.call_tool(
                "test-plugin",
                "echo",
                json!({ "big": big }),
                &perms(&["workspace.read"]),
            ),
        )
        .await
        .expect("write wedged")
        .unwrap_err();
        assert!(matches!(err, PluginError::Timeout { .. }), "{err}");
        assert!(started.elapsed() < Duration::from_secs(5));
        // The timed-out write may have left a partial frame:
        // the plugin is killed rather than reused with a corrupt
        // stream, so it leaves Running (crash path) instead of
        // accepting the next frame appended to the partial one.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            let status = manager.list().await[0].status;
            if status != PluginStatus::Running {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "deaf plugin still Running after write timeout"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        manager.shutdown_all().await;

        // Wedged writer + respawn: the leader exits while a
        // detached grandchild holds its stdio open, so the big
        // write stays wedged on the stdin lock past the
        // leader's death. The next call respawns a successor
        // generation while that writer is still wedged; when
        // the writer finally times out it must kill only its
        // own generation's group, never the successor's, and
        // the successor must answer tool calls.
        let dir = write_plugin("deaf-crash-once", &["workspace.read"]);
        let mut manager = PluginManager::new(None, None);
        manager.write_timeout = Duration::from_secs(5);
        let manager = Arc::new(manager);
        manager.start_plugin(dir.path(), None).await.unwrap();
        let wedged_manager = manager.clone();
        let wedged = tokio::spawn(async move {
            wedged_manager
                .call_tool(
                    "test-plugin",
                    "echo",
                    json!({ "big": "x".repeat(200 * 1024) }),
                    &perms(&["workspace.read"]),
                )
                .await
        });
        // Let the write wedge and the leader exit (1s) while
        // the grandchild keeps the pipe reader alive.
        tokio::time::sleep(Duration::from_secs(2)).await;
        let result = tokio::time::timeout(
            Duration::from_secs(15),
            manager.call_tool(
                "test-plugin",
                "echo",
                json!({ "hello": "successor" }),
                &perms(&["workspace.read"]),
            ),
        )
        .await
        .expect("respawn wedged behind stale writer")
        .expect("successor generation did not survive stale writer timeout");
        assert_eq!(result["echo"]["hello"], "successor");
        assert!(wedged.await.unwrap().is_err());
        assert_eq!(manager.list().await[0].status, PluginStatus::Running);
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn stale_host_callback_after_restart_does_not_dispatch_or_write_settings() {
        // A host callback blocked acquiring `inner` while its
        // generation stops and a successor reaches Running
        // must not dispatch to the host or land a settings
        // write: the successor's Running status must never
        // admit a stale generation's callback. Holding `inner`
        // here blocks the callback task at its gate; bumping
        // the generation while status stays Running is exactly
        // the state a completed stop/restart leaves behind.
        let host = Arc::new(CountingHost(std::sync::atomic::AtomicUsize::new(0)));
        let dir = write_plugin("hostcall-delayed", &["workspace.read"]);
        let manager = Arc::new(PluginManager::new(Some(host.clone()), None));
        manager.start_plugin(dir.path(), None).await.unwrap();
        let process = manager.get("test-plugin").await.unwrap();
        let caller = manager.clone();
        let call = tokio::spawn(async move {
            caller
                .call_tool("test-plugin", "hostcall", json!({}), &perms(&[]))
                .await
        });
        // Request registered (the plugin sleeps 0.8s before
        // calling back); hold `inner` so the callback task
        // blocks at its gate, and wait until it is provably
        // queued there before bumping the generation.
        wait_until("tool call pending", || process.lock_pending().len() == 1).await;
        let inner = process.inner.lock().await;
        assert_eq!(inner.status, PluginStatus::Running);
        wait_inner_waiters(&process, 1).await;
        process.generation.fetch_add(2, Ordering::SeqCst);
        drop(inner);
        // The callback task settles (its slot permit
        // returns) without dispatching.
        wait_until("host callback task settling", || {
            process.host_callback_slots.available_permits() == MAX_HOST_CALLBACK_TASKS
        })
        .await;
        assert_eq!(
            host.0.load(Ordering::SeqCst),
            0,
            "stale host callback dispatched to the host"
        );
        manager.shutdown_all().await;
        assert!(call.await.unwrap().is_err());

        // Same shape for host.settings.set: the stale write
        // must not land.
        let home = tempfile::tempdir().unwrap();
        let dir = write_plugin("settings-set-delayed", &["daemon.manage"]);
        let manager = Arc::new(PluginManager::new(None, Some(home.path().to_path_buf())));
        manager.start_plugin(dir.path(), None).await.unwrap();
        let process = manager.get("test-plugin").await.unwrap();
        let caller = manager.clone();
        let call = tokio::spawn(async move {
            caller
                .call_tool("test-plugin", "hostcall", json!({}), &perms(&[]))
                .await
        });
        wait_until("tool call pending", || process.lock_pending().len() == 1).await;
        let inner = process.inner.lock().await;
        assert_eq!(inner.status, PluginStatus::Running);
        wait_inner_waiters(&process, 1).await;
        process.generation.fetch_add(2, Ordering::SeqCst);
        drop(inner);
        wait_until("host callback task settling", || {
            process.host_callback_slots.available_permits() == MAX_HOST_CALLBACK_TASKS
        })
        .await;
        assert_eq!(
            manager.settings("test-plugin").await.unwrap(),
            json!({}),
            "stale settings.set landed after restart"
        );
        manager.shutdown_all().await;
        assert!(call.await.unwrap().is_err());

        // The blocking-closure recheck itself: a predicate
        // that is false by the time the queued write runs
        // refuses it and leaves the file untouched.
        let store = PluginSettingsStore::new(home.path());
        assert!(store
            .set_async_if("test-plugin", json!({ "bumped": true }), || false)
            .await
            .is_err());
        assert_eq!(store.get("test-plugin").unwrap(), json!({}));
        store
            .set_async_if("test-plugin", json!({ "bumped": true }), || true)
            .await
            .unwrap();
        assert_eq!(store.get("test-plugin").unwrap()["bumped"], true);
    }

    #[test]
    fn git_source_installs_updates_and_validates() {
        fn git(dir: &Path, args: &[&str]) {
            let status = std::process::Command::new("git")
                .arg("-C")
                .arg(dir)
                .args(args)
                .env("GIT_AUTHOR_NAME", "Test")
                .env("GIT_AUTHOR_EMAIL", "test@example.invalid")
                .env("GIT_COMMITTER_NAME", "Test")
                .env("GIT_COMMITTER_EMAIL", "test@example.invalid")
                .status()
                .unwrap();
            assert!(status.success(), "git {args:?}");
        }
        // A local repository holding the plugin in a subdir.
        let repo = tempfile::tempdir().unwrap();
        let plugin_dir = repo.path().join("plugins/test-plugin");
        std::fs::create_dir_all(&plugin_dir).unwrap();
        std::fs::write(plugin_dir.join("plugin.py"), PLUGIN_PY).unwrap();
        std::fs::write(
            plugin_dir.join(MANIFEST_FILENAME),
            json!({
                "id": "test-plugin",
                "command": ["python3", "plugin.py"],
                "permissions": ["workspace.read"]
            })
            .to_string(),
        )
        .unwrap();
        git(repo.path(), &["init", "--quiet", "-b", "main"]);
        git(repo.path(), &["add", "."]);
        git(repo.path(), &["commit", "--quiet", "-m", "v1"]);
        git(repo.path(), &["tag", "v1"]);

        let home = tempfile::tempdir().unwrap();
        let entry: agents_core::PluginSourceConfig = serde_json::from_value(json!({
            "source": "git",
            "url": repo.path().display().to_string(),
            "ref": "v1",
            "subdir": "plugins/test-plugin",
            "enabled": true
        }))
        .unwrap();
        let directory = resolve_plugin_source(home.path(), "test-plugin", &entry).unwrap();
        assert!(directory.join(MANIFEST_FILENAME).is_file());
        assert!(directory.starts_with(home.path().join("plugin-installs/test-plugin")));

        // A new commit on main does not move a v1-pinned install,
        // but an unpinned entry updates to it on the next resolve.
        std::fs::write(plugin_dir.join("marker.txt"), "v2").unwrap();
        git(repo.path(), &["add", "."]);
        git(repo.path(), &["commit", "--quiet", "-m", "v2"]);
        let pinned = resolve_plugin_source(home.path(), "test-plugin", &entry).unwrap();
        assert!(!pinned.join("marker.txt").exists());
        let mut unpinned = entry.clone();
        unpinned.git_ref = None;
        let updated = resolve_plugin_source(home.path(), "test-plugin", &unpinned).unwrap();
        assert!(updated.join("marker.txt").exists());

        // The canonical clone refspec above is kept, but a
        // tampered `remote.origin.fetch` in the installed
        // checkout refuses the next update before any fetch;
        // restoring the canonical value resolves again.
        let checkout = home.path().join("plugin-installs/test-plugin");
        git(
            &checkout,
            &[
                "config",
                "remote.origin.fetch",
                "+refs/heads/*:refs/remotes/origin/HEAD",
            ],
        );
        let err = resolve_plugin_source(home.path(), "test-plugin", &unpinned).unwrap_err();
        assert!(err.to_string().contains("remote.origin.fetch"), "{err}");
        git(
            &checkout,
            &[
                "config",
                "remote.origin.fetch",
                "+refs/heads/*:refs/remotes/origin/*",
            ],
        );
        resolve_plugin_source(home.path(), "test-plugin", &unpinned).unwrap();

        // Validation: option-injection url, escaping subdir, and a
        // changed origin are explicit errors, never a silent reset.
        let mut bad = entry.clone();
        bad.url = Some("--upload-pack=touch".to_string());
        assert!(resolve_plugin_source(home.path(), "test-plugin", &bad).is_err());
        let mut bad = entry.clone();
        bad.subdir = Some("../escape".to_string());
        assert!(resolve_plugin_source(home.path(), "test-plugin", &bad).is_err());
        let mut bad = entry.clone();
        bad.url = Some("https://example.invalid/other.git".to_string());
        assert!(resolve_plugin_source(home.path(), "test-plugin", &bad).is_err());
        let mut bad = entry.clone();
        bad.source = "registry".to_string();
        assert!(resolve_plugin_source(home.path(), "test-plugin", &bad).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn plugin_install_echoes_are_sanitized() {
        // Hostile source/ref/id values echoed into install
        // errors (and the eprintln paths built on the same
        // helper) must not carry raw ESC/CR/newline or an
        // unbounded echo.
        let hostile = format!("evil\u{1b}]8;;x\u{7}\r\n{}", "x".repeat(100_000));
        let field = log_field(&hostile).to_string();
        assert!(!field.contains('\u{1b}') && !field.contains('\r') && !field.contains('\n'));
        assert!(field.contains("\\x1b"), "{field}");
        assert!(field.len() < 700, "echo unbounded: {}", field.len());

        let dir = tempfile::tempdir().unwrap();
        let entry: agents_core::PluginSourceConfig =
            serde_json::from_value(json!({ "source": hostile })).unwrap();
        let err = resolve_plugin_source(dir.path(), "echo", &entry).unwrap_err();
        let message = err.to_string();
        assert!(
            !message.contains('\u{1b}') && !message.contains('\r'),
            "{message}"
        );
        assert!(message.len() < 900, "error unbounded: {}", message.len());

        let err = validate_git_ref("echo", &hostile).unwrap_err();
        let message = err.to_string();
        assert!(
            !message.contains('\u{1b}') && !message.contains('\r'),
            "{message}"
        );
        assert!(message.len() < 900, "error unbounded: {}", message.len());
    }

    #[test]
    fn git_install_sweeps_orphan_staging_and_recovers_stale_index_lock() {
        fn git(dir: &Path, args: &[&str]) {
            let status = std::process::Command::new("git")
                .arg("-C")
                .arg(dir)
                .args(args)
                .env("GIT_AUTHOR_NAME", "Test")
                .env("GIT_AUTHOR_EMAIL", "test@example.invalid")
                .env("GIT_COMMITTER_NAME", "Test")
                .env("GIT_COMMITTER_EMAIL", "test@example.invalid")
                .status()
                .unwrap();
            assert!(status.success(), "git {args:?}");
        }
        let repo = tempfile::tempdir().unwrap();
        std::fs::write(repo.path().join("plugin.py"), PLUGIN_PY).unwrap();
        std::fs::write(
            repo.path().join(MANIFEST_FILENAME),
            json!({
                "id": "test-plugin",
                "command": ["python3", "plugin.py"],
                "permissions": ["workspace.read"]
            })
            .to_string(),
        )
        .unwrap();
        git(repo.path(), &["init", "--quiet", "-b", "main"]);
        git(repo.path(), &["add", "."]);
        git(repo.path(), &["commit", "--quiet", "-m", "v1"]);

        let home = tempfile::tempdir().unwrap();
        let installs = home.path().join("plugin-installs");
        // Orphan staging from a dead pid, live staging (our pid,
        // another plugin), and an unrelated dir.
        let orphan = installs.join(".test-plugin.clone-2147483646");
        std::fs::create_dir_all(&orphan).unwrap();
        std::fs::write(orphan.join("partial"), "x").unwrap();
        let live = installs.join(format!(".other.clone-{}", std::process::id()));
        std::fs::create_dir_all(&live).unwrap();
        let unrelated = installs.join("keep-me");
        std::fs::create_dir_all(&unrelated).unwrap();

        let entry: agents_core::PluginSourceConfig = serde_json::from_value(json!({
            "source": "git",
            "url": repo.path().display().to_string(),
            "enabled": true
        }))
        .unwrap();
        resolve_plugin_source(home.path(), "test-plugin", &entry).unwrap();
        assert!(!orphan.exists(), "dead-pid staging swept");
        assert!(live.exists(), "live-pid staging kept");
        assert!(unrelated.exists(), "unrelated dir kept");

        // Fresh index.lock: clear refusal, lock preserved.
        let checkout = installs.join("test-plugin");
        let lock = checkout.join(".git/index.lock");
        std::fs::write(&lock, "").unwrap();
        let err = resolve_plugin_source(home.path(), "test-plugin", &entry).unwrap_err();
        assert!(err.to_string().contains("index.lock"), "{err}");
        assert!(lock.exists(), "fresh lock never removed");

        // Stale index.lock (backdated past the threshold):
        // recovered and the update proceeds.
        let old = std::time::SystemTime::now() - Duration::from_secs(3600);
        let times = [
            libc::timespec {
                tv_sec: old.duration_since(std::time::UNIX_EPOCH).unwrap().as_secs()
                    as libc::time_t,
                tv_nsec: 0,
            },
            libc::timespec {
                tv_sec: old.duration_since(std::time::UNIX_EPOCH).unwrap().as_secs()
                    as libc::time_t,
                tv_nsec: 0,
            },
        ];
        let c_path = std::ffi::CString::new(lock.to_string_lossy().into_owned()).unwrap();
        assert_eq!(
            unsafe { libc::utimensat(libc::AT_FDCWD, c_path.as_ptr(), times.as_ptr(), 0) },
            0
        );
        resolve_plugin_source(home.path(), "test-plugin", &entry).unwrap();
        assert!(!lock.exists(), "stale lock removed");
    }

    #[tokio::test]
    async fn provider_contribution_status_and_catalog() {
        let dir = write_plugin("provider", &["daemon.read"]);
        let manager = PluginManager::new(None, None);
        let info = manager.start_plugin(dir.path(), None).await.unwrap();
        assert_eq!(info.providers.len(), 2);
        assert_eq!(info.providers[0].id, "acme");
        let status = manager
            .provider_status("test-plugin", "acme", &perms(&["daemon.read"]))
            .await
            .unwrap();
        assert_eq!(status["status"], "ready");
        assert_eq!(status["pluginId"], "test-plugin");
        assert_eq!(status["providerId"], "acme");
        let catalog = manager
            .provider_catalog("test-plugin", "acme", &perms(&["daemon.read"]))
            .await
            .unwrap();
        assert_eq!(catalog["models"][0]["id"], "acme-1");
        assert_eq!(catalog["modes"][0]["id"], "default");
        let run = manager
            .provider_session_run(
                "test-plugin",
                "acme",
                json!({"prompt": "fix it", "cwd": "/tmp", "model": "acme-1"}),
                &perms(&["daemon.read"]),
            )
            .await
            .unwrap();
        assert_eq!(run["status"], "completed");
        assert_eq!(run["text"], "ran: fix it");
        assert_eq!(run["pluginId"], "test-plugin");
        assert_eq!(run["providerId"], "acme");
        assert!(run["sessionId"]
            .as_str()
            .unwrap()
            .starts_with("plugin-session-"));
        assert_eq!(run["session"], run["sessionId"]);
        // Empty prompt and unadvertised session capability fail
        // explicitly instead of fabricating a run.
        assert!(manager
            .provider_session_run(
                "test-plugin",
                "acme",
                json!({"prompt": "  "}),
                &perms(&["daemon.read"]),
            )
            .await
            .is_err());
        assert!(manager
            .provider_session_run(
                "test-plugin",
                "bare",
                json!({"prompt": "hi"}),
                &perms(&["daemon.read"]),
            )
            .await
            .is_err());
        // Unadvertised capability is an explicit error, not a
        // fabricated status.
        assert!(manager
            .provider_status("test-plugin", "bare", &perms(&["daemon.read"]))
            .await
            .is_err());
        // Caller without the required permission is denied, and an
        // unknown provider is an explicit error.
        let err = manager
            .provider_status("test-plugin", "acme", &perms(&[]))
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::PermissionDenied { .. }), "{err}");
        assert!(manager
            .provider_catalog("test-plugin", "nope", &perms(&["daemon.read"]))
            .await
            .is_err());
        manager.shutdown_all().await;

        // Operator grants nothing: provider declared, status denied
        // because the plugin itself was not granted daemon.read.
        let dir = write_plugin("provider", &["daemon.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), Some(&[])).await.unwrap();
        let err = manager
            .provider_status("test-plugin", "acme", &perms(&["daemon.read"]))
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::PermissionDenied { .. }), "{err}");
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn provider_session_and_worktree_use_long_request_timeout() {
        // Session runs and worktree operations answer after
        // 600ms: past the injected 100ms prompt deadline, well
        // inside the long one. Provider status is a prompt
        // read and still times out at 100ms, so the long
        // deadline is scoped to the settle-answered calls.
        assert_eq!(
            PLUGIN_RESPAWN_LONG_REQUEST_WORST_CASE,
            (PLUGIN_INITIALIZE_TIMEOUT + PLUGIN_WRITE_TIMEOUT * 2)
                + (PLUGIN_LONG_REQUEST_TIMEOUT + PLUGIN_WRITE_TIMEOUT * 2),
        );
        assert!(PLUGIN_RESPAWN_LONG_REQUEST_WORST_CASE < Duration::from_secs(600));

        let dir = write_plugin("provider-slow-session", &["daemon.read"]);
        let mut manager = PluginManager::new(None, None);
        manager.request_timeout = Duration::from_millis(100);
        manager.long_request_timeout = Duration::from_secs(5);
        manager.start_plugin(dir.path(), None).await.unwrap();
        let run = manager
            .provider_session_run(
                "test-plugin",
                "acme",
                json!({"prompt": "fix it"}),
                &perms(&["daemon.read"]),
            )
            .await
            .unwrap();
        assert_eq!(run["status"], "completed");
        let err = manager
            .provider_status("test-plugin", "acme", &perms(&["daemon.read"]))
            .await
            .unwrap_err();
        assert!(
            matches!(err, PluginError::Timeout { millis: 100, .. }),
            "{err}"
        );
        manager.shutdown_all().await;

        let dir = write_plugin("worktree-slow", &["workspace.write"]);
        let mut manager = PluginManager::new(None, None);
        manager.request_timeout = Duration::from_millis(100);
        manager.long_request_timeout = Duration::from_secs(5);
        manager.start_plugin(dir.path(), None).await.unwrap();
        let created = manager
            .worktree_create(
                "test-plugin",
                json!({"cwd": "/repo", "action": "branch-off", "worktreeSlug": "feat-x"}),
                &perms(&["workspace.write"]),
            )
            .await
            .unwrap();
        assert_eq!(created["op"], "plugin.worktree.create");
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn dispatch_hook_does_not_await_slow_plugin() {
        let dir = write_plugin("slow-hook", &["workspace.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        let started = std::time::Instant::now();
        assert!(manager.dispatch_hook("agent.state", json!({"agentId": "a1"})));
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "dispatch awaited the slow hook: {:?}",
            started.elapsed()
        );
        // The queued hook still runs to completion on the worker.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !dir.path().join("hook-done").exists() {
            assert!(std::time::Instant::now() < deadline, "hook never ran");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn dispatch_hook_queue_is_bounded_and_drops() {
        let dir = write_plugin("slow-hook", &["workspace.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        let started = std::time::Instant::now();
        let mut queued = 0;
        let mut dropped = 0;
        for _ in 0..(HOOK_QUEUE_CAPACITY + 36) {
            if manager.dispatch_hook("agent.state", json!({"agentId": "a1"})) {
                queued += 1;
            } else {
                dropped += 1;
            }
        }
        assert!(started.elapsed() < Duration::from_millis(500));
        // One running on the worker + a full queue at most; the
        // rest drop instead of blocking or growing unboundedly.
        assert!(queued <= HOOK_QUEUE_CAPACITY + 1, "queued {queued}");
        assert!(dropped > 0, "nothing dropped: queued {queued}");
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn dispatch_hook_queue_retained_byte_budget_drops() {
        let dir = write_plugin("slow-hook", &["workspace.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        // A single payload over the whole retained-byte
        // budget drops even into an empty queue, and
        // reserves nothing.
        assert!(!manager.dispatch_hook(
            "agent.state",
            json!({"blob": "x".repeat(MAX_HOOK_QUEUE_RETAINED_BYTES)})
        ));
        assert_eq!(manager.hook_queue_bytes.load(Ordering::SeqCst), 0);
        // Occupy the worker, then fill the queue with
        // 768 KiB payloads: the byte budget must bind
        // after a handful of jobs, far below the 64-job
        // count cap that used to be the only bound.
        assert!(manager.dispatch_hook("agent.state", json!({"agentId": "first", "sleep": 3})));
        let deadline = Instant::now() + Duration::from_secs(5);
        while !dir.path().join("hook-started").exists() {
            assert!(Instant::now() < deadline, "first hook never started");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let mut queued = 0;
        let mut dropped = 0;
        for _ in 0..HOOK_QUEUE_CAPACITY {
            if manager.dispatch_hook(
                "agent.state",
                json!({"blob": "x".repeat(768 * 1024), "sleep": 0}),
            ) {
                queued += 1;
            } else {
                dropped += 1;
            }
        }
        assert!(queued > 0, "no payload queued");
        assert!(
            queued < HOOK_QUEUE_CAPACITY / 2,
            "byte budget never bound: queued {queued} of {HOOK_QUEUE_CAPACITY}"
        );
        assert!(dropped > 0, "nothing dropped: queued {queued}");
        let charged = manager.hook_queue_bytes.load(Ordering::SeqCst);
        assert!(
            charged <= MAX_HOOK_QUEUE_RETAINED_BYTES,
            "charged {charged} over budget {MAX_HOOK_QUEUE_RETAINED_BYTES}"
        );
        assert!(
            charged > MAX_HOOK_QUEUE_RETAINED_BYTES - 1024 * 1024,
            "queue not actually filled: charged {charged}"
        );
        // Every refusal went through the coalesced drop
        // count (the oversize single payload included).
        assert!(manager.hook_dropped.load(Ordering::SeqCst) > dropped);
        manager.shutdown_all().await;
        // Aborting the worker drops the queued and
        // in-flight jobs, releasing every charge.
        let deadline = Instant::now() + Duration::from_secs(5);
        while manager.hook_queue_bytes.load(Ordering::SeqCst) != 0 {
            assert!(Instant::now() < deadline, "hook queue charges leaked");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    #[tokio::test]
    async fn queued_hook_not_delivered_to_restarted_generation() {
        // A slow plugin occupies the worker while a second
        // plugin restarts: the event queued before the
        // restart must not be delivered to the restarted
        // plugin's new generation once the worker frees.
        let slow_dir = write_plugin_with_id("slow-hook", &["workspace.read"], "slow-plugin");
        let target_dir = write_plugin_with_id("hook-record", &["workspace.read"], "test-plugin");
        let manager = PluginManager::new(None, None);
        manager.start_plugin(slow_dir.path(), None).await.unwrap();
        manager.start_plugin(target_dir.path(), None).await.unwrap();
        let target_events = |dir: &tempfile::TempDir| -> Vec<String> {
            std::fs::read_to_string(dir.path().join("hook-events"))
                .map(|text| text.lines().map(str::to_string).collect())
                .unwrap_or_default()
        };
        assert!(manager.dispatch_hook("agent.state", json!({"agentId": "first", "sleep": 3})));
        let deadline = Instant::now() + Duration::from_secs(5);
        while target_events(&target_dir) != ["first"] {
            assert!(Instant::now() < deadline, "first hook never reached target");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        // Queued behind the slow first job, then the target
        // restarts (new generation) before the worker can
        // dequeue it.
        assert!(manager.dispatch_hook("agent.state", json!({"agentId": "stale", "sleep": 0})));
        manager.restart("test-plugin").await.unwrap();
        // A fresh dispatch after the restart is stamped
        // with the new epoch and still delivers.
        assert!(manager.dispatch_hook("agent.state", json!({"agentId": "fresh", "sleep": 0})));
        let deadline = Instant::now() + Duration::from_secs(10);
        while !target_events(&target_dir).contains(&"fresh".to_string()) {
            assert!(Instant::now() < deadline, "fresh hook never delivered");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(
            target_events(&target_dir),
            vec!["first".to_string(), "fresh".to_string()],
            "pre-restart queued hook reached the new generation"
        );
        assert!(manager.hook_dropped.load(Ordering::SeqCst) >= 1);
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn stderr_and_blank_stdout_flood_bucketed_and_counted() {
        let dir = write_plugin("stderr-blank-flood", &["workspace.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        // Blank stdout lines are counted malformed (the
        // reader processed all 200 before the initialize
        // result queued behind them).
        assert_eq!(manager.list().await[0].malformed_lines, 200);
        // 200 stderr + 200 blank lines share the bucket:
        // retained log lines stay near the burst, not 400.
        // Wait until all 400 are accounted: retained, still
        // suppressed, or coalesced into an admitted line's
        // `[+N ... suppressed]` annotation. The suppressed
        // counter swaps back to zero when such a line lands,
        // so suppressed + retained alone can drop back under
        // 400 mid-drain; counting the annotation cannot.
        // Retained is read before the counter so a swap+push
        // racing the snapshot undercounts for one poll
        // instead of double-counting the coalesced lines.
        let process = manager.get("test-plugin").await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let retained: u64 = process
                .logs
                .lock()
                .unwrap()
                .lines
                .iter()
                .map(|line| {
                    1 + line
                        .split("[+")
                        .nth(1)
                        .and_then(|rest| rest.split_whitespace().next())
                        .and_then(|n| n.parse::<u64>().ok())
                        .unwrap_or(0)
                })
                .sum();
            let accounted = retained + process.suppressed_log_lines.load(Ordering::SeqCst);
            if accounted >= 400 {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "flood never fully accounted ({accounted}/400)"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let logs = manager.logs("test-plugin").await.unwrap();
        assert!(logs.len() < 100, "flood retained {} log lines", logs.len());
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn tool_and_provider_session_payload_caps() {
        // Inbound caps refuse before lookup/respawn: an
        // empty manager answers the cap, not not-found.
        let manager = PluginManager::new(None, None);
        let err = manager
            .call_tool(
                "test-plugin",
                "echo",
                json!({"blob": "x".repeat(MAX_PLUGIN_TOOL_ARGUMENTS_BYTES)}),
                &perms(&["workspace.read"]),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, PluginError::Rpc { code: -32602, .. }),
            "{err}"
        );
        assert!(err.to_string().contains("256 KiB"), "{err}");
        let err = manager
            .provider_session_run(
                "test-plugin",
                "acme",
                json!({"prompt": "x".repeat(MAX_PLUGIN_PROVIDER_SESSION_REQUEST_BYTES)}),
                &perms(&["daemon.read"]),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, PluginError::Rpc { code: -32602, .. }),
            "{err}"
        );
        assert!(err.to_string().contains("256 KiB"), "{err}");

        // Oversize tool result: typed refusal, never returned.
        let dir = write_plugin("big-tool-result", &["workspace.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        let err = manager
            .call_tool(
                "test-plugin",
                "echo",
                json!({}),
                &perms(&["workspace.read"]),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, PluginError::Rpc { code: -32000, .. }),
            "{err}"
        );
        assert!(err.to_string().contains("tool result"), "{err}");
        manager.shutdown_all().await;

        // Oversize provider-session result: same.
        let dir = write_plugin("provider-big-session-result", &["daemon.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        let err = manager
            .provider_session_run(
                "test-plugin",
                "acme",
                json!({"prompt": "hi"}),
                &perms(&["daemon.read"]),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, PluginError::Rpc { code: -32000, .. }),
            "{err}"
        );
        assert!(err.to_string().contains("provider session result"), "{err}");
        manager.shutdown_all().await;
    }

    fn assert_result_cap_error(err: &PluginError, surface: &str) {
        assert!(
            matches!(err, PluginError::Rpc { code: -32000, .. }),
            "{surface}: {err}"
        );
        assert!(
            err.to_string().contains(surface) && err.to_string().contains("1 MiB serialized cap"),
            "{surface}: {err}"
        );
    }

    #[tokio::test]
    async fn contribution_result_caps_per_surface() {
        // Every contribution surface refuses a >1 MiB settled
        // result with the same -32000 shape as tool/session
        // results; the oversize value never reaches the caller.
        let dir = write_plugin("usage-big", &["daemon.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        let err = manager
            .check_usage("test-plugin", "quota", &perms(&["daemon.read"]))
            .await
            .unwrap_err();
        assert_result_cap_error(&err, "usage report");
        manager.shutdown_all().await;

        let dir = write_plugin("tunnel-big", &["daemon.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        let err = manager
            .tunnel_status("test-plugin", "edge", &perms(&["daemon.read"]))
            .await
            .unwrap_err();
        assert_result_cap_error(&err, "tunnel result");
        // Oversize open: refused, and the reservation guard's
        // detached close tears down the exposure the plugin
        // opened instead of handing it out or leaking it.
        let err = manager
            .tunnel_open(
                "test-plugin",
                "edge",
                tunnel_target(),
                &perms(&["daemon.read"]),
            )
            .await
            .unwrap_err();
        assert_result_cap_error(&err, "tunnel result");
        assert!(manager.lock_exposures().is_empty());
        let opened = std::fs::read_to_string(dir.path().join("tunnel-opened")).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let closed =
                std::fs::read_to_string(dir.path().join("tunnel-closed")).unwrap_or_default();
            if closed == opened {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "oversize open never sent the detached close: opened={opened:?} closed={closed:?}"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        // Oversize close: refused, but the plugin did close
        // it, so the exposure settles removed, not live.
        manager.lock_exposures().insert(
            "exp-big-close".to_string(),
            TunnelExposure {
                plugin_id: "test-plugin".to_string(),
                provider_id: "edge".to_string(),
                live: true,
                closing: None,
            },
        );
        let err = manager
            .tunnel_close(
                "test-plugin",
                "edge",
                "exp-big-close",
                &perms(&["daemon.read"]),
            )
            .await
            .unwrap_err();
        assert_result_cap_error(&err, "tunnel result");
        assert!(manager.lock_exposures().is_empty());
        manager.shutdown_all().await;

        let dir = write_plugin("provider-big", &["daemon.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        let err = manager
            .provider_status("test-plugin", "acme", &perms(&["daemon.read"]))
            .await
            .unwrap_err();
        assert_result_cap_error(&err, "provider status result");
        let err = manager
            .provider_catalog("test-plugin", "acme", &perms(&["daemon.read"]))
            .await
            .unwrap_err();
        assert_result_cap_error(&err, "provider catalog result");
        manager.shutdown_all().await;

        let dir = write_plugin("worktree-big", &["workspace.write"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        let err = manager
            .worktree_create(
                "test-plugin",
                json!({"cwd": "/repo", "action": "branch-off", "worktreeSlug": "feat-x"}),
                &perms(&["workspace.write"]),
            )
            .await
            .unwrap_err();
        assert_result_cap_error(&err, "worktree result");
        let err = manager
            .worktree_remove(
                "test-plugin",
                json!({"worktreeRoot": "/repo"}),
                &perms(&["workspace.write"]),
            )
            .await
            .unwrap_err();
        assert_result_cap_error(&err, "worktree result");
        manager.shutdown_all().await;

        let dir = write_plugin("big-hook-result", &["workspace.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        let results = manager.emit_hook("agent.state", json!({"id": "a1"})).await;
        assert_eq!(results.len(), 1);
        assert_result_cap_error(results[0].1.as_ref().unwrap_err(), "hook result");
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn usage_listing_oversize_source_is_error_entry_and_aggregate_is_bounded() {
        // One oversize source becomes its error entry; the
        // other sources still report, in slot order.
        let dir = write_plugin("usage-big-mixed", &["daemon.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        let reports = manager.list_usage_reports(&perms(&["daemon.read"])).await;
        assert_eq!(reports.len(), 3, "{reports:?}");
        let source_ids: Vec<&str> = reports
            .iter()
            .map(|r| r["sourceId"].as_str().unwrap())
            .collect();
        assert_eq!(source_ids, vec!["a-big", "b-ok", "c-ok"]);
        let error = reports[0]["error"].as_str().expect("oversize error entry");
        assert!(
            error.contains("usage report") && error.contains("1 MiB serialized cap"),
            "{error}"
        );
        assert!(reports[0].get("blob").is_none(), "{reports:?}");
        assert!(
            reports[1..]
                .iter()
                .all(|r| r["usedPercent"] == 42 && r.get("error").is_none()),
            "{reports:?}"
        );
        manager.shutdown_all().await;

        // Eight sources each under the per-report cap but
        // together over the aggregate retained budget: some
        // reports are retained, the rest become aggregate
        // error entries, every slot stays in order, and the
        // retained payload stays within the budget.
        let dir = write_plugin("usage-aggregate", &["daemon.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        let reports = manager.list_usage_reports(&perms(&["daemon.read"])).await;
        assert_eq!(reports.len(), 8);
        let source_ids: Vec<&str> = reports
            .iter()
            .map(|r| r["sourceId"].as_str().unwrap())
            .collect();
        assert_eq!(
            source_ids,
            vec!["s0", "s1", "s2", "s3", "s4", "s5", "s6", "s7"]
        );
        let retained: Vec<&Value> = reports.iter().filter(|r| r.get("blob").is_some()).collect();
        let dropped: Vec<&Value> = reports
            .iter()
            .filter(|r| {
                r["error"]
                    .as_str()
                    .is_some_and(|e| e.contains("aggregate retained cap"))
            })
            .collect();
        assert!(!retained.is_empty(), "no report retained");
        assert!(!dropped.is_empty(), "aggregate cap never bound");
        assert_eq!(retained.len() + dropped.len(), 8);
        let retained_serialized: usize = retained
            .iter()
            .map(|r| agents_core::serialized_len_capped(r, MAX_PLUGIN_CONTRIBUTION_RESULT_BYTES))
            .sum();
        assert!(
            retained_serialized <= MAX_PLUGIN_USAGE_LIST_RETAINED_BYTES,
            "retained {retained_serialized} over aggregate cap"
        );
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn dispatch_hook_refuses_during_and_after_shutdown_until_restart() {
        let dir = write_plugin("echo", &["workspace.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        assert!(manager.dispatch_hook("agent.state", json!({"agentId": "a1"})));
        // While a shutdown is draining: refuse, spawn nothing.
        manager.shutdown_active.fetch_add(1, Ordering::SeqCst);
        assert!(!manager.dispatch_hook("agent.state", json!({"agentId": "a1"})));
        manager.shutdown_active.fetch_sub(1, Ordering::SeqCst);
        manager.shutdown_all().await;
        // After shutdown: still refuse instead of respawning
        // the worker past it.
        assert!(!manager.dispatch_hook("agent.state", json!({"agentId": "a1"})));
        assert!(manager.hook_tx.lock().unwrap().is_none());
        assert!(manager.hook_worker.lock().unwrap().is_none());
        // Manager stays reusable: restart revives dispatch.
        manager.restart("test-plugin").await.unwrap();
        assert!(manager.dispatch_hook("agent.state", json!({"agentId": "a1"})));
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn has_hook_recipient_tracks_declaration_grant_and_shutdown() {
        // No plugins: no recipient for any hook.
        let manager = PluginManager::new(None, None);
        assert!(!manager.has_hook_recipient("agent.state").await);
        // The echo fixture declares `agent.state` only.
        let dir = write_plugin("echo", &["workspace.read"]);
        manager.start_plugin(dir.path(), None).await.unwrap();
        assert!(manager.has_hook_recipient("agent.state").await);
        assert!(!manager.has_hook_recipient("agent.attention").await);
        // Shutdown draining: dispatch would refuse, so no
        // recipient is reported (fan-out skips the snapshot).
        manager.shutdown_active.fetch_add(1, Ordering::SeqCst);
        assert!(!manager.has_hook_recipient("agent.state").await);
        manager.shutdown_active.fetch_sub(1, Ordering::SeqCst);
        manager.shutdown_all().await;
        assert!(!manager.has_hook_recipient("agent.state").await);
        // Declared but not granted `workspace.read`: skipped,
        // matching emit/dispatch delivery.
        let dir = write_plugin("echo", &["workspace.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), Some(&[])).await.unwrap();
        assert!(!manager.has_hook_recipient("agent.state").await);
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn emit_hook_runs_plugins_concurrently() {
        let dir_a = write_plugin_with_id("slow-hook", &["workspace.read"], "slow-a");
        let dir_b = write_plugin_with_id("slow-hook", &["workspace.read"], "slow-b");
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir_a.path(), None).await.unwrap();
        manager.start_plugin(dir_b.path(), None).await.unwrap();
        let started = std::time::Instant::now();
        let results = manager
            .emit_hook("agent.state", json!({"agentId": "a1"}))
            .await;
        assert_eq!(results.len(), 2);
        assert!(results.iter().all(|(_, r)| r.is_ok()), "{results:?}");
        // Each hook sleeps 1s; sequential fan-out would take 2s+.
        assert!(
            started.elapsed() < Duration::from_millis(1700),
            "hooks ran sequentially: {:?}",
            started.elapsed()
        );
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn emit_hook_bounds_concurrency_and_aggregate_retained_results() {
        // Twelve plugins each answer a node-dense result
        // (~40 KiB serialized — far under the per-result
        // 1 MiB cap — but ~1.25 MiB retained-charged):
        // spawning/retaining all at once would pin ~15 MiB
        // charged. At most 8 invocations overlap, retained
        // results stay within the aggregate budget, and the
        // excess become aggregate error entries in their
        // sorted slots.
        let shared = tempfile::tempdir().unwrap();
        let payload = json!({"sharedDir": shared.path().display().to_string()});
        let read_counter = |name: &str| -> usize {
            std::fs::read_to_string(shared.path().join(name))
                .ok()
                .and_then(|text| text.trim().parse().ok())
                .unwrap_or(0)
        };
        let dirs: Vec<_> = (0..12)
            .map(|i| {
                write_plugin_with_id(
                    "dense-hook-result",
                    &["workspace.read"],
                    &format!("dense-{i:02}"),
                )
            })
            .collect();
        let manager = PluginManager::new(None, None);
        for dir in &dirs {
            manager.start_plugin(dir.path(), None).await.unwrap();
        }
        let results = manager.emit_hook("agent.state", payload.clone()).await;
        assert_eq!(results.len(), 12);
        let ids: Vec<&str> = results.iter().map(|(id, _)| id.as_str()).collect();
        let expected: Vec<String> = (0..12).map(|i| format!("dense-{i:02}")).collect();
        assert_eq!(ids, expected.iter().map(String::as_str).collect::<Vec<_>>());
        assert_eq!(
            read_counter("peak"),
            MAX_CONCURRENT_HOOK_INVOCATIONS,
            "hook concurrency was not bounded at the cap"
        );
        assert_eq!(read_counter("current"), 0);
        let retained: Vec<&Value> = results
            .iter()
            .filter_map(|(_, result)| result.as_ref().ok())
            .collect();
        let dropped: Vec<&PluginError> = results
            .iter()
            .filter_map(|(_, result)| result.as_ref().err())
            .collect();
        // Each result charges ~1.25 MiB retained, so exactly
        // three fit the 4 MiB budget — serialized charging
        // (~40 KiB each) would have retained all twelve.
        assert_eq!(retained.len(), 3, "{results:?}");
        assert_eq!(dropped.len(), 9, "{results:?}");
        assert!(retained.iter().all(|value| {
            value.as_array().is_some_and(|items| items.len() == 20_000)
                && agents_core::serialized_len_capped(value, MAX_PLUGIN_CONTRIBUTION_RESULT_BYTES)
                    < 64 * 1024
        }));
        let retained_charged: usize = retained
            .iter()
            .map(|value| {
                agents_core::retained_len_capped(value, MAX_PLUGIN_HOOK_LIST_RETAINED_BYTES)
            })
            .sum();
        assert!(
            retained_charged <= MAX_PLUGIN_HOOK_LIST_RETAINED_BYTES,
            "retained {retained_charged} over aggregate cap"
        );
        assert!(dropped.iter().all(|err| {
            matches!(err, PluginError::Rpc { code: -32000, .. })
                && err.to_string().contains("aggregate retained cap")
        }));

        // The queued worker retains no results, so the same
        // dispatch delivers to every plugin instead of
        // erroring the excess — still at bounded
        // concurrency.
        for dir in &dirs {
            let _ = std::fs::remove_file(dir.path().join("hook-done"));
        }
        std::fs::write(shared.path().join("peak"), "0").unwrap();
        std::fs::write(shared.path().join("started"), "0").unwrap();
        assert!(manager.dispatch_hook("agent.state", payload));
        let deadline = Instant::now() + Duration::from_secs(10);
        while !dirs.iter().all(|dir| dir.path().join("hook-done").exists()) {
            assert!(
                Instant::now() < deadline,
                "queued hook dispatch never reached every plugin"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(
            read_counter("peak") <= MAX_CONCURRENT_HOOK_INVOCATIONS,
            "queued hook concurrency exceeded the cap: {}",
            read_counter("peak")
        );
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn ungranted_plugin_receives_no_hook() {
        // Declares agent.state and requests workspace.read, but
        // the operator grants nothing: hook delivery requires the
        // workspace.read grant, so it is never invoked.
        let dir = write_plugin("echo", &["workspace.read"]);
        let manager = PluginManager::new(None, None);
        let info = manager.start_plugin(dir.path(), Some(&[])).await.unwrap();
        assert_eq!(info.hooks, vec!["agent.state".to_string()]);
        assert!(info.granted_permissions.is_empty());
        let results = manager.emit_hook("agent.state", json!({"id": "a1"})).await;
        assert!(results.is_empty(), "{results:?}");
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn invalid_hook_declarations_fail_startup() {
        for mode in [
            "bad-hooks-dup",
            "bad-hooks-empty",
            "bad-hooks-nonstring",
            "bad-hooks-nonarray",
            "bad-hooks-unknown",
        ] {
            let dir = write_plugin(mode, &["workspace.read"]);
            let manager = PluginManager::new(None, None);
            let err = manager.start_plugin(dir.path(), None).await.unwrap_err();
            assert!(matches!(err, PluginError::Manifest(_)), "{mode}: {err}");
            let listed = manager.list().await;
            assert_eq!(listed.len(), 1, "{mode} failed entry must stay visible");
            assert_eq!(listed[0].status, PluginStatus::Failed, "{mode}");
            assert!(listed[0].last_error.is_some(), "{mode}");
            manager.shutdown_all().await;
        }
    }

    #[tokio::test]
    async fn invalid_initialize_declarations_fail_startup() {
        for mode in [
            "bad-capabilities",
            "bad-top-level-key",
            "bad-capability-unknown",
            "bad-capability-mismatch",
            "bad-tools-nonarray",
            "bad-tool-unknown-field",
            "bad-required-permission",
            "bad-usage-nonarray",
            "bad-provider-docs-url",
        ] {
            let dir = write_plugin(mode, &["workspace.read"]);
            let manager = PluginManager::new(None, None);
            let err = manager.start_plugin(dir.path(), None).await.unwrap_err();
            assert!(matches!(err, PluginError::Manifest(_)), "{mode}: {err}");
            let listed = manager.list().await;
            assert_eq!(listed.len(), 1, "{mode} failed entry must stay visible");
            assert_eq!(listed[0].status, PluginStatus::Failed, "{mode}");
            assert!(listed[0].last_error.is_some(), "{mode}");
            manager.shutdown_all().await;
        }
    }

    #[tokio::test]
    async fn bad_manifest_recorded_failed_entry_is_visible() {
        // Manifest error: start alone registers nothing (no id
        // is trusted yet); the caller that knows the config id
        // records the failure, and list/logs/restart answer
        // for the entry instead of NotFound.
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(MANIFEST_FILENAME), "{not json").unwrap();
        let manager = PluginManager::new(None, None);
        let err = manager
            .start_plugin_expected(dir.path(), Some("broken-plugin"), None, None)
            .await
            .unwrap_err();
        assert!(manager.list().await.is_empty());
        let info = manager
            .record_failed("broken-plugin", dir.path(), &err.to_string())
            .await;
        assert_eq!(info.status, PluginStatus::Failed);
        assert_eq!(info.directory, dir.path().display().to_string());
        assert!(info.last_error.as_deref().unwrap().contains("manifest"));
        let listed = manager.list().await;
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].status, PluginStatus::Failed);
        let logs = manager.logs("broken-plugin").await.unwrap();
        assert!(
            logs.iter().any(|line| line.contains("failed to start")),
            "{logs:?}"
        );
        // Restart cannot respawn a manifest-less entry: it
        // returns the stored error clearly, not NotFound, and
        // the entry stays Failed.
        let err = manager.restart("broken-plugin").await.unwrap_err();
        assert!(!matches!(err, PluginError::NotFound(_)), "{err}");
        assert!(err.to_string().contains("failed to load"), "{err}");
        assert!(err.to_string().contains("manifest"), "{err}");
        assert_eq!(manager.list().await[0].status, PluginStatus::Failed);
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn initialize_failure_visible_and_restart_respawns() {
        let dir = write_plugin("init-fail-once", &["workspace.read"]);
        let manager = PluginManager::new(None, None);
        let err = manager.start_plugin(dir.path(), None).await.unwrap_err();
        assert!(err.to_string().contains("init boom"), "{err}");
        let listed = manager.list().await;
        assert_eq!(listed.len(), 1, "failed entry must stay visible");
        assert_eq!(listed[0].status, PluginStatus::Failed);
        assert!(
            listed[0]
                .last_error
                .as_deref()
                .unwrap()
                .contains("init boom"),
            "{:?}",
            listed[0].last_error
        );
        let logs = manager.logs("test-plugin").await.unwrap();
        assert!(
            logs.iter().any(|line| line.contains("init boom")),
            "{logs:?}"
        );
        // record_failed (the daemon/CLI error path) must not
        // downgrade the manifest entry restart respawns from.
        manager
            .record_failed("test-plugin", dir.path(), &err.to_string())
            .await;
        let info = manager.restart("test-plugin").await.unwrap();
        assert_eq!(info.status, PluginStatus::Running);
        assert_eq!(spawn_count(&dir), 2);
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn exit_on_initialize_stays_visible_failed() {
        let dir = write_plugin("exit-on-init", &["workspace.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), None).await.unwrap_err();
        let listed = manager.list().await;
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].status, PluginStatus::Failed);
        assert!(listed[0].last_error.is_some());
        assert!(!manager.logs("test-plugin").await.unwrap().is_empty());
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn spawn_and_settings_seed_failures_stay_visible() {
        // Spawn failure: command binary does not exist.
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join(MANIFEST_FILENAME),
            json!({"id": "no-binary", "command": ["/nonexistent/plugin-bin"]}).to_string(),
        )
        .unwrap();
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), None).await.unwrap_err();
        let listed = manager.list().await;
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].status, PluginStatus::Failed);
        assert!(listed[0].last_error.as_deref().unwrap().contains("spawn"));
        assert!(!manager.logs("no-binary").await.unwrap().is_empty());
        // Restart respawn-attempts (and fails the same way),
        // never NotFound.
        let err = manager.restart("no-binary").await.unwrap_err();
        assert!(!matches!(err, PluginError::NotFound(_)), "{err}");
        assert_eq!(manager.list().await[0].status, PluginStatus::Failed);
        manager.shutdown_all().await;

        // Settings-seed failure: non-object seed is refused by
        // the store before spawn; entry stays Failed + logged.
        let home = tempfile::tempdir().unwrap();
        let dir = write_plugin("echo", &["workspace.read"]);
        let manager = PluginManager::new(None, Some(home.path().to_path_buf()));
        manager
            .start_plugin_with_settings(dir.path(), None, Some(json!("not-an-object")))
            .await
            .unwrap_err();
        let listed = manager.list().await;
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].status, PluginStatus::Failed);
        assert!(listed[0].last_error.is_some());
        assert!(!manager.logs("test-plugin").await.unwrap().is_empty());
        assert_eq!(spawn_count(&dir), 0, "seed failure must not spawn");
        manager.shutdown_all().await;
    }

    fn parse_declared(value: &Value) -> Result<InitializeDeclarations> {
        // daemon.manage is deliberately not requested, so a
        // declaration requiring it exercises the subset rule.
        parse_initialize_declarations(
            "test-plugin",
            value,
            &perms(&["workspace.read", "workspace.write", "daemon.read"]),
        )
    }

    fn valid_declarations() -> Value {
        json!({
            "protocolVersion": 1,
            "capabilities": ["tools", "hooks", "usage", "tunnel", "worktree", "provider"],
            "tools": [{
                "name": "echo",
                "description": "echo",
                "inputSchema": {"type": "object"},
                "requiredPermissions": ["workspace.read"]
            }],
            "hooks": ["agent.state"],
            "usageSources": [{
                "id": "quota", "name": "Quota", "description": "quota",
                "requiredPermissions": ["daemon.read"]
            }],
            "tunnelProviders": [{
                "id": "edge", "label": "Edge", "description": "edge",
                "docsUrl": "https://example.test/edge",
                "requiredPermissions": ["daemon.read"]
            }],
            "providers": [{
                "id": "acme", "label": "Acme", "description": "acme",
                "docsUrl": "https://example.test/acme",
                "hasStatus": true, "hasCatalog": true, "hasSession": false,
                "requiredPermissions": ["daemon.read"]
            }],
            "worktreeManager": {
                "hasRemove": true, "hasRestore": false,
                "requiredPermissions": ["workspace.write"]
            }
        })
    }

    #[test]
    fn initialize_declarations_valid_absent_and_at_caps() {
        let parsed = parse_declared(&valid_declarations()).unwrap();
        assert_eq!(parsed.tools.len(), 1);
        assert_eq!(parsed.hooks, vec!["agent.state".to_string()]);
        assert_eq!(parsed.usage_sources.len(), 1);
        assert_eq!(parsed.tunnel_providers.len(), 1);
        assert_eq!(parsed.providers.len(), 1);
        assert!(parsed.worktree_manager.is_some());

        // Absent collections mean none; worktreeManager null is
        // the explicit none.
        let parsed =
            parse_declared(&json!({"protocolVersion": 1, "worktreeManager": null})).unwrap();
        assert!(parsed.tools.is_empty() && parsed.hooks.is_empty());
        assert!(parsed.usage_sources.is_empty() && parsed.tunnel_providers.is_empty());
        assert!(parsed.providers.is_empty() && parsed.worktree_manager.is_none());

        // Every collection exactly at its cap (hooks and
        // capabilities are bounded tighter by their known
        // sets, so all of those), name/text/docsUrl exactly at
        // theirs, inputSchema exactly 64 KiB.
        let docs_url = format!(
            "https://example.test/{}",
            "a".repeat(MAX_DECLARED_DOCS_URL_CHARS - "https://example.test/".len())
        );
        let mut schema = json!({"type": "object", "pad": ""});
        let overhead = serde_json::to_string(&schema).unwrap().len();
        schema["pad"] = json!("a".repeat(MAX_TOOL_INPUT_SCHEMA_BYTES - overhead));
        assert_eq!(
            serde_json::to_string(&schema).unwrap().len(),
            MAX_TOOL_INPUT_SCHEMA_BYTES
        );
        let mut tools: Vec<Value> = (0..MAX_DECLARED_TOOLS)
            .map(|i| json!({"name": format!("tool-{i}"), "requiredPermissions": []}))
            .collect();
        tools[0] = json!({
            "name": "a".repeat(MAX_DECLARED_NAME_CHARS),
            "description": "d".repeat(MAX_DECLARED_TEXT_CHARS),
            "inputSchema": schema,
            "requiredPermissions": ["workspace.read"]
        });
        let at_caps = json!({
            "protocolVersion": 1,
            "capabilities": KNOWN_CAPABILITIES,
            "tools": tools,
            "hooks": KNOWN_HOOKS,
            "usageSources": (0..MAX_DECLARED_USAGE_SOURCES)
                .map(|i| json!({"id": format!("usage-{i}"), "requiredPermissions": []}))
                .collect::<Vec<_>>(),
            "tunnelProviders": (0..MAX_DECLARED_TUNNEL_PROVIDERS)
                .map(|i| json!({"id": format!("tunnel-{i}"), "requiredPermissions": []}))
                .collect::<Vec<_>>(),
            "providers": [{
                "id": "acme",
                "label": "l".repeat(MAX_DECLARED_TEXT_CHARS),
                "docsUrl": docs_url,
                "requiredPermissions": []
            }],
            "worktreeManager": {"requiredPermissions": []},
        });
        let parsed = parse_declared(&at_caps).unwrap();
        assert_eq!(parsed.tools.len(), MAX_DECLARED_TOOLS);
        assert_eq!(parsed.hooks.len(), KNOWN_HOOKS.len());
        assert_eq!(parsed.usage_sources.len(), MAX_DECLARED_USAGE_SOURCES);
        assert_eq!(parsed.tunnel_providers.len(), MAX_DECLARED_TUNNEL_PROVIDERS);
    }

    #[test]
    fn initialize_declarations_invalid_matrix() {
        let long_name = "a".repeat(MAX_DECLARED_NAME_CHARS + 1);
        let long_text = "d".repeat(MAX_DECLARED_TEXT_CHARS + 1);
        let long_docs = format!(
            "https://example.test/{}",
            "a".repeat(MAX_DECLARED_DOCS_URL_CHARS)
        );
        let mut cases: Vec<(&str, Value)> = Vec::new();
        let mut case = |label: &'static str, mutate: &dyn Fn(&mut Value)| {
            let mut value = valid_declarations();
            mutate(&mut value);
            cases.push((label, value));
        };

        // capabilities / hooks string lists
        case("capabilities non-array", &|v| {
            v["capabilities"] = json!("tools")
        });
        case("capabilities null", &|v| v["capabilities"] = Value::Null);
        case("capabilities non-string", &|v| {
            v["capabilities"] = json!([42])
        });
        case("capabilities empty", &|v| v["capabilities"] = json!([""]));
        case("capabilities duplicate", &|v| {
            v["capabilities"] = json!(["tools", "tools"])
        });
        case("capabilities bad charset", &|v| {
            v["capabilities"] = json!(["bad cap"])
        });
        case("capabilities too long", &|v| {
            v["capabilities"] = json!([long_name.clone()])
        });
        case("capabilities over cap", &|v| {
            v["capabilities"] = json!((0..=MAX_DECLARED_CAPABILITIES)
                .map(|i| format!("cap-{i}"))
                .collect::<Vec<_>>())
        });
        case("hooks null", &|v| v["hooks"] = Value::Null);
        case("hooks bad charset", &|v| {
            v["hooks"] = json!(["agent/state"])
        });
        case("hooks over cap", &|v| {
            v["hooks"] = json!((0..=MAX_DECLARED_HOOKS)
                .map(|i| format!("hook-{i}"))
                .collect::<Vec<_>>())
        });
        // Unknown names/keys and capability/collection mismatch
        case("unknown top-level key", &|v| v["toolz"] = json!([]));
        case("hooks unknown name", &|v| {
            v["hooks"] = json!(["agent.created"])
        });
        case("capabilities unknown name", &|v| {
            v["capabilities"] =
                json!(["tools", "hooks", "usage", "tunnel", "worktree", "provider", "bogus"])
        });
        case("capabilities missing a collection", &|v| {
            v["capabilities"] = json!(["tools", "hooks", "tunnel", "worktree", "provider"])
        });
        case("capabilities without a collection", &|v| {
            v["usageSources"] = json!([])
        });
        case("capabilities absent with collections", &|v| {
            v.as_object_mut().unwrap().remove("capabilities");
        });
        case("capabilities empty with collections", &|v| {
            v["capabilities"] = json!([])
        });

        // tools
        case("tools non-array", &|v| v["tools"] = json!("echo"));
        case("tools null", &|v| v["tools"] = Value::Null);
        case("tools entry non-object", &|v| v["tools"] = json!(["echo"]));
        case("tool unknown field", &|v| v["tools"][0]["bogus"] = json!(1));
        case("tool missing name", &|v| v["tools"] = json!([{}]));
        case("tool name non-string", &|v| {
            v["tools"][0]["name"] = json!(42)
        });
        case("tool name empty", &|v| v["tools"][0]["name"] = json!(""));
        case("tool name bad charset", &|v| {
            v["tools"][0]["name"] = json!("bad name")
        });
        case("tool name leading dash", &|v| {
            v["tools"][0]["name"] = json!("-echo")
        });
        case("tool name too long", &|v| {
            v["tools"][0]["name"] = json!(long_name.clone())
        });
        case("tool duplicate name", &|v| {
            let tool = v["tools"][0].clone();
            v["tools"] = json!([tool.clone(), tool]);
        });
        case("tool description non-string", &|v| {
            v["tools"][0]["description"] = json!(42)
        });
        case("tool description null", &|v| {
            v["tools"][0]["description"] = Value::Null
        });
        case("tool description too long", &|v| {
            v["tools"][0]["description"] = json!(long_text.clone())
        });
        case("tool inputSchema null", &|v| {
            v["tools"][0]["inputSchema"] = Value::Null
        });
        case("tool inputSchema over 64KiB", &|v| {
            v["tools"][0]["inputSchema"] =
                json!({"type": "object", "pad": "a".repeat(MAX_TOOL_INPUT_SCHEMA_BYTES)})
        });
        // inputSchema must be an object schema: arguments are
        // an object and MCP consumers require type object.
        case("tool inputSchema non-object", &|v| {
            v["tools"][0]["inputSchema"] = json!("object")
        });
        case("tool inputSchema array", &|v| {
            v["tools"][0]["inputSchema"] = json!([{"type": "object"}])
        });
        case("tool inputSchema missing type", &|v| {
            v["tools"][0]["inputSchema"] = json!({"properties": {}})
        });
        case("tool inputSchema type string", &|v| {
            v["tools"][0]["inputSchema"] = json!({"type": "string"})
        });
        case("tool inputSchema type non-string", &|v| {
            v["tools"][0]["inputSchema"] = json!({"type": ["object"]})
        });
        // The enforced schema subset must be well-formed, or
        // it would be silently unenforced at call time.
        case("tool inputSchema required non-array", &|v| {
            v["tools"][0]["inputSchema"] = json!({"type": "object", "required": "cwd"})
        });
        case("tool inputSchema required non-string", &|v| {
            v["tools"][0]["inputSchema"] = json!({"type": "object", "required": [42]})
        });
        case("tool inputSchema required empty name", &|v| {
            v["tools"][0]["inputSchema"] = json!({"type": "object", "required": [""]})
        });
        case("tool inputSchema required duplicate", &|v| {
            v["tools"][0]["inputSchema"] = json!({"type": "object", "required": ["cwd", "cwd"]})
        });
        case("tool inputSchema properties non-object", &|v| {
            v["tools"][0]["inputSchema"] = json!({"type": "object", "properties": ["cwd"]})
        });
        case("tool inputSchema property non-object", &|v| {
            v["tools"][0]["inputSchema"] =
                json!({"type": "object", "properties": {"cwd": "string"}})
        });
        case("tool inputSchema property type unknown", &|v| {
            v["tools"][0]["inputSchema"] = json!({
                "type": "object",
                "properties": {"cwd": {"type": "str"}}
            })
        });
        case("tool inputSchema property type union unknown", &|v| {
            v["tools"][0]["inputSchema"] = json!({
                "type": "object",
                "properties": {"cwd": {"type": ["string", "str"]}}
            })
        });
        case("tool inputSchema property type empty union", &|v| {
            v["tools"][0]["inputSchema"] = json!({
                "type": "object",
                "properties": {"cwd": {"type": []}}
            })
        });
        case("tool inputSchema additionalProperties non-bool", &|v| {
            v["tools"][0]["inputSchema"] = json!({
                "type": "object",
                "additionalProperties": {"type": "string"}
            })
        });
        case(
            "tool inputSchema required forbidden by additionalProperties",
            &|v| {
                v["tools"][0]["inputSchema"] = json!({
                    "type": "object",
                    "properties": {"cwd": {"type": "string"}},
                    "required": ["limit"],
                    "additionalProperties": false
                })
            },
        );
        case("tools over cap", &|v| {
            v["tools"] = json!((0..=MAX_DECLARED_TOOLS)
                .map(|i| json!({"name": format!("tool-{i}")}))
                .collect::<Vec<_>>())
        });

        // requiredPermissions, exercised on tools and repeated
        // per collection below
        case("requiredPermissions non-array", &|v| {
            v["tools"][0]["requiredPermissions"] = json!("workspace.read")
        });
        case("requiredPermissions non-string", &|v| {
            v["tools"][0]["requiredPermissions"] = json!([42])
        });
        case("requiredPermissions unknown", &|v| {
            v["tools"][0]["requiredPermissions"] = json!(["bogus.read"])
        });
        case("requiredPermissions duplicate", &|v| {
            v["tools"][0]["requiredPermissions"] = json!(["workspace.read", "workspace.read"])
        });
        case("requiredPermissions not in manifest", &|v| {
            v["tools"][0]["requiredPermissions"] = json!(["daemon.manage"])
        });

        // usageSources
        case("usage non-array", &|v| v["usageSources"] = json!({}));
        case("usage null", &|v| v["usageSources"] = Value::Null);
        case("usage unknown field", &|v| {
            v["usageSources"][0]["bogus"] = json!(1)
        });
        case("usage duplicate id", &|v| {
            let source = v["usageSources"][0].clone();
            v["usageSources"] = json!([source.clone(), source]);
        });
        case("usage bad id", &|v| {
            v["usageSources"][0]["id"] = json!("bad id")
        });
        case("usage name empty", &|v| {
            v["usageSources"][0]["name"] = json!("")
        });
        case("usage name null", &|v| {
            v["usageSources"][0]["name"] = Value::Null
        });
        case("usage name too long", &|v| {
            v["usageSources"][0]["name"] = json!(long_text.clone())
        });
        case("usage description too long", &|v| {
            v["usageSources"][0]["description"] = json!(long_text.clone())
        });
        case("usage requiredPermissions not in manifest", &|v| {
            v["usageSources"][0]["requiredPermissions"] = json!(["daemon.manage"])
        });
        case("usage over cap", &|v| {
            v["usageSources"] = json!((0..=MAX_DECLARED_USAGE_SOURCES)
                .map(|i| json!({"id": format!("usage-{i}")}))
                .collect::<Vec<_>>())
        });

        // tunnelProviders
        case("tunnel non-array", &|v| {
            v["tunnelProviders"] = json!("edge")
        });
        case("tunnel unknown field", &|v| {
            v["tunnelProviders"][0]["bogus"] = json!(1)
        });
        case("tunnel duplicate id", &|v| {
            let provider = v["tunnelProviders"][0].clone();
            v["tunnelProviders"] = json!([provider.clone(), provider]);
        });
        case("tunnel label empty", &|v| {
            v["tunnelProviders"][0]["label"] = json!("")
        });
        case("tunnel label too long", &|v| {
            v["tunnelProviders"][0]["label"] = json!(long_text.clone())
        });
        case("tunnel docsUrl http", &|v| {
            v["tunnelProviders"][0]["docsUrl"] = json!("http://example.test/edge")
        });
        case("tunnel docsUrl no host", &|v| {
            v["tunnelProviders"][0]["docsUrl"] = json!("https:///edge")
        });
        case("tunnel docsUrl credentials", &|v| {
            v["tunnelProviders"][0]["docsUrl"] = json!("https://user@example.test/edge")
        });
        case("tunnel docsUrl too long", &|v| {
            v["tunnelProviders"][0]["docsUrl"] = json!(long_docs.clone())
        });
        case("tunnel requiredPermissions duplicate", &|v| {
            v["tunnelProviders"][0]["requiredPermissions"] = json!(["daemon.read", "daemon.read"])
        });
        case("tunnel over cap", &|v| {
            v["tunnelProviders"] = json!((0..=MAX_DECLARED_TUNNEL_PROVIDERS)
                .map(|i| json!({"id": format!("tunnel-{i}")}))
                .collect::<Vec<_>>())
        });

        // providers
        case("providers non-array", &|v| v["providers"] = json!("acme"));
        case("providers unknown field", &|v| {
            v["providers"][0]["bogus"] = json!(1)
        });
        case("providers duplicate id", &|v| {
            let provider = v["providers"][0].clone();
            v["providers"] = json!([provider.clone(), provider]);
        });
        case("provider hasStatus non-bool", &|v| {
            v["providers"][0]["hasStatus"] = json!("yes")
        });
        case("provider label null", &|v| {
            v["providers"][0]["label"] = Value::Null
        });
        case("provider docsUrl http", &|v| {
            v["providers"][0]["docsUrl"] = json!("http://example.test/acme")
        });
        case("provider requiredPermissions unknown", &|v| {
            v["providers"][0]["requiredPermissions"] = json!(["bogus.read"])
        });
        case("providers over cap", &|v| {
            v["providers"] = json!((0..=MAX_DECLARED_PROVIDERS)
                .map(|i| json!({"id": format!("provider-{i}")}))
                .collect::<Vec<_>>())
        });

        // worktreeManager
        case("worktree non-object", &|v| {
            v["worktreeManager"] = json!("yes")
        });
        case("worktree array", &|v| v["worktreeManager"] = json!([]));
        case("worktree unknown field", &|v| {
            v["worktreeManager"]["bogus"] = json!(1)
        });
        case("worktree hasRemove non-bool", &|v| {
            v["worktreeManager"]["hasRemove"] = json!("yes")
        });
        case("worktree requiredPermissions null", &|v| {
            v["worktreeManager"]["requiredPermissions"] = Value::Null
        });
        case("worktree requiredPermissions not in manifest", &|v| {
            v["worktreeManager"]["requiredPermissions"] = json!(["daemon.manage"])
        });

        // Total declarations over 1 MiB, each inputSchema under
        // its own 64 KiB cap and the tool count under its cap.
        case("declarations total over 1MiB", &|v| {
            v["tools"] = json!((0..17)
                .map(|i| json!({
                    "name": format!("tool-{i}"),
                    "inputSchema": {"type": "object", "pad": "a".repeat(65_000)},
                    "requiredPermissions": []
                }))
                .collect::<Vec<_>>())
        });

        for (label, value) in &cases {
            let err = parse_declared(value)
                .err()
                .unwrap_or_else(|| panic!("{label}: invalid declarations parsed successfully"));
            assert!(matches!(err, PluginError::Manifest(_)), "{label}: {err}");
            assert!(
                err.to_string().contains("invalid initialize"),
                "{label}: {err}"
            );
        }

        // A non-object result is invalid, not an empty declaration set.
        for value in [json!([]), json!("x"), Value::Null] {
            assert!(parse_declared(&value).is_err(), "{value}");
        }
    }

    #[test]
    fn initialize_declaration_errors_bound_huge_names() {
        // Every declaration error that echoes a
        // plugin-supplied name/key (or a serde error naming
        // one) caps the echo at 256 bytes: a 10k-char name
        // must not come back whole in the startup error.
        // The non-string name-list entry reports its JSON
        // type instead of the value at all.
        let huge = "x".repeat(10_000);
        let mut cases: Vec<(&str, Value)> = Vec::new();
        let mut case = |label: &'static str, mutate: &dyn Fn(&mut Value)| {
            let mut value = valid_declarations();
            mutate(&mut value);
            cases.push((label, value));
        };
        case("declared name", &|v| {
            v["tools"][0]["name"] = json!(huge.clone())
        });
        case("unknown permission", &|v| {
            v["tools"][0]["requiredPermissions"] = json!([huge.clone()])
        });
        case("name-list non-string entry", &|v| {
            v["capabilities"] = json!([[huge.clone()]])
        });
        case("null field key", &|v| {
            v["tools"][0][huge.clone()] = Value::Null
        });
        case("duplicate id", &|v| {
            v["tools"] = json!([
                {"name": huge.clone(), "requiredPermissions": []},
                {"name": huge.clone(), "requiredPermissions": []}
            ])
        });
        case("schema property non-object", &|v| {
            v["tools"][0]["inputSchema"] =
                json!({"type": "object", "properties": {huge.clone(): "string"}})
        });
        case("schema property bad type", &|v| {
            v["tools"][0]["inputSchema"] = json!({
                "type": "object",
                "properties": {huge.clone(): {"type": "str"}}
            })
        });
        case("schema required duplicate", &|v| {
            v["tools"][0]["inputSchema"] =
                json!({"type": "object", "required": [huge.clone(), huge.clone()]})
        });
        case("schema required not in properties", &|v| {
            v["tools"][0]["inputSchema"] = json!({
                "type": "object",
                "properties": {},
                "required": [huge.clone()],
                "additionalProperties": false
            })
        });
        case("collection serde error", &|v| {
            v["tools"][0][huge.clone()] = json!(1)
        });
        case("worktreeManager serde error", &|v| {
            v["worktreeManager"][huge.clone()] = json!(1)
        });

        for (label, value) in &cases {
            let err = parse_declared(value)
                .err()
                .unwrap_or_else(|| panic!("{label}: invalid declarations parsed successfully"));
            let message = err.to_string();
            assert!(
                !message.contains(&huge),
                "{label}: error echoes the whole huge name ({} bytes)",
                message.len()
            );
            assert!(
                message.len() < 1_000,
                "{label}: error is {} bytes, not bounded: {message}",
                message.len()
            );
            if *label == "name-list non-string entry" {
                assert!(
                    message.contains("got array"),
                    "{label}: type name reported instead of value: {message}"
                );
            }
        }
    }

    #[tokio::test]
    async fn shutdown_group_kills_grandchild() {
        // The plugin spawns a background grandchild that touches a
        // marker after 1s, then exits promptly on shutdown. The
        // group kill must reap the grandchild with the leader.
        let dir = write_plugin("grandchild", &["workspace.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        within("shutdown_all", manager.shutdown_all()).await;
        wait_grandchild_dead(&dir).await;
        assert!(
            !dir.path().join("grandchild-marker").exists(),
            "grandchild survived shutdown group kill"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn spawn_publish_guard_group_kills_unpublished_grandchild() {
        // Planted assembled fake for the spawn->publish
        // window: a child that already forked a grandchild,
        // dropped before ownership published (the abort
        // across the inner/stdin lock awaits). The armed
        // guard must group-kill; `kill_on_drop` alone would
        // orphan the grandchild and shutdown would see no
        // pid. A disarmed guard (published) must not kill.
        let dir = tempfile::tempdir().unwrap();
        let pidfile = dir.path().join("grandchild-pid");
        let mut cmd = Command::new("sh");
        cmd.args([
            "-c",
            "sleep 30 & echo $! > \"$1\"; wait",
            "sh",
            pidfile.to_str().unwrap(),
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .process_group(0);
        let child = cmd.spawn().unwrap();
        let guard = SpawnPublishGuard::new(child.id());
        let wait_started = Instant::now();
        let grandchild_pid: i32 = loop {
            if let Ok(text) = std::fs::read_to_string(&pidfile) {
                if let Ok(pid) = text.trim().parse() {
                    break pid;
                }
            }
            assert!(
                wait_started.elapsed() < Duration::from_secs(5),
                "grandchild never reported its pid"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        // Abort shape: guard drops first (declared after the
        // child in the spawn path), then the child handle.
        drop(guard);
        drop(child);
        let wait_started = Instant::now();
        loop {
            // SAFETY: signal 0 only probes existence.
            if unsafe { libc::kill(grandchild_pid, 0) } != 0 {
                break;
            }
            assert!(
                wait_started.elapsed() < Duration::from_secs(5),
                "grandchild {grandchild_pid} survived the spawn guard"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // Disarmed (published ownership): dropping the guard
        // leaves the process alone.
        let mut cmd = Command::new("sleep");
        cmd.arg("30")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .process_group(0);
        let mut child = cmd.spawn().unwrap();
        let mut guard = SpawnPublishGuard::new(child.id());
        guard.disarm();
        drop(guard);
        assert!(
            child.try_wait().unwrap().is_none(),
            "disarmed guard killed a published child"
        );
        kill_process_group(child.id());
        let _ = within("published child exit", child.wait()).await;
    }

    #[tokio::test]
    async fn shutdown_all_is_parallel() {
        let dir_a = write_plugin_with_id("ignore-shutdown", &["workspace.read"], "stubborn-a");
        let dir_b = write_plugin_with_id("ignore-shutdown", &["workspace.read"], "stubborn-b");
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir_a.path(), None).await.unwrap();
        manager.start_plugin(dir_b.path(), None).await.unwrap();
        let started = std::time::Instant::now();
        manager.shutdown_all().await;
        // Each plugin burns the full 2s shutdown grace; sequential
        // shutdown would take 4s+.
        assert!(
            started.elapsed() < Duration::from_millis(3500),
            "shutdown was sequential: {:?}",
            started.elapsed()
        );
        assert!(manager
            .list()
            .await
            .iter()
            .all(|p| p.status == PluginStatus::Stopped));
    }

    #[tokio::test]
    async fn shutdown_drains_pending_requests() {
        // An in-flight tool call must fail at shutdown, not ride
        // out the 30s request timeout.
        let dir = write_plugin("slow-tool", &["workspace.read"]);
        let manager = Arc::new(PluginManager::new(None, None));
        manager.start_plugin(dir.path(), None).await.unwrap();
        let caller = manager.clone();
        let call = tokio::spawn(async move {
            caller
                .call_tool(
                    "test-plugin",
                    "echo",
                    json!({}),
                    &perms(&["workspace.read"]),
                )
                .await
        });
        // Wait until the call is actually in flight (its
        // pending entry registered), not a fixed delay.
        let process = manager.get("test-plugin").await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while process.lock_pending().len() != 1 {
            assert!(Instant::now() < deadline, "tool call never became pending");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let started = std::time::Instant::now();
        manager.shutdown_all().await;
        let result = call.await.unwrap();
        assert!(result.is_err(), "{result:?}");
        // 2s shutdown grace + group kill, far under the timeout.
        assert!(
            started.elapsed() < Duration::from_secs(4),
            "pending request not drained: {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn declaration_snapshot_shares_arc_allocation() {
        let process = test_process();
        {
            let mut inner = process.inner.lock().await;
            inner.status = PluginStatus::Running;
            inner.last_known = Some(Arc::clone(&inner.declarations));
        }
        let (_, snapshot) = PluginManager::declaration_snapshot(&process).await;
        let current = PluginManager::current_declarations(&process).await;
        assert!(Arc::ptr_eq(&snapshot, &current));
        let inner = process.inner.lock().await;
        assert!(Arc::ptr_eq(&snapshot, inner.last_known.as_ref().unwrap()));
    }

    /// Bare process for guard tests: generation 1, nothing spawned.
    fn test_process() -> Arc<PluginProcess> {
        Arc::new(PluginProcess {
            id: "test-plugin".to_string(),
            directory: PathBuf::from("/tmp"),
            manifest: None,
            granted: HashSet::new(),
            inner: Mutex::new(ProcessInner {
                child: None,
                pid: None,
                next_id: 1,
                status: PluginStatus::Stopped,
                declarations: Arc::new(DeclaredSet::default()),
                last_known: None,
                auto_restarts: VecDeque::new(),
                last_error: None,
                malformed_lines: 0,
            }),
            stdin: Mutex::new(None),
            host_callback_slots: Arc::new(tokio::sync::Semaphore::new(MAX_HOST_CALLBACK_TASKS)),
            dropped_host_callbacks: AtomicU64::new(0),
            pending: StdMutex::new(HashMap::new()),
            lifecycle: Mutex::new(()),
            #[cfg(test)]
            lifecycle_waiters: AtomicUsize::new(0),
            #[cfg(test)]
            stdin_waiters: AtomicUsize::new(0),
            #[cfg(test)]
            inner_waiters: AtomicUsize::new(0),
            generation: AtomicU64::new(1),
            running_generation: AtomicU64::new(0),
            terminal: AtomicBool::new(false),
            write_poisoned_generation: AtomicU64::new(0),
            logs: StdMutex::new(LogBuffer::default()),
            suppressed_log_lines: AtomicU64::new(0),
            host_callback_bucket: StdMutex::new(TokenBucket::new()),
            restart_count: AtomicU64::new(0),
            auto_restart: false,
            initial_settings: StdMutex::new(None),
        })
    }

    #[test]
    fn pending_guard_drop_outside_runtime_removes_entry() {
        // Plain #[test]: no tokio runtime on this thread. The
        // old guard called tokio::spawn in Drop and panicked
        // here (and during runtime shutdown).
        let process = test_process();
        let (tx, _rx) = oneshot::channel();
        process
            .lock_pending()
            .insert(7, Pending { tx, generation: 1 });
        drop(PendingGuard {
            process: process.clone(),
            id: 7,
        });
        assert!(process.lock_pending().is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn write_guard_drop_after_runtime_death_poisons_kills_and_clears_stdin() {
        // Guard created inside a runtime (capturing its handle),
        // dropped after that runtime is gone: Drop must not
        // panic, and the synchronous cleanup must still poison
        // the generation, kill the process group, and clear
        // stdin. The old guard's tokio::spawn panicked here.
        let process = test_process();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let (guard, mut child) = runtime.block_on(async {
            let mut command = Command::new("sleep");
            command
                .arg("30")
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::null());
            // Own process group, like a spawned plugin, so the
            // guard's group-kill reaches it.
            command.process_group(0);
            let mut child = command.spawn().unwrap();
            let pid = child.id();
            {
                let mut inner = process.inner.lock().await;
                inner.pid = pid;
                *process.stdin.lock().await = child.stdin.take().map(|stdin| (1, pid, stdin));
            }
            (WriteGuard::new(process.clone(), 1, pid), child)
        });
        drop(runtime);
        drop(guard);
        assert_eq!(process.write_poisoned_generation.load(Ordering::SeqCst), 1);
        assert!(process.stdin.try_lock().unwrap().is_none());
        let mut exited = false;
        for _ in 0..200 {
            if child.try_wait().unwrap().is_some() {
                exited = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(exited, "write guard did not kill the process group");
    }

    #[test]
    fn stale_write_guard_cannot_poison_or_clear_successor() {
        // Generation 2 is current; a generation-1 guard dropping
        // late (outside any runtime) must not poison generation
        // 2's stream or clear its stdin/pid, and must not lower
        // a newer poison either.
        let process = test_process();
        process.generation.store(2, Ordering::SeqCst);
        process.inner.try_lock().unwrap().pid = Some(424_242);
        drop(WriteGuard::new(process.clone(), 1, None));
        assert_eq!(
            process.write_poisoned_generation.load(Ordering::SeqCst),
            1,
            "stale guard poisoned the successor generation"
        );
        assert_eq!(process.inner.try_lock().unwrap().pid, Some(424_242));
        // Clear the fake pid before the matching-generation
        // guard drops: its group-kill must never target a
        // made-up pgid.
        process.inner.try_lock().unwrap().pid = None;
        drop(WriteGuard::new(process.clone(), 2, None));
        assert_eq!(process.write_poisoned_generation.load(Ordering::SeqCst), 2);
        drop(WriteGuard::new(process.clone(), 1, None));
        assert_eq!(
            process.write_poisoned_generation.load(Ordering::SeqCst),
            2,
            "stale guard lowered the poisoned generation"
        );
        // A disarmed guard (write completed) does nothing.
        let mut guard = WriteGuard::new(process.clone(), 3, None);
        guard.armed = false;
        drop(guard);
        assert_eq!(process.write_poisoned_generation.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn cancelled_request_frees_pending_entry() {
        // Aborting an in-flight call drops its PendingGuard;
        // the entry must be gone once the abort settles, not
        // leaked against MAX_PENDING_REQUESTS.
        let dir = write_plugin("slow-tool", &["workspace.read"]);
        let manager = Arc::new(PluginManager::new(None, None));
        manager.start_plugin(dir.path(), None).await.unwrap();
        let caller = manager.clone();
        let call = tokio::spawn(async move {
            caller
                .call_tool(
                    "test-plugin",
                    "echo",
                    json!({}),
                    &perms(&["workspace.read"]),
                )
                .await
        });
        let process = manager
            .plugins
            .lock()
            .await
            .get("test-plugin")
            .unwrap()
            .clone();
        for _ in 0..100 {
            if !process.lock_pending().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(process.lock_pending().len(), 1);
        call.abort();
        assert!(within("aborted call", call)
            .await
            .unwrap_err()
            .is_cancelled());
        assert!(
            process.lock_pending().is_empty(),
            "cancelled request leaked its pending entry"
        );
        within("shutdown_all", manager.shutdown_all()).await;
    }

    #[tokio::test]
    async fn aborted_start_during_initialize_kills_and_settles_failed() {
        // First initialize sleeps 3s. Aborting the start there
        // must group-kill the published-but-uninitialized
        // generation and settle the registration `Failed` with
        // a `last_error`, not leave a live process reported
        // `Stopped`. The registration stays restartable.
        let dir = write_plugin("delayed-init-pidfile", &["workspace.read"]);
        let manager = Arc::new(PluginManager::new(None, None));
        let start = {
            let manager = manager.clone();
            let path = dir.path().to_path_buf();
            tokio::spawn(async move { manager.start_plugin(&path, None).await })
        };
        for _ in 0..200 {
            if !spawned_pids(&dir).is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(spawned_pids(&dir).len(), 1, "initialize never began");
        start.abort();
        assert!(within("aborted start", start)
            .await
            .unwrap_err()
            .is_cancelled());
        let info = &manager.list().await[0];
        assert_eq!(info.status, PluginStatus::Failed, "{info:?}");
        assert!(
            info.last_error
                .as_deref()
                .is_some_and(|e| e.contains("cancelled during initialize")),
            "{info:?}"
        );
        assert!(info.tools.is_empty(), "{info:?}");
        assert_no_live_spawned_pids(&dir).await;
        // Explicit restart respawns (second initialize is fast)
        // and the new generation is fully usable.
        let info = within(
            "restart after aborted start",
            manager.restart("test-plugin"),
        )
        .await
        .unwrap();
        assert_eq!(info.status, PluginStatus::Running);
        assert_eq!(spawn_count(&dir), 2);
        let result = within(
            "tool call after aborted start",
            manager.call_tool(
                "test-plugin",
                "echo",
                json!({"after": true}),
                &perms(&["workspace.read"]),
            ),
        )
        .await
        .unwrap();
        assert_eq!(result["echo"]["after"], true);
        within("shutdown_all", manager.shutdown_all()).await;
        assert_no_live_spawned_pids(&dir).await;
    }

    #[tokio::test]
    async fn aborted_shutdown_all_does_not_wedge_manager() {
        // The plugin ignores `shutdown`, so `shutdown_all` is
        // still draining (2s grace) when aborted. The active
        // count must not leak: a start issued afterwards
        // succeeds instead of refusing as "shutting down"
        // forever.
        let dir = write_plugin("ignore-shutdown", &["workspace.read"]);
        let manager = Arc::new(PluginManager::new(None, None));
        manager.start_plugin(dir.path(), None).await.unwrap();
        let shutdown = {
            let manager = manager.clone();
            tokio::spawn(async move { manager.shutdown_all().await })
        };
        for _ in 0..200 {
            if manager.shutdown_active.load(Ordering::SeqCst) == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(manager.shutdown_active.load(Ordering::SeqCst), 1);
        shutdown.abort();
        assert!(within("aborted shutdown_all", shutdown)
            .await
            .unwrap_err()
            .is_cancelled());
        assert_eq!(
            manager.shutdown_active.load(Ordering::SeqCst),
            0,
            "aborted shutdown_all leaked shutdown_active"
        );
        let other = write_plugin_with_id("echo", &["workspace.read"], "other-plugin");
        let info = within(
            "start after aborted shutdown_all",
            manager.start_plugin(other.path(), None),
        )
        .await
        .unwrap();
        assert_eq!(info.status, PluginStatus::Running);
        within("shutdown_all", manager.shutdown_all()).await;
        assert_eq!(manager.shutdown_active.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn aborted_shutdown_and_stop_group_kill_grandchild() {
        // The plugin forks a grandchild that touches a marker
        // after 1s, then ignores `shutdown`, so both
        // `shutdown_all` and `stop` are still in the 2s exit
        // grace when aborted. The shutdown guard must
        // group-kill: dropping only the leader handle
        // (`kill_on_drop`) orphans the grandchild, and a later
        // shutdown sees no child and will not kill the stored
        // pid, so the marker would land.
        for use_stop in [false, true] {
            let dir = write_plugin("grandchild-ignore-shutdown", &["workspace.read"]);
            let manager = Arc::new(PluginManager::new(None, None));
            manager.start_plugin(dir.path(), None).await.unwrap();
            let task = {
                let manager = manager.clone();
                tokio::spawn(async move {
                    if use_stop {
                        let _ = manager.stop("test-plugin").await;
                    } else {
                        manager.shutdown_all().await;
                    }
                })
            };
            // Wait until the shutdown has taken the child and
            // entered the grace (status flips to Stopped
            // first), then abort inside it.
            for _ in 0..200 {
                if manager.list().await[0].status == PluginStatus::Stopped {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!(manager.list().await[0].status, PluginStatus::Stopped);
            task.abort();
            assert!(within("aborted shutdown task", task)
                .await
                .unwrap_err()
                .is_cancelled());
            wait_grandchild_dead(&dir).await;
            assert!(
                !dir.path().join("grandchild-marker").exists(),
                "grandchild survived aborted {}",
                if use_stop { "stop" } else { "shutdown_all" }
            );
            // The manager is still usable and a follow-up
            // shutdown completes (no child left to kill).
            within("follow-up shutdown_all", manager.shutdown_all()).await;
        }
    }

    #[test]
    fn log_lines_are_byte_capped() {
        let line = truncate_capped("x".repeat(1024 * 1024), MAX_LOG_LINE_BYTES, false);
        assert!(line.len() <= MAX_LOG_LINE_BYTES + 32);
        assert!(line.ends_with("[truncated]"));
        // Multibyte boundary: truncation must not split a char.
        let line = truncate_capped("\u{1f600}".repeat(40_000), MAX_LOG_LINE_BYTES, false);
        assert!(line.len() <= MAX_LOG_LINE_BYTES + 32);
        assert_eq!(
            truncate_capped("short".into(), MAX_LOG_LINE_BYTES, false),
            "short"
        );
    }

    #[test]
    fn prefix_redaction_secret_cut_at_boundary_does_not_leak() {
        // Assembled fake marker only; no secret-shaped literal.
        let fake = concat!("PLA", "NTED");
        let secret = format!("{fake}-{}", "x".repeat(32 * 1024));
        // Each secret starts before the 2 KiB error cap and
        // runs far past cap + overlap: the retained prefix
        // must carry the redaction, never the secret prefix.
        for message in [
            format!("{} api_key={secret} tail", "p".repeat(2000)),
            format!("{} Bearer {secret}", "p".repeat(2000)),
            format!("{} sk-{fake}{}", "p".repeat(2035), "a".repeat(32 * 1024)),
            // URL userinfo: the `@` sits past the overlap
            // behind the long password, so only the dangling
            // authority guard keeps its prefix out.
            format!(
                "{} https://user:{secret}@example.invalid/",
                "p".repeat(1900)
            ),
            format!("{} https://{secret}@example.invalid/", "p".repeat(1900)),
        ] {
            let out = bounded_plugin_error(&message);
            assert!(!out.contains(fake), "secret leaked: {out}");
            assert!(out.len() <= MAX_PLUGIN_ERROR_BYTES + 32, "{}", out.len());
            assert!(out.ends_with("[truncated]"), "{out}");
        }
        assert_eq!(bounded_plugin_error("plain error"), "plain error");
        let huge = bounded_plugin_error(&"p".repeat(1024 * 1024));
        assert!(huge.len() <= MAX_PLUGIN_ERROR_BYTES + 32, "{}", huge.len());
        assert!(huge.ends_with("[truncated]"), "{huge}");

        // Same bound on the log-line sink at its 64 KiB cap.
        for line in [
            format!(
                "{} api_key={secret} tail",
                "p".repeat(MAX_LOG_LINE_BYTES - 100)
            ),
            format!(
                "{} https://user:{secret}@example.invalid/",
                "p".repeat(MAX_LOG_LINE_BYTES - 200)
            ),
        ] {
            let out = sanitize_log_line(&line);
            assert!(!out.contains(fake), "secret leaked: {out}");
            assert!(out.len() <= MAX_LOG_LINE_BYTES + 32, "{}", out.len());
            assert!(out.ends_with("[truncated]"), "{out}");
        }
        assert_eq!(sanitize_log_line("plain line"), "plain line");
    }

    #[test]
    fn log_buffer_evicts_by_count_and_bytes_with_tracked_total() {
        let mut buffer = LogBuffer::default();
        for i in 0..300 {
            buffer.push(format!("line {i}"));
        }
        assert_eq!(buffer.lines.len(), MAX_LOG_LINES);
        assert_eq!(buffer.lines.front().unwrap(), "line 100");
        assert_eq!(
            buffer.total_bytes,
            buffer.lines.iter().map(|line| line.len()).sum::<usize>()
        );
        // Byte cap evicts too, and the tracked total stays
        // exact through every eviction (no re-sum on push).
        for _ in 0..100 {
            buffer.push("x".repeat(MAX_LOG_LINE_BYTES));
        }
        assert!(buffer.total_bytes <= MAX_LOG_TOTAL_BYTES);
        assert!(buffer.lines.len() <= MAX_LOG_LINES);
        assert_eq!(
            buffer.total_bytes,
            buffer.lines.iter().map(|line| line.len()).sum::<usize>()
        );
    }

    #[test]
    fn bucketed_log_coalesces_suppressed_lines() {
        let process = test_process();
        {
            let mut bucket = process.host_callback_bucket.lock().unwrap();
            bucket.tokens = 0.0;
            bucket.last = Instant::now();
        }
        for i in 0..5 {
            process.log_bucketed(|| format!("stderr: flood {i}"));
        }
        assert!(process.logs.lock().unwrap().lines.is_empty());
        assert_eq!(process.suppressed_log_lines.load(Ordering::SeqCst), 5);
        // Next admitted line carries the coalesced count.
        process.host_callback_bucket.lock().unwrap().tokens = 1.0;
        process.log_bucketed(|| "stderr: after".to_string());
        assert_eq!(process.suppressed_log_lines.load(Ordering::SeqCst), 0);
        assert_eq!(
            process
                .logs
                .lock()
                .unwrap()
                .lines
                .iter()
                .collect::<Vec<_>>(),
            vec![&"stderr: after [+5 plugin output lines suppressed: rate limited]".to_string()]
        );
    }

    #[test]
    fn hook_drop_log_is_coalesced() {
        let manager = PluginManager::new(None, None);
        let first = note_hook_drop(&manager.hook_dropped, "agent.state", "queue full (64)");
        assert!(first.unwrap().contains("(1 dropped total)"));
        for _ in 0..998 {
            assert!(
                note_hook_drop(&manager.hook_dropped, "agent.state", "queue full (64)").is_none()
            );
        }
        let thousandth = note_hook_drop(&manager.hook_dropped, "agent.state", "queue full (64)");
        assert!(thousandth.unwrap().contains("(1000 dropped total)"));
    }

    #[test]
    fn serialized_cap_boundary() {
        // Serialized string of exactly `cap` bytes passes;
        // one byte over refuses with the typed code.
        let at_cap = json!("x".repeat(MAX_PLUGIN_TOOL_ARGUMENTS_BYTES - 2));
        assert!(check_serialized_cap(
            "p",
            &at_cap,
            MAX_PLUGIN_TOOL_ARGUMENTS_BYTES,
            -32602,
            "too big"
        )
        .is_ok());
        let over_cap = json!("x".repeat(MAX_PLUGIN_TOOL_ARGUMENTS_BYTES - 1));
        let err = check_serialized_cap(
            "p",
            &over_cap,
            MAX_PLUGIN_TOOL_ARGUMENTS_BYTES,
            -32602,
            "too big",
        )
        .unwrap_err();
        assert!(
            matches!(err, PluginError::Rpc { code: -32602, .. }),
            "{err}"
        );
    }

    #[test]
    fn log_params_capped_before_format_and_bucket_refills() {
        let params = json!({ "message": "x".repeat(1024 * 1024) });
        let text = format_params_capped(&params, MAX_LOG_LINE_BYTES);
        assert!(text.len() <= MAX_LOG_LINE_BYTES + 32, "{}", text.len());
        assert!(text.ends_with("[truncated]"));
        assert_eq!(
            format_params_capped(&json!({ "a": 1 }), MAX_LOG_LINE_BYTES),
            r#"{"a":1}"#
        );

        let start = Instant::now();
        let mut bucket = TokenBucket {
            tokens: HOST_CALLBACK_BURST,
            last: start,
        };
        for _ in 0..(HOST_CALLBACK_BURST as usize) {
            assert!(bucket.try_take(start));
        }
        assert!(!bucket.try_take(start), "burst exhausted");
        // One second refills at the refill rate, capped at burst.
        let later = start + Duration::from_secs(1);
        for _ in 0..(HOST_CALLBACK_REFILL_PER_SEC as usize) {
            assert!(bucket.try_take(later));
        }
        assert!(!bucket.try_take(later));
        assert!(bucket.try_take(start + Duration::from_secs(3600)));
    }

    #[tokio::test]
    async fn host_callback_flood_rate_limited_tool_response_not_blocked() {
        struct SlowCountingHost(std::sync::atomic::AtomicUsize);
        #[async_trait::async_trait]
        impl PluginHost for SlowCountingHost {
            async fn handle(
                &self,
                _id: &str,
                method: &str,
                _p: Value,
                _validity: PluginGenerationValidity,
            ) -> Result<Value> {
                self.0.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(20)).await;
                Ok(json!({ "method": method, "agents": [] }))
            }
        }
        let host = Arc::new(SlowCountingHost(std::sync::atomic::AtomicUsize::new(0)));
        let dir = write_plugin("flood", &["workspace.read"]);
        let manager = PluginManager::new(Some(host.clone()), None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        // 300 host callbacks queued ahead of the tool response
        // on the reader: uncapped, the slow host alone would
        // take 6s; the bucket admits a burst and answers the
        // rest rate_limited immediately.
        let started = Instant::now();
        let result = manager
            .call_tool("test-plugin", "hostcall", json!({}), &perms(&[]))
            .await
            .unwrap();
        assert_eq!(result["flooded"], 300);
        assert!(
            started.elapsed() < Duration::from_secs(4),
            "flood blocked the tool response: {:?}",
            started.elapsed()
        );
        let host_calls = host.0.load(Ordering::SeqCst);
        assert!(
            host_calls <= (HOST_CALLBACK_BURST as usize) + 10,
            "host call count not capped: {host_calls}"
        );
        // The excess got -32000 rate_limited replies (the
        // plugin counts them as they arrive after its result).
        let mut rate_limited = 0usize;
        for _ in 0..100 {
            rate_limited = std::fs::read_to_string(dir.path().join("rate-limited"))
                .map(|text| text.lines().count())
                .unwrap_or(0);
            if rate_limited > 200 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(rate_limited > 200, "only {rate_limited} rate_limited");
        manager.shutdown_all().await;
    }

    #[test]
    fn tool_arguments_checked_against_declared_schema() {
        let tool = |schema: Option<Value>| PluginToolDefinition {
            name: "echo".to_string(),
            description: String::new(),
            input_schema: schema,
            required_permissions: Vec::new(),
        };
        let strict = tool(Some(json!({
            "type": "object",
            "properties": {
                "cwd": {"type": "string"},
                "limit": {"type": "integer"},
                "ratio": {"type": "number"},
                "flag": {"type": "boolean"},
                "maybe": {"type": ["string", "null"]}
            },
            "required": ["cwd"],
            "additionalProperties": false
        })));
        let check = |tool: &PluginToolDefinition, args: Value| {
            validate_tool_arguments("test-plugin", tool, &args)
        };
        assert!(check(&strict, json!({"cwd": "/tmp"})).is_ok());
        assert!(check(
            &strict,
            json!({"cwd": "/tmp", "limit": 3, "ratio": 1.5, "flag": true, "maybe": null})
        )
        .is_ok());
        assert!(check(&strict, json!({"cwd": "/tmp", "maybe": "x"})).is_ok());
        for (label, args) in [
            ("missing required", json!({})),
            ("unknown key", json!({"cwd": "/tmp", "bogus": 1})),
            ("string as integer", json!({"cwd": "/tmp", "limit": "3"})),
            ("float as integer", json!({"cwd": "/tmp", "limit": 1.5})),
            ("bool as integer", json!({"cwd": "/tmp", "limit": true})),
            ("integer as string", json!({"cwd": 42})),
            ("string as boolean", json!({"cwd": "/tmp", "flag": "true"})),
            ("number as union", json!({"cwd": "/tmp", "maybe": 1})),
        ] {
            let err = check(&strict, args).unwrap_err();
            assert!(
                matches!(err, PluginError::Rpc { code: -32602, .. }),
                "{label}: {err:?}"
            );
        }
        let err = check(&strict, json!({"cwd": "/tmp", "bogus": 1})).unwrap_err();
        assert!(err.to_string().contains("unknown argument"), "{err}");
        assert!(err.to_string().contains("bogus"), "{err}");
        // No schema, an open schema, and additionalProperties
        // true all accept unknown keys; required still applies
        // without additionalProperties.
        assert!(check(&tool(None), json!({"anything": 1})).is_ok());
        assert!(check(
            &tool(Some(json!({"type": "object"}))),
            json!({"anything": 1})
        )
        .is_ok());
        let open = tool(Some(json!({
            "type": "object",
            "properties": {"cwd": {"type": "string"}},
            "required": ["cwd"],
            "additionalProperties": true
        })));
        assert!(check(&open, json!({"cwd": "/tmp", "extra": 1})).is_ok());
        assert!(check(&open, json!({"extra": 1})).is_err());
        // additionalProperties false with no properties forbids
        // every key.
        let empty = tool(Some(json!({
            "type": "object",
            "properties": {},
            "additionalProperties": false
        })));
        assert!(check(&empty, json!({})).is_ok());
        assert!(check(&empty, json!({"bogus": 1})).is_err());
    }

    #[test]
    fn tool_argument_errors_bound_many_and_huge_names() {
        // 100 unknown keys against 100 known properties:
        // the error names only the first 16 of each in
        // sorted order (partial selection, not a full
        // sort), and huge names are echo-capped wherever
        // they surface: unknown/known lists, the required
        // argument, and the type-mismatch argument.
        let tool = |schema: Value| PluginToolDefinition {
            name: "echo".to_string(),
            description: String::new(),
            input_schema: Some(schema),
            required_permissions: Vec::new(),
        };
        let properties: serde_json::Map<String, Value> = (0..100)
            .map(|i| (format!("known-{i:03}"), json!({"type": "string"})))
            .collect();
        let strict = tool(json!({
            "type": "object",
            "properties": properties,
            "additionalProperties": false
        }));
        // Insert unknown keys in reverse order so sorted
        // output cannot be insertion order by accident.
        let arguments: serde_json::Map<String, Value> = (0..100)
            .rev()
            .map(|i| (format!("unknown-{i:03}"), json!(i)))
            .collect();
        let err = validate_tool_arguments("test-plugin", &strict, &Value::Object(arguments))
            .unwrap_err()
            .to_string();
        for i in 0..16 {
            assert!(err.contains(&format!("unknown-{i:03}")), "{err}");
            assert!(err.contains(&format!("known-{i:03}")), "{err}");
        }
        for i in [16, 50, 99] {
            assert!(!err.contains(&format!("unknown-{i:03}")), "{err}");
            assert!(!err.contains(&format!("known-{i:03}")), "{err}");
        }
        assert!(
            err.find("unknown-000").unwrap() < err.find("unknown-015").unwrap(),
            "unknown names sorted: {err}"
        );
        assert!(
            err.find("known-000").unwrap() < err.find("known-015").unwrap(),
            "known names sorted: {err}"
        );

        // Huge names: 100 unknown keys of 1k chars each
        // still produce a bounded error (16 capped echoes
        // per list at most).
        let huge_properties: serde_json::Map<String, Value> = (0..100)
            .map(|i| {
                (
                    format!("known-{i:03}-{}", "k".repeat(1_000)),
                    json!({"type": "string"}),
                )
            })
            .collect();
        let huge_strict = tool(json!({
            "type": "object",
            "properties": huge_properties,
            "additionalProperties": false
        }));
        let huge_arguments: serde_json::Map<String, Value> = (0..100)
            .map(|i| (format!("unknown-{i:03}-{}", "u".repeat(1_000)), json!(i)))
            .collect();
        let err =
            validate_tool_arguments("test-plugin", &huge_strict, &Value::Object(huge_arguments))
                .unwrap_err()
                .to_string();
        assert!(!err.contains(&"u".repeat(300)), "unknown echo capped");
        assert!(!err.contains(&"k".repeat(300)), "known echo capped");
        assert!(err.len() < 9_000, "error bounded: {} bytes", err.len());

        // Required and type-mismatch names are capped too.
        let huge = "x".repeat(10_000);
        let required = tool(json!({"type": "object", "required": [huge.clone()]}));
        let err = validate_tool_arguments("test-plugin", &required, &json!({}))
            .unwrap_err()
            .to_string();
        assert!(!err.contains(&huge) && err.len() < 1_000, "{err}");
        let typed = tool(json!({
            "type": "object",
            "properties": {huge.clone(): {"type": "string"}}
        }));
        let mut arguments = serde_json::Map::new();
        arguments.insert(huge.clone(), json!(42));
        let err = validate_tool_arguments("test-plugin", &typed, &Value::Object(arguments))
            .unwrap_err()
            .to_string();
        assert!(!err.contains(&huge) && err.len() < 1_000, "{err}");
        assert!(err.contains("must be string, got integer"), "{err}");
    }

    #[tokio::test]
    async fn call_tool_enforces_input_schema_host_side() {
        // The fixture plugin itself accepts anything, so a
        // rejection here is the host's schema check, before
        // the call reaches the plugin.
        let dir = write_plugin("schema-tool", &["workspace.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        let caller = perms(&["workspace.read"]);
        let result = manager
            .call_tool(
                "test-plugin",
                "echo",
                json!({"cwd": "/tmp", "limit": 2}),
                &caller,
            )
            .await
            .unwrap();
        assert_eq!(result["echo"]["cwd"], "/tmp");
        for args in [
            json!({}),
            json!({"cwd": "/tmp", "bogus": 1}),
            json!({"cwd": 42}),
            json!({"cwd": "/tmp", "limit": "2"}),
        ] {
            let err = manager
                .call_tool("test-plugin", "echo", args.clone(), &caller)
                .await
                .unwrap_err();
            assert!(
                matches!(err, PluginError::Rpc { code: -32602, .. }),
                "{args}: {err:?}"
            );
        }
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn call_tool_rejects_non_object_arguments_before_lookup() {
        let manager = PluginManager::new(None, None);
        let err = manager
            .call_tool("nope", "echo", json!([]), &HashSet::new())
            .await
            .unwrap_err();
        assert!(
            matches!(err, PluginError::Rpc { code: -32602, .. }),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn missing_command_is_manifest_error() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(MANIFEST_FILENAME), r#"{"id":"no-command"}"#).unwrap();
        let manager = PluginManager::new(None, None);
        let err = manager.start_plugin(dir.path(), None).await.unwrap_err();
        assert!(matches!(err, PluginError::Manifest(_)), "{err}");
    }
    #[tokio::test]
    async fn id_mismatch_and_duplicate_start_are_refused() {
        let dir = write_plugin("echo", &["workspace.read"]);
        let manager = PluginManager::new(Some(Arc::new(StubHost)), None);
        // Config key != manifest id: refused before spawn.
        let err = manager
            .start_plugin_expected(dir.path(), Some("other-plugin"), None, None)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("id mismatch"), "{err}");
        assert!(manager.list().await.is_empty());
        manager
            .start_plugin_expected(dir.path(), Some("test-plugin"), None, None)
            .await
            .unwrap();
        // Second start of the same id: refused, first keeps running.
        let err = manager.start_plugin(dir.path(), None).await.unwrap_err();
        assert!(err.to_string().contains("already started"), "{err}");
        assert_eq!(manager.list().await.len(), 1);
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn concurrent_calls_after_crash_respawn_once() {
        let dir = write_plugin("crash-once", &["workspace.read"]);
        let manager = Arc::new(PluginManager::new(None, None));
        manager.start_plugin(dir.path(), None).await.unwrap();
        let err = manager
            .call_tool(
                "test-plugin",
                "echo",
                json!({}),
                &perms(&["workspace.read"]),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                PluginError::Rpc { .. } | PluginError::NotRunning { .. }
            ),
            "{err}"
        );
        // Eight concurrent callers on the crashed plugin share
        // one respawn instead of spawning eight generations.
        let mut set = JoinSet::new();
        for i in 0..8 {
            let manager = manager.clone();
            set.spawn(async move {
                manager
                    .call_tool(
                        "test-plugin",
                        "echo",
                        json!({"i": i}),
                        &perms(&["workspace.read"]),
                    )
                    .await
            });
        }
        while let Some(joined) = set.join_next().await {
            joined.unwrap().unwrap();
        }
        assert_eq!(spawn_count(&dir), 2);
        let info = &manager.list().await[0];
        assert_eq!(info.status, PluginStatus::Running);
        assert_eq!(info.restart_count, 1);
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn concurrent_duplicate_start_spawns_once() {
        let dir = write_plugin("echo", &["workspace.read"]);
        let manager = Arc::new(PluginManager::new(None, None));
        let mut set = JoinSet::new();
        for _ in 0..2 {
            let manager = manager.clone();
            let path = dir.path().to_path_buf();
            set.spawn(async move { manager.start_plugin(&path, None).await });
        }
        let mut oks = 0;
        let mut duplicates = 0;
        while let Some(joined) = set.join_next().await {
            match joined.unwrap() {
                Ok(_) => oks += 1,
                Err(e) => {
                    assert!(e.to_string().contains("already started"), "{e}");
                    duplicates += 1;
                }
            }
        }
        assert_eq!((oks, duplicates), (1, 1));
        assert_eq!(spawn_count(&dir), 1);
        assert_eq!(manager.list().await.len(), 1);
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn stale_grandchild_stdout_cannot_touch_new_generation() {
        let dir = write_plugin("grandchild-stdout", &["workspace.read"]);
        let host = Arc::new(CountingHost(std::sync::atomic::AtomicUsize::new(0)));
        let manager = PluginManager::new(Some(host.clone()), None);
        let manager = Arc::new(manager);
        manager.start_plugin(dir.path(), None).await.unwrap();
        // Leader crashes; its detached grandchild still holds
        // the old stdout pipe and writes forged lines at 1.2s.
        // The in-flight call cannot EOF-fail while the pipe is
        // held open, so drive it concurrently and let a status
        // refresh observe the dead leader.
        let crashing = {
            let manager = manager.clone();
            tokio::spawn(async move {
                manager
                    .call_tool(
                        "test-plugin",
                        "echo",
                        json!({}),
                        &perms(&["workspace.read"]),
                    )
                    .await
            })
        };
        // Poll until a status refresh observes the dead
        // leader, not a fixed delay.
        let deadline = Instant::now() + Duration::from_secs(5);
        while manager.list().await[0].status != PluginStatus::Crashed {
            assert!(Instant::now() < deadline, "leader crash never observed");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let _ = crashing.await.unwrap().unwrap_err();
        // Respawn a new generation before the forged lines land.
        let result = manager
            .call_tool(
                "test-plugin",
                "echo",
                json!({"gen": 2}),
                &perms(&["workspace.read"]),
            )
            .await
            .unwrap();
        assert_eq!(result["echo"]["gen"], 2);
        assert_eq!(spawn_count(&dir), 2);
        // Let the grandchild write its forged malformed/log/
        // host-request lines and exit, EOFing the old reader.
        tokio::time::sleep(Duration::from_millis(2000)).await;
        let info = &manager.list().await[0];
        assert_eq!(info.status, PluginStatus::Running, "{info:?}");
        assert_eq!(info.malformed_lines, 0);
        assert_eq!(host.0.load(Ordering::SeqCst), 0);
        assert!(
            !manager
                .logs("test-plugin")
                .await
                .unwrap()
                .iter()
                .any(|line| line.contains("forged")),
            "stale generation log line leaked"
        );
        // The new generation is still fully usable.
        let result = manager
            .call_tool(
                "test-plugin",
                "echo",
                json!({"after": true}),
                &perms(&["workspace.read"]),
            )
            .await
            .unwrap();
        assert_eq!(result["echo"]["after"], true);
        manager.shutdown_all().await;
    }

    fn spawned_pids(dir: &tempfile::TempDir) -> Vec<u32> {
        std::fs::read_to_string(dir.path().join("pids"))
            .map(|text| {
                text.lines()
                    .filter_map(|line| line.trim().parse().ok())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Every spawned generation's process is gone (no orphan
    /// left running outside the registry). Linux `/proc` check;
    /// other platforms have no pidfile assertion to make.
    async fn assert_no_live_spawned_pids(dir: &tempfile::TempDir) {
        #[cfg(target_os = "linux")]
        {
            for _ in 0..40 {
                if spawned_pids(dir)
                    .iter()
                    .all(|pid| !std::path::Path::new(&format!("/proc/{pid}")).exists())
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            panic!(
                "spawned plugin pids still alive: {:?}",
                spawned_pids(dir)
                    .into_iter()
                    .filter(|pid| std::path::Path::new(&format!("/proc/{pid}")).exists())
                    .collect::<Vec<_>>()
            );
        }
        #[cfg(not(target_os = "linux"))]
        let _ = dir;
    }

    #[tokio::test]
    async fn concurrent_reloads_serialize_without_orphan() {
        // Two reloads racing: serialized per plugin, so the
        // second replaces the first's registration (restart
        // count advances twice, one live generation), instead
        // of both spawning and the loser running unregistered
        // past shutdown_all.
        let dir = write_plugin("pidfile", &["workspace.read"]);
        let manager = Arc::new(PluginManager::new(None, None));
        manager.start_plugin(dir.path(), None).await.unwrap();
        let reload = |manager: Arc<PluginManager>, path: PathBuf| async move {
            manager
                .replace_registration(&path, "test-plugin", None, None)
                .await
        };
        let (first, second) = tokio::join!(
            reload(manager.clone(), dir.path().to_path_buf()),
            reload(manager.clone(), dir.path().to_path_buf()),
        );
        first.unwrap();
        let info = second.unwrap();
        assert_eq!(info.status, PluginStatus::Running);
        assert_eq!(spawn_count(&dir), 3);
        assert_eq!(manager.list().await[0].restart_count, 2);
        // Gate pruned once the last reload released it.
        assert!(manager.registration_gates.lock().await.is_empty());
        manager.shutdown_all().await;
        assert_eq!(manager.list().await[0].status, PluginStatus::Stopped);
        assert_no_live_spawned_pids(&dir).await;
    }

    #[tokio::test]
    async fn gated_reload_refuses_moved_epoch_and_cancelled_gate() {
        // plugin.reload's commit guard: an epoch that moved
        // (eviction/attenuation) or a gate cancelled by the
        // handler aborting before the first claim refuses the
        // replace and leaves the running generation untouched;
        // a current guard reloads normally.
        let dir = write_plugin("echo", &["workspace.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        let epoch = Arc::new(AtomicU64::new(1));

        let stale = agents_core::CommitGuard::new(
            agents_core::CommitGate::new(),
            agents_core::AuthorityEpochSnapshot::capture(epoch.clone()),
        );
        epoch.fetch_add(1, Ordering::SeqCst);
        let err = manager
            .replace_registration_gated(dir.path(), "test-plugin", None, None, Some(stale))
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::PermissionDenied { .. }), "{err}");
        assert_eq!(spawn_count(&dir), 1, "stale-epoch reload spawned");
        assert_eq!(manager.list().await[0].status, PluginStatus::Running);
        assert_eq!(manager.list().await[0].restart_count, 0);

        let gate = agents_core::CommitGate::new();
        gate.cancel_if_pending();
        let cancelled = agents_core::CommitGuard::new(
            gate,
            agents_core::AuthorityEpochSnapshot::capture(epoch.clone()),
        );
        let err = manager
            .replace_registration_gated(dir.path(), "test-plugin", None, None, Some(cancelled))
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::PermissionDenied { .. }), "{err}");
        assert_eq!(spawn_count(&dir), 1, "cancelled-gate reload spawned");
        assert_eq!(manager.list().await[0].status, PluginStatus::Running);

        let current = agents_core::CommitGuard::new(
            agents_core::CommitGate::new(),
            agents_core::AuthorityEpochSnapshot::capture(epoch.clone()),
        );
        let info = manager
            .replace_registration_gated(dir.path(), "test-plugin", None, None, Some(current))
            .await
            .unwrap();
        assert_eq!(info.status, PluginStatus::Running);
        assert_eq!(spawn_count(&dir), 2);
        assert_eq!(info.restart_count, 1);
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn gated_reload_epoch_move_during_initialize_stops_new_generation() {
        // Authority ending while the replacement initializes:
        // the post-initialize claim refuses and the fresh
        // generation is stopped terminally instead of being
        // reported (and left running) under revoked authority.
        let dir = write_plugin("slow-init-pidfile", &["workspace.read"]);
        let manager = Arc::new(PluginManager::new(None, None));
        manager.start_plugin(dir.path(), None).await.unwrap();
        let epoch = Arc::new(AtomicU64::new(1));
        let guard = agents_core::CommitGuard::new(
            agents_core::CommitGate::new(),
            agents_core::AuthorityEpochSnapshot::capture(epoch.clone()),
        );
        let reload = {
            let manager = manager.clone();
            let path = dir.path().to_path_buf();
            tokio::spawn(async move {
                manager
                    .replace_registration_gated(&path, "test-plugin", None, None, Some(guard))
                    .await
            })
        };
        // Replacement spawned and inside its 0.8s slow-init
        // (spawn count is written before the init sleep).
        wait_for_spawn_count(&dir, 2).await;
        epoch.fetch_add(1, Ordering::SeqCst);
        let err = reload.await.unwrap().unwrap_err();
        assert!(matches!(err, PluginError::PermissionDenied { .. }), "{err}");
        assert_eq!(spawn_count(&dir), 2);
        assert_eq!(manager.list().await[0].status, PluginStatus::Stopped);
        assert_no_live_spawned_pids(&dir).await;
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn gated_restart_epoch_move_while_queued_leaves_old_generation() {
        // Authority ending while the restart queues on the
        // lifecycle lock: the claim after the queue refuses
        // before the old generation is touched, so it keeps
        // running (and answering) under its own generation;
        // a current guard then restarts normally.
        let dir = write_plugin("echo", &["workspace.read"]);
        let manager = Arc::new(PluginManager::new(None, None));
        manager.start_plugin(dir.path(), None).await.unwrap();
        let epoch = Arc::new(AtomicU64::new(1));
        let guard = agents_core::CommitGuard::new(
            agents_core::CommitGate::new(),
            agents_core::AuthorityEpochSnapshot::capture(epoch.clone()),
        );
        // Hold the lifecycle lock so the restart is queued
        // behind it when the epoch moves.
        let process = manager.get("test-plugin").await.unwrap();
        let lifecycle = process.lifecycle.lock().await;
        let restart = {
            let manager = manager.clone();
            tokio::spawn(async move { manager.restart_gated("test-plugin", Some(guard)).await })
        };
        wait_lifecycle_waiters(&process, 1).await;
        epoch.fetch_add(1, Ordering::SeqCst);
        drop(lifecycle);
        let err = restart.await.unwrap().unwrap_err();
        assert!(matches!(err, PluginError::PermissionDenied { .. }), "{err}");
        assert_eq!(spawn_count(&dir), 1, "stale-epoch restart spawned");
        assert_eq!(manager.list().await[0].status, PluginStatus::Running);
        assert_eq!(manager.list().await[0].restart_count, 0);
        manager
            .call_tool(
                "test-plugin",
                "echo",
                json!({}),
                &perms(&["workspace.read"]),
            )
            .await
            .unwrap();
        assert_eq!(spawn_count(&dir), 1, "old generation was replaced");

        let current = agents_core::CommitGuard::new(
            agents_core::CommitGate::new(),
            agents_core::AuthorityEpochSnapshot::capture(epoch.clone()),
        );
        let info = manager
            .restart_gated("test-plugin", Some(current))
            .await
            .unwrap();
        assert_eq!(info.status, PluginStatus::Running);
        assert_eq!(spawn_count(&dir), 2);
        assert_eq!(info.restart_count, 1);
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn gated_restart_epoch_move_during_initialize_stops_new_generation() {
        // Authority ending while the fresh generation
        // initializes: the post-initialize claim refuses and
        // the fresh generation is stopped terminally instead
        // of being reported (and left running) under revoked
        // authority; no auto-respawn revives it.
        let dir = write_plugin("slow-init-pidfile", &["workspace.read"]);
        let manager = Arc::new(PluginManager::new(None, None));
        manager.start_plugin(dir.path(), None).await.unwrap();
        let epoch = Arc::new(AtomicU64::new(1));
        let guard = agents_core::CommitGuard::new(
            agents_core::CommitGate::new(),
            agents_core::AuthorityEpochSnapshot::capture(epoch.clone()),
        );
        let restart = {
            let manager = manager.clone();
            tokio::spawn(async move { manager.restart_gated("test-plugin", Some(guard)).await })
        };
        wait_for_spawn_count(&dir, 2).await;
        epoch.fetch_add(1, Ordering::SeqCst);
        let err = restart.await.unwrap().unwrap_err();
        assert!(matches!(err, PluginError::PermissionDenied { .. }), "{err}");
        assert_eq!(spawn_count(&dir), 2);
        assert_eq!(manager.list().await[0].status, PluginStatus::Stopped);
        assert_no_live_spawned_pids(&dir).await;
        let err = manager
            .call_tool(
                "test-plugin",
                "echo",
                json!({}),
                &perms(&["workspace.read"]),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::NotRunning { .. }), "{err}");
        assert_eq!(spawn_count(&dir), 2, "terminal stop auto-respawned");
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn gated_stop_cancel_or_epoch_move_while_queued_leaves_generation_untouched() {
        // Authority ending while the stop queues on the
        // lifecycle lock — handler abort (gate cancelled) or
        // eviction/attenuation (epoch moved) — refuses at the
        // claim after the queue, before exposures are cleared
        // or the generation is stopped: it keeps running (not
        // terminal, same generation, live child, answering)
        // instead of stopping under revoked authority. A
        // current guard then stops it normally.
        let dir = write_plugin("pidfile", &["workspace.read"]);
        let manager = Arc::new(PluginManager::new(None, None));
        manager.start_plugin(dir.path(), None).await.unwrap();
        manager.lock_exposures().insert(
            "exp-stop".to_string(),
            TunnelExposure {
                plugin_id: "test-plugin".to_string(),
                provider_id: "edge".to_string(),
                live: true,
                closing: None,
            },
        );
        let process = manager.get("test-plugin").await.unwrap();
        let generation = process.generation.load(Ordering::SeqCst);
        let running_generation = process.running_generation.load(Ordering::SeqCst);
        assert_ne!(running_generation, 0);
        let epoch = Arc::new(AtomicU64::new(1));
        for cancel in [true, false] {
            let gate = agents_core::CommitGate::new();
            let guard = agents_core::CommitGuard::new(
                gate.clone(),
                agents_core::AuthorityEpochSnapshot::capture(epoch.clone()),
            );
            // Hold the lifecycle lock so the stop is queued
            // behind it when the authority ends.
            let lifecycle = process.lifecycle.lock().await;
            let stop = {
                let manager = manager.clone();
                tokio::spawn(async move { manager.stop_gated("test-plugin", Some(guard)).await })
            };
            wait_lifecycle_waiters(&process, 1).await;
            assert!(
                !process.terminal.load(Ordering::SeqCst),
                "queued stop marked terminal before its claim"
            );
            if cancel {
                gate.cancel_if_pending();
            } else {
                epoch.fetch_add(1, Ordering::SeqCst);
            }
            drop(lifecycle);
            let err = stop.await.unwrap().unwrap_err();
            assert!(matches!(err, PluginError::PermissionDenied { .. }), "{err}");
            assert!(
                !process.terminal.load(Ordering::SeqCst),
                "refused stop left the generation terminal"
            );
            assert_eq!(process.generation.load(Ordering::SeqCst), generation);
            assert_eq!(
                process.running_generation.load(Ordering::SeqCst),
                running_generation
            );
            assert!(
                manager.lock_exposures().contains_key("exp-stop"),
                "refused stop cleared exposures"
            );
            {
                let inner = process.inner.lock().await;
                assert_eq!(inner.status, PluginStatus::Running);
                assert!(inner.child.is_some(), "refused stop took the child");
                assert!(inner.pid.is_some(), "refused stop cleared the pid");
            }
            assert_eq!(manager.list().await[0].status, PluginStatus::Running);
            assert_eq!(spawn_count(&dir), 1, "refused stop respawned");
            manager
                .call_tool(
                    "test-plugin",
                    "echo",
                    json!({}),
                    &perms(&["workspace.read"]),
                )
                .await
                .unwrap();
        }

        let current = agents_core::CommitGuard::new(
            agents_core::CommitGate::new(),
            agents_core::AuthorityEpochSnapshot::capture(epoch.clone()),
        );
        let info = manager
            .stop_gated("test-plugin", Some(current))
            .await
            .unwrap();
        assert_eq!(info.status, PluginStatus::Stopped);
        assert!(process.terminal.load(Ordering::SeqCst));
        assert!(manager.lock_exposures().is_empty());
        assert_no_live_spawned_pids(&dir).await;
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn gated_stop_cancel_or_epoch_move_after_claim_completes_terminal_stop() {
        // The stranded window: the claimed stop stores
        // `terminal` and then awaits the `inner` lock, with
        // the generation still `Running` and its child live.
        // A handler abort (gate cancel) or epoch move landing
        // there must not strand that state — the detached
        // gated unit (spawned here as the daemon spawns it)
        // runs the stop to completion once `inner` frees:
        // fully stopped, child reaped, no auto-respawn, never
        // left terminal + `Running`.
        for cancel in [true, false] {
            let dir = write_plugin("pidfile", &["workspace.read"]);
            let manager = Arc::new(PluginManager::new(None, None));
            manager.start_plugin(dir.path(), None).await.unwrap();
            let process = manager.get("test-plugin").await.unwrap();
            let epoch = Arc::new(AtomicU64::new(1));
            let gate = agents_core::CommitGate::new();
            let guard = agents_core::CommitGuard::new(
                gate.clone(),
                agents_core::AuthorityEpochSnapshot::capture(epoch.clone()),
            );
            // Hold `inner` so the claimed stop parks between
            // the terminal store and taking the child out.
            let inner = process.inner.lock().await;
            assert_eq!(inner.status, PluginStatus::Running);
            assert!(inner.child.is_some());
            let stop = {
                let manager = manager.clone();
                tokio::spawn(async move { manager.stop_gated("test-plugin", Some(guard)).await })
            };
            // `terminal` is stored only after the claim (and
            // the exposure clear), so observing it proves the
            // stop claimed and is parked on `inner`.
            let deadline = Instant::now() + Duration::from_secs(5);
            while !process.terminal.load(Ordering::SeqCst) {
                assert!(
                    Instant::now() < deadline,
                    "claimed stop never reached the terminal store"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(inner.status, PluginStatus::Running);
            assert!(inner.child.is_some(), "parked stop lost its child");
            if cancel {
                gate.cancel_if_pending();
            } else {
                epoch.fetch_add(1, Ordering::SeqCst);
            }
            drop(inner);
            let info = stop.await.unwrap().unwrap();
            assert_eq!(info.status, PluginStatus::Stopped);
            assert!(process.terminal.load(Ordering::SeqCst));
            assert_eq!(process.running_generation.load(Ordering::SeqCst), 0);
            {
                let inner = process.inner.lock().await;
                assert_eq!(inner.status, PluginStatus::Stopped);
                assert!(inner.child.is_none(), "completed stop left a child");
                assert!(inner.pid.is_none(), "completed stop left a pid");
            }
            assert_eq!(manager.list().await[0].status, PluginStatus::Stopped);
            assert_eq!(spawn_count(&dir), 1);
            assert_no_live_spawned_pids(&dir).await;
            let err = manager
                .call_tool(
                    "test-plugin",
                    "echo",
                    json!({}),
                    &perms(&["workspace.read"]),
                )
                .await
                .unwrap_err();
            assert!(matches!(err, PluginError::NotRunning { .. }), "{err}");
            assert_eq!(spawn_count(&dir), 1, "terminal stop auto-respawned");
            manager.shutdown_all().await;
        }
    }

    #[test]
    fn stop_during_start_settings_seed_queues_and_stops_spawned_generation() {
        // Start race: `start_plugin_expected` registered the
        // process, then seeded settings, and only then took
        // the lifecycle lock. A stop landing during seeding
        // acquired the free lock, stopped the unspawned
        // process terminally, and returned — and the start
        // spawned anyway, leaving the plugin terminal yet
        // `Running`. The start now holds the lifecycle lock
        // from before registration, so the stop queues behind
        // seeding/spawn and stops the spawned generation.
        //
        // Deterministic seeding window: a one-thread blocking
        // pool occupied by a blocker, so the seed's
        // `spawn_blocking` write queues behind it while the
        // registration is already visible.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let home = tempfile::tempdir().unwrap();
            let dir = write_plugin("echo", &["workspace.read"]);
            let manager = Arc::new(PluginManager::new(None, Some(home.path().to_path_buf())));
            let blocker_started = Arc::new(AtomicBool::new(false));
            let blocker_release = Arc::new(AtomicBool::new(false));
            let blocker = {
                let started = blocker_started.clone();
                let release = blocker_release.clone();
                tokio::task::spawn_blocking(move || {
                    started.store(true, Ordering::SeqCst);
                    while !release.load(Ordering::SeqCst) {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                })
            };
            // RAII release: any panic below (a deadline, an
            // assert) must free the occupied blocking thread
            // instead of wedging runtime shutdown on it.
            struct ReleaseBlockerOnDrop(Arc<AtomicBool>);
            impl Drop for ReleaseBlockerOnDrop {
                fn drop(&mut self) {
                    self.0.store(true, Ordering::SeqCst);
                }
            }
            let _release_blocker = ReleaseBlockerOnDrop(blocker_release.clone());
            wait_until("blocking-pool blocker starting", || {
                blocker_started.load(Ordering::SeqCst)
            })
            .await;
            let start = {
                let manager = manager.clone();
                let path = dir.path().to_path_buf();
                tokio::spawn(async move {
                    manager
                        .start_plugin_with_settings(&path, None, Some(json!({"theme": "dark"})))
                        .await
                })
            };
            // Registration visible, seeding still queued on
            // the occupied blocking pool. Bounded: a start
            // that never registers fails here instead of
            // polling forever.
            let registration_deadline = Instant::now() + Duration::from_secs(10);
            let process = loop {
                if let Ok(process) = manager.get("test-plugin").await {
                    break process;
                }
                assert!(
                    Instant::now() < registration_deadline,
                    "start never registered the plugin"
                );
                tokio::time::sleep(Duration::from_millis(1)).await;
            };
            let stop = {
                let manager = manager.clone();
                tokio::spawn(async move { manager.stop("test-plugin").await })
            };
            // The stop must queue on the lifecycle lock
            // during seeding, not complete against the
            // unspawned process: wait until it is provably
            // queued (or, on regression, finished — the
            // capture below then fails the assert instead of
            // this wait hanging). Capture, then release the
            // blocker before asserting, so a regression
            // fails the test instead of wedging runtime
            // shutdown on the occupied blocking thread.
            wait_until("stop queueing on the lifecycle lock", || {
                process.lifecycle_waiters.load(Ordering::SeqCst) >= 1 || stop.is_finished()
            })
            .await;
            let stop_finished_during_seed = stop.is_finished();
            let terminal_during_seed = process.terminal.load(Ordering::SeqCst);
            blocker_release.store(true, Ordering::SeqCst);
            within("blocking-pool blocker", blocker).await.unwrap();
            let info = within("start during seeding", start)
                .await
                .unwrap()
                .unwrap();
            assert!(
                !stop_finished_during_seed,
                "stop completed during start seeding (terminal yet about to spawn)"
            );
            assert!(!terminal_during_seed);
            assert_eq!(info.status, PluginStatus::Running);
            let info = within("queued stop", stop).await.unwrap().unwrap();
            assert_eq!(info.status, PluginStatus::Stopped);
            assert!(process.terminal.load(Ordering::SeqCst));
            assert_eq!(manager.list().await[0].status, PluginStatus::Stopped);
            assert_eq!(spawn_count(&dir), 1);
            assert_no_live_spawned_pids(&dir).await;
            within("shutdown_all", manager.shutdown_all()).await;
        });
    }

    fn plant_exposure(manager: &PluginManager, exposure_id: &str, plugin_id: &str) {
        manager.lock_exposures().insert(
            exposure_id.to_string(),
            TunnelExposure {
                plugin_id: plugin_id.to_string(),
                provider_id: "edge".to_string(),
                live: true,
                closing: None,
            },
        );
    }

    #[tokio::test]
    async fn stop_queued_before_reload_stops_current_registration() {
        // Stop captures the old registration and queues on its
        // lifecycle lock behind a reload. The reload replaces
        // the registration and spawns a fresh generation; the
        // stop must then re-resolve and stop the current
        // registration, not clear its exposures, stop the
        // stale incarnation, and report `Stopped` while the
        // current generation keeps running.
        let dir = write_plugin("pidfile", &["workspace.read"]);
        let manager = Arc::new(PluginManager::new(None, None));
        manager.start_plugin(dir.path(), None).await.unwrap();
        let old = manager.get("test-plugin").await.unwrap();
        plant_exposure(&manager, "exp-stale", "test-plugin");
        plant_exposure(&manager, "exp-other", "other-plugin");
        // Hold the old lifecycle lock so the reload queues on
        // it first and the stop queues behind the reload,
        // having already captured the old registration.
        let lifecycle = old.lifecycle.lock().await;
        let reload = {
            let manager = manager.clone();
            let path = dir.path().to_path_buf();
            tokio::spawn(async move {
                manager
                    .replace_registration(&path, "test-plugin", None, None)
                    .await
            })
        };
        wait_lifecycle_waiters(&old, 1).await;
        let stop = {
            let manager = manager.clone();
            tokio::spawn(async move { manager.stop("test-plugin").await })
        };
        // Queued behind the reload on the old lifecycle lock.
        wait_lifecycle_waiters(&old, 2).await;
        drop(lifecycle);

        let info = reload.await.unwrap().unwrap();
        assert_eq!(info.status, PluginStatus::Running);
        assert_eq!(info.restart_count, 1);
        assert_eq!(spawn_count(&dir), 2);
        let current = manager.get("test-plugin").await.unwrap();
        assert!(
            !Arc::ptr_eq(&old, &current),
            "reload kept the old registration"
        );

        let info = stop.await.unwrap().unwrap();
        assert_eq!(info.status, PluginStatus::Stopped);
        assert_eq!(manager.list().await[0].status, PluginStatus::Stopped);
        assert!(current.terminal.load(Ordering::SeqCst));
        {
            let inner = current.inner.lock().await;
            assert_eq!(inner.status, PluginStatus::Stopped);
            assert!(inner.child.is_none(), "stop left the current child running");
            assert!(inner.pid.is_none(), "stop left the current pid");
        }
        {
            let inner = old.inner.lock().await;
            assert_eq!(inner.status, PluginStatus::Stopped);
            assert!(inner.child.is_none(), "old incarnation respawned");
        }
        assert_eq!(spawn_count(&dir), 2, "stop respawned a generation");
        // The current generation's exposures died with its
        // stop; another plugin's exposure is intact.
        assert!(!manager.lock_exposures().contains_key("exp-stale"));
        assert!(
            manager.lock_exposures().contains_key("exp-other"),
            "stop cleared another plugin's exposure"
        );
        assert_no_live_spawned_pids(&dir).await;
        let err = manager
            .call_tool(
                "test-plugin",
                "echo",
                json!({}),
                &perms(&["workspace.read"]),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::NotRunning { .. }), "{err}");
        assert_eq!(spawn_count(&dir), 2, "terminal stop auto-respawned");
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn restart_queued_before_reload_restarts_current_registration() {
        // Restart captures the old registration and queues on
        // its lifecycle lock behind a reload. The reload
        // replaces the registration and spawns a fresh
        // generation; the restart must then re-resolve and
        // restart the current registration, not respawn the
        // stale incarnation as an unregistered orphan running
        // in parallel with it.
        let dir = write_plugin("pidfile", &["workspace.read"]);
        let manager = Arc::new(PluginManager::new(None, None));
        manager.start_plugin(dir.path(), None).await.unwrap();
        let old = manager.get("test-plugin").await.unwrap();
        plant_exposure(&manager, "exp-stale", "test-plugin");
        plant_exposure(&manager, "exp-other", "other-plugin");
        let lifecycle = old.lifecycle.lock().await;
        let reload = {
            let manager = manager.clone();
            let path = dir.path().to_path_buf();
            tokio::spawn(async move {
                manager
                    .replace_registration(&path, "test-plugin", None, None)
                    .await
            })
        };
        wait_lifecycle_waiters(&old, 1).await;
        let restart = {
            let manager = manager.clone();
            tokio::spawn(async move { manager.restart("test-plugin").await })
        };
        // Queued behind the reload on the old lifecycle lock.
        wait_lifecycle_waiters(&old, 2).await;
        drop(lifecycle);

        let info = reload.await.unwrap().unwrap();
        assert_eq!(info.status, PluginStatus::Running);
        assert_eq!(info.restart_count, 1);
        let current = manager.get("test-plugin").await.unwrap();
        assert!(
            !Arc::ptr_eq(&old, &current),
            "reload kept the old registration"
        );

        let info = restart.await.unwrap().unwrap();
        assert_eq!(info.status, PluginStatus::Running);
        assert_eq!(info.restart_count, 2);
        assert_eq!(spawn_count(&dir), 3);
        assert_eq!(manager.list().await[0].status, PluginStatus::Running);
        assert!(Arc::ptr_eq(
            &current,
            &manager.get("test-plugin").await.unwrap()
        ));
        {
            let inner = old.inner.lock().await;
            assert_eq!(inner.status, PluginStatus::Stopped);
            assert!(
                inner.child.is_none(),
                "restart respawned the stale incarnation"
            );
            assert!(inner.pid.is_none(), "restart left a stale pid");
        }
        assert!(old.terminal.load(Ordering::SeqCst));
        let current_pid = {
            let inner = current.inner.lock().await;
            assert_eq!(inner.status, PluginStatus::Running);
            assert!(inner.child.is_some(), "current generation has no child");
            inner.pid.expect("current generation pid")
        };
        // Exactly one spawned generation is alive: the
        // current registration's, with no orphan beside it.
        #[cfg(target_os = "linux")]
        assert_eq!(
            spawned_pids(&dir)
                .into_iter()
                .filter(|pid| std::path::Path::new(&format!("/proc/{pid}")).exists())
                .collect::<Vec<_>>(),
            vec![current_pid],
            "a stale generation is running beside the current one"
        );
        #[cfg(not(target_os = "linux"))]
        let _ = current_pid;
        // Generation changes cleared the plugin's own
        // exposure; another plugin's exposure is intact.
        assert!(!manager.lock_exposures().contains_key("exp-stale"));
        assert!(
            manager.lock_exposures().contains_key("exp-other"),
            "restart cleared another plugin's exposure"
        );
        manager
            .call_tool(
                "test-plugin",
                "echo",
                json!({}),
                &perms(&["workspace.read"]),
            )
            .await
            .unwrap();
        assert_eq!(spawn_count(&dir), 3, "call respawned a generation");
        manager.shutdown_all().await;
        assert_no_live_spawned_pids(&dir).await;
    }

    #[tokio::test]
    async fn stop_registration_changing_past_bound_fails_with_retry_error() {
        // Assembled fake registrations replace the id on every
        // stop attempt: the stop re-resolves a bounded number
        // of times, then fails with a clear retry error
        // instead of acting on a stale incarnation. No fake is
        // stopped and the planted exposure stays intact.
        let manager = Arc::new(PluginManager::new(None, None));
        plant_exposure(&manager, "exp-planted", "test-plugin");
        let mut fakes = Vec::new();
        for _ in 0..=MAX_LIFECYCLE_REGISTRATION_ATTEMPTS {
            fakes.push(test_process());
        }
        let mut lifecycle_guards = Vec::new();
        for fake in &fakes {
            lifecycle_guards.push(fake.lifecycle.lock().await);
        }
        manager
            .plugins
            .lock()
            .await
            .insert("test-plugin".to_string(), fakes[0].clone());
        let stop = {
            let manager = manager.clone();
            tokio::spawn(async move { manager.stop("test-plugin").await })
        };
        // Each release lets the stop acquire that fake's
        // lifecycle lock after the registry has already moved
        // to the next fake, so every attempt rechecks stale.
        for (index, guard) in lifecycle_guards.into_iter().enumerate() {
            // The stop has captured this fake and is queued
            // on its lifecycle lock; only then move the
            // registry so its recheck reads stale. The last
            // fake is never queued on: the bounded attempts
            // are exhausted by then and the stop has already
            // failed with the retry error.
            if index + 1 < fakes.len() {
                wait_lifecycle_waiters(&fakes[index], 1).await;
            }
            if index + 1 < fakes.len() {
                manager
                    .plugins
                    .lock()
                    .await
                    .insert("test-plugin".to_string(), fakes[index + 1].clone());
            }
            drop(guard);
        }
        let err = stop.await.unwrap().unwrap_err();
        assert!(
            matches!(&err, PluginError::Manifest(message) if message.contains("retry the stop")),
            "{err}"
        );
        assert!(
            fakes
                .iter()
                .all(|fake| !fake.terminal.load(Ordering::SeqCst)),
            "bounded stop acted on a stale registration"
        );
        assert!(
            manager.lock_exposures().contains_key("exp-planted"),
            "bounded stop cleared exposures"
        );
    }

    #[tokio::test]
    async fn reload_racing_shutdown_all_does_not_resurrect() {
        // Reload's new generation is still initializing (0.8s)
        // when shutdown_all begins: the reload loses, the
        // registration ends stopped, and no generation is left
        // running outside the shutdown snapshot.
        let dir = write_plugin("slow-init-pidfile", &["workspace.read"]);
        let manager = Arc::new(PluginManager::new(None, None));
        manager.start_plugin(dir.path(), None).await.unwrap();
        let reload = {
            let manager = manager.clone();
            let path = dir.path().to_path_buf();
            tokio::spawn(async move {
                manager
                    .replace_registration(&path, "test-plugin", None, None)
                    .await
            })
        };
        // Old generation stopped, replacement spawned and
        // inside its 0.8s slow-init (spawn count is written
        // before the init sleep).
        wait_for_spawn_count(&dir, 2).await;
        manager.shutdown_all().await;
        let err = reload.await.unwrap().unwrap_err();
        assert!(matches!(err, PluginError::NotRunning { .. }), "{err}");
        assert_eq!(spawn_count(&dir), 2);
        assert_eq!(manager.list().await.len(), 1);
        assert_eq!(manager.list().await[0].status, PluginStatus::Stopped);
        assert_no_live_spawned_pids(&dir).await;
        // Nothing auto-respawns afterwards; an explicit reload
        // after the shutdown revives the plugin.
        let err = manager
            .call_tool(
                "test-plugin",
                "echo",
                json!({}),
                &perms(&["workspace.read"]),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::NotRunning { .. }), "{err}");
        assert_eq!(spawn_count(&dir), 2);
        let info = manager
            .replace_registration(dir.path(), "test-plugin", None, None)
            .await
            .unwrap();
        assert_eq!(info.status, PluginStatus::Running);
        manager.shutdown_all().await;
        assert_no_live_spawned_pids(&dir).await;
    }

    #[tokio::test]
    async fn shutdown_does_not_resurrect_via_auto_restart_or_racing_restart() {
        // Auto-restart after shutdown_all: refused, no respawn.
        let dir = write_plugin("crash-once", &["workspace.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        let _ = manager
            .call_tool(
                "test-plugin",
                "echo",
                json!({}),
                &perms(&["workspace.read"]),
            )
            .await
            .unwrap_err();
        manager.shutdown_all().await;
        let err = manager
            .call_tool(
                "test-plugin",
                "echo",
                json!({}),
                &perms(&["workspace.read"]),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::NotRunning { .. }), "{err}");
        assert_eq!(spawn_count(&dir), 1);
        assert_eq!(manager.list().await[0].status, PluginStatus::Stopped);

        // Restart issued while shutdown is in progress loses.
        let dir = write_plugin("ignore-shutdown", &["workspace.read"]);
        let manager = Arc::new(PluginManager::new(None, None));
        manager.start_plugin(dir.path(), None).await.unwrap();
        let shutdown = {
            let manager = manager.clone();
            tokio::spawn(async move { manager.shutdown_all().await })
        };
        tokio::time::sleep(Duration::from_millis(200)).await;
        let err = manager.restart("test-plugin").await.unwrap_err();
        assert!(matches!(err, PluginError::NotRunning { .. }), "{err}");
        shutdown.await.unwrap();
        assert_eq!(manager.list().await[0].status, PluginStatus::Stopped);
        assert_eq!(spawn_count(&dir), 1);

        // Restart racing shutdown from the other side: either
        // order ends stopped, and nothing respawns afterwards.
        let dir = write_plugin("echo", &["workspace.read"]);
        let manager = Arc::new(PluginManager::new(None, None));
        manager.start_plugin(dir.path(), None).await.unwrap();
        let restart = {
            let manager = manager.clone();
            tokio::spawn(async move { manager.restart("test-plugin").await })
        };
        manager.shutdown_all().await;
        let _ = restart.await.unwrap();
        assert_eq!(manager.list().await[0].status, PluginStatus::Stopped);
        let spawns = spawn_count(&dir);
        let _ = manager
            .call_tool(
                "test-plugin",
                "echo",
                json!({}),
                &perms(&["workspace.read"]),
            )
            .await
            .unwrap_err();
        assert_eq!(spawn_count(&dir), spawns);
    }

    #[tokio::test]
    async fn unauthorized_or_unknown_call_does_not_respawn_crashed_plugin() {
        let dir = write_plugin("crash-once", &["workspace.read"]);
        let manager = PluginManager::new(None, None);
        manager.start_plugin(dir.path(), None).await.unwrap();
        let _ = manager
            .call_tool(
                "test-plugin",
                "echo",
                json!({}),
                &perms(&["workspace.read"]),
            )
            .await
            .unwrap_err();
        // Caller without the tool's permission: denied against
        // the last-known declarations, plugin stays crashed.
        let err = manager
            .call_tool("test-plugin", "echo", json!({}), &perms(&[]))
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::PermissionDenied { .. }), "{err}");
        assert_eq!(spawn_count(&dir), 1);
        // Unknown tool: likewise no respawn.
        let err = manager
            .call_tool(
                "test-plugin",
                "nope",
                json!({}),
                &perms(&["workspace.read"]),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, PluginError::Rpc { code: -32601, .. }),
            "{err}"
        );
        assert_eq!(spawn_count(&dir), 1);
        // Authorized call respawns exactly once.
        manager
            .call_tool(
                "test-plugin",
                "echo",
                json!({}),
                &perms(&["workspace.read"]),
            )
            .await
            .unwrap();
        assert_eq!(spawn_count(&dir), 2);
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn auto_restart_budget_and_backoff_fail_fast() {
        // Backoff: second respawn inside the gap is refused.
        let dir = write_plugin("crash", &["workspace.read"]);
        let mut manager = PluginManager::new(None, None);
        manager.restart_backoff_base = Duration::from_millis(500);
        manager.start_plugin(dir.path(), None).await.unwrap();
        let _ = manager
            .call_tool(
                "test-plugin",
                "echo",
                json!({}),
                &perms(&["workspace.read"]),
            )
            .await
            .unwrap_err();
        let _ = manager
            .call_tool(
                "test-plugin",
                "echo",
                json!({}),
                &perms(&["workspace.read"]),
            )
            .await
            .unwrap_err();
        assert_eq!(spawn_count(&dir), 2);
        let err = manager
            .call_tool(
                "test-plugin",
                "echo",
                json!({}),
                &perms(&["workspace.read"]),
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("backoff"), "{err}");
        assert_eq!(spawn_count(&dir), 2);
        manager.shutdown_all().await;

        // Budget: past the cap, calls fail without spawning;
        // explicit restart resets it.
        let dir = write_plugin("crash", &["workspace.read"]);
        let mut manager = PluginManager::new(None, None);
        manager.auto_restart_budget = 2;
        manager.restart_backoff_base = Duration::from_millis(1);
        manager.restart_backoff_cap = Duration::from_millis(1);
        manager.start_plugin(dir.path(), None).await.unwrap();
        for _ in 0..3 {
            let _ = manager
                .call_tool(
                    "test-plugin",
                    "echo",
                    json!({}),
                    &perms(&["workspace.read"]),
                )
                .await
                .unwrap_err();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(spawn_count(&dir), 3);
        let err = manager
            .call_tool(
                "test-plugin",
                "echo",
                json!({}),
                &perms(&["workspace.read"]),
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("budget"), "{err}");
        assert_eq!(spawn_count(&dir), 3);
        assert_eq!(manager.list().await[0].restart_count, 2);
        let info = manager.restart("test-plugin").await.unwrap();
        assert_eq!(info.status, PluginStatus::Running);
        assert_eq!(spawn_count(&dir), 4);
        manager.shutdown_all().await;
    }

    #[tokio::test]
    async fn respawn_does_not_advertise_stale_declarations_during_initialize() {
        let dir = write_plugin("slow-init-v2", &["workspace.read"]);
        let manager = Arc::new(PluginManager::new(None, None));
        let info = manager.start_plugin(dir.path(), None).await.unwrap();
        assert!(info.tools.iter().any(|t| t.name == "echo"));
        let restart = {
            let manager = manager.clone();
            tokio::spawn(async move { manager.restart("test-plugin").await })
        };
        // Second initialize sleeps 0.8s (spawn count is
        // written before the init sleep); mid-restart the
        // plugin must not advertise the old generation's
        // tools or report Running.
        wait_for_spawn_count(&dir, 2).await;
        let info = &manager.list().await[0];
        assert_ne!(info.status, PluginStatus::Running, "{info:?}");
        assert!(info.tools.is_empty(), "stale tools: {:?}", info.tools);
        let info = restart.await.unwrap().unwrap();
        assert_eq!(info.status, PluginStatus::Running);
        assert!(info.tools.iter().any(|t| t.name == "echo2"));
        assert!(!info.tools.iter().any(|t| t.name == "echo"));
        manager.shutdown_all().await;
    }

    #[cfg(unix)]
    #[test]
    fn git_install_rejects_config_redirect_and_symlink_subdir() {
        fn git(dir: &Path, args: &[&str]) {
            let status = std::process::Command::new("git")
                .arg("-C")
                .arg(dir)
                .args(args)
                .env("GIT_AUTHOR_NAME", "Test")
                .env("GIT_AUTHOR_EMAIL", "test@example.invalid")
                .env("GIT_COMMITTER_NAME", "Test")
                .env("GIT_COMMITTER_EMAIL", "test@example.invalid")
                .status()
                .unwrap();
            assert!(status.success(), "git {args:?}");
        }
        let repo = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(
            outside.path().join(MANIFEST_FILENAME),
            json!({
                "id": "test-plugin", "command": ["python3", "plugin.py"]
            })
            .to_string(),
        )
        .unwrap();
        std::os::unix::fs::symlink(outside.path(), repo.path().join("linked")).unwrap();
        std::fs::write(
            repo.path().join(MANIFEST_FILENAME),
            json!({
                "id": "test-plugin", "command": ["python3", "plugin.py"]
            })
            .to_string(),
        )
        .unwrap();
        git(repo.path(), &["init", "--quiet", "-b", "main"]);
        git(repo.path(), &["add", "."]);
        git(repo.path(), &["commit", "--quiet", "-m", "v1"]);
        let home = tempfile::tempdir().unwrap();
        let entry: agents_core::PluginSourceConfig = serde_json::from_value(json!({
            "source": "git", "url": repo.path().display().to_string(),
            "subdir": "linked", "enabled": true
        }))
        .unwrap();
        let err = resolve_plugin_source(home.path(), "test-plugin", &entry).unwrap_err();
        assert!(err.to_string().contains("outside the checkout"), "{err}");
        // Redirect keys are refused by predicate (integration via a
        // real .git/config is environment-dependent: some git
        // wrappers strip such keys before any reader sees them).
        for key in [
            "url.https://evil.example/.insteadOf",
            "url.https://evil.example/.pushInsteadOf",
            "core.sshCommand",
            "core.gitProxy",
            "credential.helper",
            "include.path",
            "includeIf.gitdir:/tmp/.path",
            // Subsection forms execute the same way; the
            // subsection may itself contain dots.
            "credential.https://evil.example.helper",
            "credential.example.com.helper",
            "filter.lfs.clean",
            "filter.lfs.smudge",
            "filter.my.filter.process",
            "merge.mine.driver",
            "diff.mine.textconv",
            "diff.my.diff.command",
            "FILTER.LFS.CLEAN",
            "Credential.Example.Helper",
            "extensions.worktreeConfig",
            "remote.origin.uploadPack",
            "remote.evil.receivePack",
            "remote.origin.proxy",
            // Fetch-shape and partial-clone keys (the canonical
            // clone `fetch` value is value-checked separately
            // below; by name it is denied).
            "remote.origin.fetch",
            "remote.evil.fetch",
            "remote.origin.mirror",
            "remote.origin.prune",
            "remote.origin.tagOpt",
            "remote.origin.promisor",
            "remote.origin.partialCloneFilter",
            "extensions.partialClone",
            "submodule.mine.fetchRecurseSubmodules",
            "submodule.my.sub.fetchRecurseSubmodules",
            "http.sslVerify",
            "http.https://evil.example.sslVerify",
            "http.proxy",
            "http.https://evil.example.extraHeader",
            "http.cookieFile",
            "https.sslCAInfo",
            "https.https://evil.example.cookieFile",
            "http.sslCert",
            "http.sslKey",
            "http.sslCAPath",
            "http.followRedirects",
            "https.sslCert",
            "https.sslKey",
            "https.sslCAPath",
            "https.followRedirects",
            "http.https://evil.example.sslCert",
            "http.https://evil.example.sslKey",
            "https.https://evil.example.sslCAPath",
            "https.https://evil.example.followRedirects",
            "http.sslCRLFile",
            "https.sslCRLFile",
            "http.pinnedPubkey",
            "https.pinnedPubkey",
            "http.https://evil.example.sslCRLFile",
            "https.https://evil.example.pinnedPubkey",
            // proxySSL* family, bare and per-URL.
            "http.proxySSLCert",
            "http.proxySSLKey",
            "http.proxySSLCertPasswordProtected",
            "http.proxySSLCainfo",
            "http.proxySSLCAPath",
            "http.proxySSLVerify",
            "https.proxySSLVerify",
            "http.https://evil.example.proxySSLCert",
            "https.https://evil.example.proxySSLVerify",
            "core.worktree",
            "fetch.recurseSubmodules",
            "submodule.recurse",
            "protocol.ext.allow",
            "protocol.allow",
            "fetch.fsck.skipList",
            "fetch.fsck.objects",
        ] {
            assert!(is_local_git_config_redirect_key(key), "{key}");
        }
        for key in [
            "remote.origin.url",
            "core.bare",
            "branch.main.remote",
            "credential.username",
            "credential.https://example.com.username",
            "filter.lfs.required",
            "merge.mine.name",
            "diff.mine.binary",
            // Empty subsection is not a subsection form.
            "filter..clean",
            "merge..driver",
            "protocol.version",
            // proxyssl as a non-final segment is not a key git
            // reads for the proxy.
            "http.proxysslverify.evil",
            "http.evilproxysslverify",
            "submodule.mine.url",
            "submodule.mine.update",
            "extensions.objectFormat",
            "fetch.prune",
            "core.repositoryformatversion",
        ] {
            assert!(!is_local_git_config_redirect_key(key), "{key}");
        }
        // Only the exact refspec a plain clone writes is kept;
        // anything else (no force flag, a remapped target, a
        // single branch, another remote's namespace) refuses.
        // The existing-checkout update above exercises the
        // canonical value end to end through a real clone.
        assert!(is_canonical_remote_fetch(
            "remote.origin.fetch",
            "+refs/heads/*:refs/remotes/origin/*"
        ));
        assert!(is_canonical_remote_fetch(
            "Remote.origin.Fetch",
            "+refs/heads/*:refs/remotes/origin/*"
        ));
        assert!(is_canonical_remote_fetch(
            "remote.my.remote.fetch",
            "+refs/heads/*:refs/remotes/my.remote/*"
        ));
        for (key, value) in [
            ("remote.origin.fetch", "refs/heads/*:refs/remotes/origin/*"),
            (
                "remote.origin.fetch",
                "+refs/heads/*:refs/remotes/origin/HEAD",
            ),
            (
                "remote.origin.fetch",
                "+refs/heads/main:refs/remotes/origin/main",
            ),
            ("remote.origin.fetch", "+refs/*:refs/remotes/origin/*"),
            ("remote.origin.fetch", "+refs/heads/*:refs/remotes/evil/*"),
            ("remote.Origin.fetch", "+refs/heads/*:refs/remotes/origin/*"),
            ("remote..fetch", "+refs/heads/*:refs/remotes//*"),
            ("remote.origin.url", "+refs/heads/*:refs/remotes/origin/*"),
            ("remote.origin.fetch", ""),
        ] {
            assert!(!is_canonical_remote_fetch(key, value), "{key}={value}");
        }
    }

    #[test]
    fn git_stderr_detail_redacts_and_bounds() {
        let detail = git_stderr_detail(
            "cloning into 'x'...\nfatal: unable to access \
             'https://user:pw123@example.invalid/r.git/': denied token=abc123secret",
        );
        assert!(!detail.contains("pw123"), "{detail}");
        assert!(!detail.contains("abc123secret"), "{detail}");
        assert!(detail.contains("[redacted]"), "{detail}");
        // One arbitrarily long line is bounded.
        let long = format!("fatal: {}", "x".repeat(100_000));
        let detail = git_stderr_detail(&long);
        assert!(detail.len() <= 512, "unbounded: {}", detail.len());
        assert_eq!(git_stderr_detail(""), "git failed");
        assert_eq!(git_stderr_detail("  \n"), "git failed");
    }

    #[test]
    fn run_git_fails_on_truncated_stdout() {
        // A successful git whose stdout exceeds the bounded cap
        // must error, never return the partial text as complete.
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().to_string_lossy().into_owned();
        run_git("p", &["-C", &repo, "init", "-b", "main"], None).unwrap();
        std::fs::write(dir.path().join("big"), vec![b'x'; 9 * 1024 * 1024]).unwrap();
        run_git("p", &["-C", &repo, "add", "big"], None).unwrap();
        let err = run_git("p", &["-C", &repo, "show", ":big"], None).unwrap_err();
        assert!(
            err.to_string().contains("stdout truncated"),
            "unexpected: {err}"
        );
    }

    #[test]
    fn resolve_with_cancelled_token_runs_no_git_and_mutates_nothing() {
        // A resolve whose handler aborted while the blocking
        // closure sat queued: the pre-cancelled token refuses
        // before any git command or filesystem mutation, for
        // git and directory sources alike.
        let home = tempfile::tempdir().unwrap();
        let token = agents_core::subprocess::CancelToken::new();
        token.cancel();
        let git_entry: agents_core::PluginSourceConfig = serde_json::from_value(json!({
            "source": "git",
            "url": "https://example.invalid/plugin.git",
            "enabled": true
        }))
        .unwrap();
        let err = resolve_plugin_source_with_cancel(
            home.path(),
            "test-plugin",
            &git_entry,
            Some(token.clone()),
        )
        .unwrap_err();
        assert!(err.to_string().contains("cancelled"), "{err}");
        assert!(
            !home.path().join("plugin-installs").exists(),
            "cancelled resolve created the installs dir"
        );
        let dir_entry: agents_core::PluginSourceConfig = serde_json::from_value(json!({
            "source": "directory",
            "path": "/nonexistent-plugin",
            "enabled": true
        }))
        .unwrap();
        let err =
            resolve_plugin_source_with_cancel(home.path(), "test-plugin", &dir_entry, Some(token))
                .unwrap_err();
        assert!(err.to_string().contains("cancelled"), "{err}");
    }

    #[test]
    fn run_git_cancel_kills_in_flight_git_promptly() {
        // Mid-command cancellation: `git daemon` serves until
        // killed, standing in for a clone/fetch stuck on the
        // network. Cancelling the token must group-kill and
        // reap it promptly, not leave it detached for the
        // 300s budget.
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_string_lossy().into_owned();
        let pid_file = dir.path().join("git-daemon.pid");
        let pid_arg = format!("--pid-file={}", pid_file.display());
        let token = agents_core::subprocess::CancelToken::new();
        let (tx, rx) = std::sync::mpsc::channel();
        let runner_token = token.clone();
        std::thread::spawn(move || {
            let result = run_git(
                "p",
                &[
                    "daemon",
                    &pid_arg,
                    "--listen=127.0.0.1",
                    "--port=0",
                    "--export-all",
                    &root,
                ],
                Some(&runner_token),
            );
            let _ = tx.send(result.map_err(|e| e.to_string()));
        });
        // Wait until git daemon is actually serving (its pid
        // file is written at startup), then cancel.
        let deadline = Instant::now() + Duration::from_secs(5);
        while !std::fs::metadata(&pid_file).is_ok_and(|meta| meta.len() > 0) {
            assert!(
                Instant::now() < deadline,
                "git daemon never started serving"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        let started = Instant::now();
        token.cancel();
        let result = rx
            .recv_timeout(Duration::from_secs(60))
            .expect("cancelled git settles promptly");
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "cancel took {:?}",
            started.elapsed()
        );
        let err = result.unwrap_err();
        assert!(err.contains("cancelled"), "{err}");
    }

    #[test]
    fn plugin_log_sink_redacts_secrets() {
        // Assembled at runtime, never a literal token fixture.
        let fake = format!("sk-{}", "a1b2c3d4".repeat(4));
        let line = sanitize_log_line(&format!("stderr: auth failed api_key={fake} retry"));
        assert!(!line.contains(&fake), "{line}");
        assert!(line.contains("[redacted]"), "{line}");
        let url_line = sanitize_log_line(&format!(
            "plugin.log: {{\"url\":\"https://user:{fake}@example.invalid/\"}}"
        ));
        assert!(!url_line.contains(&fake), "{url_line}");
    }
}
