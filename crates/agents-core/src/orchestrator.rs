//! The orchestration engine: `AgentsCore`.
//!
//! Rust equivalent of `PaseoCore` (`packages/core/src/index.ts`) over the
//! `AgentManager` semantics in `packages/server/src/server/agent/`:
//! create / run / stop / resume / archive agents, subscribe to events,
//! deliver queued messages, run schedules, manage workspaces.
//!
//! The core is transport-agnostic: it exposes an in-process API and an
//! event bus. Transports (WebSocket daemon, MCP server, HTTP) are adapters
//! built on top — see `PORTING.md`.

use crate::agent::{
    AgentMode, AgentRecord, AgentStatus, AttentionReason, RuntimeInfo, SerializableConfig,
};
use crate::config::{resolve_catalog_refresh_timeout, CoreConfig, DaemonConfig};
use crate::config_store::{ConfigPatchResult, ConfigView, DaemonConfigStore};
use crate::error::{AgentsError, Result};
use crate::events::{CoreEvent, EventBus};
use crate::ids::new_agent_id;
use crate::provider::{
    AgentClient, AgentPermissionResponse, AgentRunResult, AgentSession, AgentSessionConfig,
    AgentStreamEvent, McpServerConfig, RewindTarget,
};
use crate::registry::{write_json_atomic, AgentRegistry};
use crate::schedule::{
    validate_schedule_name, validate_schedule_prompt, Schedule, ScheduleCadence, ScheduleRun,
    ScheduleRunStatus, ScheduleTarget, ScheduleUpdate,
};
use crate::session::{IdleCollectionPolicy, ManagedAgent};
use crate::stream_coalescer::StreamCoalescerHost;
#[cfg(all(test, feature = "sqlite"))]
use crate::tasks::QueuedPersistRow;
use crate::tasks::{
    ActiveTurnBehavior, MessageQueue, MessageSenderKind, ProviderSwitch, ProviderSwitchBehavior,
    ProviderSwitchSettings, QueuedMessage,
};
use crate::timeline::{TimelineItem, TimelineKind, TimelineProjection, TimelineStore};
use crate::workspace::{Project, Workspace, WorkspaceKind, WorkspaceLabel, WorkspaceRegistry};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use tokio::sync::{Mutex, RwLock, Semaphore};

/// Locate the `agents-mcp` binary for per-session injection:
/// `$AGENTS_MCP_BIN`, then a sibling of the current executable
/// (the installed layout), then PATH. `None` skips injection —
/// a missing tools server must not break provider sessions.
pub fn find_agents_mcp_binary() -> Option<PathBuf> {
    if let Ok(path) = std::env::var("AGENTS_MCP_BIN") {
        if let Some(path) = crate::subprocess::resolve_trusted_program(&path) {
            return Some(path);
        }
    }
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            let sibling = dir.join("agents-mcp");
            if let Some(sibling) =
                crate::subprocess::resolve_trusted_program(&sibling.to_string_lossy())
            {
                return Some(sibling);
            }
        }
    }
    crate::subprocess::resolve_trusted_program("agents-mcp")
}

/// Display metadata for one provider (`label`/`description`/
/// `order` from `agents.providers.<id>`, docs/custom-providers.md).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderMetadata {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Sort order in provider listings: explicit orders list
    /// first, ascending; unordered providers follow
    /// alphabetically.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order: Option<f64>,
}

/// A provider config entry that could not be registered as
/// written (invalid id, unknown `extends`, ACP without a
/// command, empty command, unwired `omp`, …). Collected instead
/// of silently dropped: the daemon logs each one at startup and
/// provider listings carry it as that provider's `error`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderDiagnostic {
    pub provider: String,
    pub error: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order: Option<f64>,
}

/// Registry of provider clients, keyed by provider id.
/// The core never depends on a concrete provider; adapters register here
/// (see the `agents-providers` crate).
#[derive(Default)]
pub struct ProviderRegistry {
    clients: HashMap<String, Arc<dyn AgentClient>>,
    metadata: HashMap<String, ProviderMetadata>,
    diagnostics: Vec<ProviderDiagnostic>,
    /// Per-provider config fingerprint
    /// ([`provider_config_fingerprint`]): hash of the
    /// provider's override JSON + resolved `extends` (plus
    /// builder-supplied resolved env / discovered models).
    /// A registry replace evicts idle sessions whose
    /// provider fingerprint changed, so a same-id rebuild
    /// with new env/command/models/options respawns instead
    /// of serving the old process indefinitely; an unchanged
    /// fingerprint (rebuild-all on an unrelated patch or
    /// MCP reload) keeps live sessions. Absent = unknown
    /// (manually registered client).
    fingerprints: HashMap<String, String>,
}

/// Config fingerprint for one provider: SHA-256 (hex) of
/// the canonical JSON of `{provider, extends, override,
/// extra}`. `extends` is the resolved base (the override's
/// `extends`, else the provider id itself); `extra` carries
/// builder-resolved inputs that are not in the override
/// JSON (resolved `envPassThrough` values, Claude
/// settings-discovered models) so a change there also
/// respawns idle sessions on the next registry replace.
/// The hash is in-memory only and never logged, so secret
/// env values in the input do not leak through it.
pub fn provider_config_fingerprint(
    provider: &str,
    over: Option<&crate::config::ProviderOverride>,
    extra: serde_json::Value,
) -> String {
    use sha2::{Digest, Sha256};
    let extends = over
        .and_then(|over| over.extends.as_deref())
        .unwrap_or(provider);
    let payload = serde_json::json!({
        "provider": provider,
        "extends": extends,
        "override": over,
        "extra": extra,
    });
    let canonical = canonical_json(&payload);
    Sha256::digest(canonical.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

impl ProviderRegistry {
    pub fn new() -> Self {
        ProviderRegistry::default()
    }

    pub fn register(&mut self, client: Arc<dyn AgentClient>) {
        // A registered client supersedes any earlier config
        // diagnostic for the same id (a fixed entry absorbed
        // over a broken one must not keep listing its error).
        self.diagnostics
            .retain(|existing| existing.provider != client.provider());
        // A manually (re)registered client has no known
        // config fingerprint until the builder sets one.
        self.fingerprints.remove(client.provider());
        self.clients.insert(client.provider().to_string(), client);
    }

    /// Record the config fingerprint for a provider id
    /// (registry builders, after registering clients).
    pub fn set_fingerprint(&mut self, provider: &str, fingerprint: String) {
        self.fingerprints.insert(provider.to_string(), fingerprint);
    }

    pub fn fingerprint(&self, provider: &str) -> Option<&str> {
        self.fingerprints.get(provider).map(String::as_str)
    }

    pub fn register_with_metadata(
        &mut self,
        client: Arc<dyn AgentClient>,
        metadata: ProviderMetadata,
    ) {
        self.metadata
            .insert(client.provider().to_string(), metadata);
        self.register(client);
    }

    /// Set/replace display metadata for a registered (or
    /// about-to-be-registered) provider id.
    pub fn set_metadata(&mut self, provider: &str, metadata: ProviderMetadata) {
        self.metadata.insert(provider.to_string(), metadata);
    }

    pub fn metadata(&self, provider: &str) -> Option<&ProviderMetadata> {
        self.metadata.get(provider)
    }

    /// Record a config entry that was not registered as written.
    /// One diagnostic per provider id: a later diagnostic for the
    /// same id replaces the earlier one. A diagnostic unregisters
    /// any existing client for the id first: a broken entry for a
    /// built-in (typo key, unknown `extends`, empty `command`)
    /// must not leave the built-in's default client runnable
    /// behind an `error` listing (docs/custom-providers.md: the
    /// entry lists as unavailable). Display metadata the
    /// diagnostic does not carry over is preserved into it, so
    /// the listing keeps the built-in's label/order.
    pub fn add_diagnostic(&mut self, mut diagnostic: ProviderDiagnostic) {
        if let Some(metadata) = self.metadata.get(&diagnostic.provider) {
            diagnostic.label = diagnostic.label.or_else(|| metadata.label.clone());
            diagnostic.description = diagnostic
                .description
                .or_else(|| metadata.description.clone());
            diagnostic.order = diagnostic.order.or(metadata.order);
        }
        self.unregister(&diagnostic.provider);
        self.diagnostics
            .retain(|existing| existing.provider != diagnostic.provider);
        self.diagnostics.push(diagnostic);
    }

    pub fn diagnostics(&self) -> &[ProviderDiagnostic] {
        &self.diagnostics
    }

    pub fn diagnostic(&self, provider: &str) -> Option<&ProviderDiagnostic> {
        self.diagnostics
            .iter()
            .find(|diagnostic| diagnostic.provider == provider)
    }

    pub fn unregister(&mut self, provider: &str) {
        self.clients.remove(provider);
        self.metadata.remove(provider);
        self.fingerprints.remove(provider);
    }

    pub fn get(&self, provider: &str) -> Option<Arc<dyn AgentClient>> {
        self.clients.get(provider).cloned()
    }

    fn order_of(&self, provider: &str) -> Option<f64> {
        self.metadata
            .get(provider)
            .and_then(|metadata| metadata.order)
            .or_else(|| self.diagnostic(provider).and_then(|d| d.order))
            .filter(|order| order.is_finite())
    }

    fn sort_ids(&self, ids: &mut [String]) {
        ids.sort_by(|a, b| match (self.order_of(a), self.order_of(b)) {
            (Some(left), Some(right)) => left
                .partial_cmp(&right)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| a.cmp(b)),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => a.cmp(b),
        });
    }

    /// Registered provider ids in listing order (`order`, then
    /// alphabetical; see [`ProviderMetadata::order`]).
    pub fn providers(&self) -> Vec<String> {
        let mut ids: Vec<String> = self.clients.keys().cloned().collect();
        self.sort_ids(&mut ids);
        ids
    }

    /// Listing ids: registered providers plus diagnostic-only
    /// entries (config entries that failed to register), in
    /// listing order. Provider listings use this so a broken
    /// entry shows up with its `error` instead of vanishing.
    pub fn listing_ids(&self) -> Vec<String> {
        let mut ids = self.providers();
        for diagnostic in &self.diagnostics {
            if !ids.contains(&diagnostic.provider) {
                ids.push(diagnostic.provider.clone());
            }
        }
        self.sort_ids(&mut ids);
        ids
    }

    /// Merge another registry into this one: clients (with
    /// metadata) and diagnostics. Binaries build a registry
    /// from config overrides and hand it to the core whole, so
    /// metadata/diagnostics cannot be lost by a per-client
    /// registration loop.
    pub fn absorb(&mut self, other: ProviderRegistry) {
        for (_id, client) in other.clients {
            // Via `register` so a client absorbed over an
            // earlier diagnostic clears that diagnostic.
            self.register(client);
        }
        for (id, metadata) in other.metadata {
            self.metadata.insert(id, metadata);
        }
        for (id, fingerprint) in other.fingerprints {
            self.fingerprints.insert(id, fingerprint);
        }
        for diagnostic in other.diagnostics {
            self.add_diagnostic(diagnostic);
        }
    }
}

fn default_true() -> bool {
    true
}

/// One provider's catalog entry (`provider.list.request`):
/// models, modes, availability, and a per-provider `error`
/// when the catalog fetch degraded.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderCatalogEntry {
    pub provider: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order: Option<f64>,
    pub available: bool,
    /// Whether this provider can run a turn at all: `false`
    /// for catalog-only bases (muse, incl. customs extending
    /// it) and for diagnostic entries (broken config, no
    /// client), even when `available` is true because the
    /// binary is present. Additive; absent in old payloads
    /// means runnable.
    #[serde(default = "default_true")]
    pub runnable: bool,
    #[serde(default)]
    pub models: Vec<crate::provider::AgentModelDefinition>,
    #[serde(default)]
    pub modes: Vec<AgentMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_mode_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incomplete: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Capability flags as the client reports them
    /// (`AgentClient::capabilities_snapshot`): rewind/fork,
    /// dynamic modes, MCP, persistence, … Additive and
    /// skip-if-absent: diagnostic entries (broken config, no
    /// client) omit it, and old payloads without it mean
    /// "unknown", never "unsupported". For ACP, fork is
    /// absent inside the flags (`supportsForkCurrent`
    /// omitted) until a session's `initialize` teaches it;
    /// after the first spawn the learned value is served.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<crate::provider::AgentCapabilityFlags>,
}

/// Point-in-time view of an agent (record + live state).
#[derive(Debug, Clone)]
pub struct AgentSnapshot {
    pub record: AgentRecord,
    pub runtime_info: Option<RuntimeInfo>,
    pub pending_permissions: usize,
    pub children: usize,
}

/// Lowercase wire spelling of an agent status.
pub fn agent_status_wire(status: AgentStatus) -> &'static str {
    match status {
        AgentStatus::Initializing => "initializing",
        AgentStatus::Idle => "idle",
        AgentStatus::Running => "running",
        AgentStatus::Error => "error",
        AgentStatus::Closed => "closed",
    }
}

/// The one public JSON projection of an agent, shared by the
/// daemon RPC, CLI local `--json`, and MCP local tools: routed
/// and local shapes must not drift (local paths used to print
/// the raw persisted record — different keys, unredacted
/// providerOptions/metadata). Secret-named values are redacted;
/// keys stay visible. All fields are optional on read for old
/// clients; new fields may be added here as optional.
pub fn agent_wire_json(snapshot: &AgentSnapshot) -> serde_json::Value {
    let r = &snapshot.record;
    let mut payload = serde_json::json!({
        "id": r.id,
        "provider": r.provider,
        "cwd": r.cwd,
        "workspaceId": r.workspace_id,
        "title": r.title,
        "labels": r.labels,
        "metadata": r.metadata,
        "status": agent_status_wire(r.last_status),
        "createdAt": r.created_at,
        "updatedAt": r.updated_at,
        "lastActivityAt": r.last_activity_at,
        "requiresAttention": r.requires_attention,
        "attentionReason": r.attention_reason,
        "lastError": r.last_error,
        "lastErrorCode": r.last_error_code,
        "archivedAt": r.archived_at,
        "autoArchive": r.auto_archive,
        "background": r.background.unwrap_or(false),
        "model": snapshot.runtime_info.as_ref().and_then(|i| i.model.clone())
            .or_else(|| r.config.as_ref().and_then(|c| c.model.clone())),
        "modeId": r.last_mode_id.clone()
            .or_else(|| snapshot.runtime_info.as_ref().and_then(|i| i.mode_id.clone()))
            .or_else(|| r.config.as_ref().and_then(|c| c.mode_id.clone())),
        "parentAgentId": r.parent_agent_id(),
        "providerOptions": r.config.as_ref().and_then(|c| c.feature_values.clone()),
        "pendingPermissions": snapshot.pending_permissions,
        "children": snapshot.children,
    });
    crate::redact::redact_secret_values(&mut payload);
    payload
}

/// [`agent_wire_json`] for a bare record (local create/archive/
/// fork results): live counts are zero, runtime info comes from
/// the record itself.
pub fn agent_record_wire_json(record: &AgentRecord) -> serde_json::Value {
    agent_wire_json(&AgentSnapshot {
        runtime_info: record.runtime_info.clone(),
        record: record.clone(),
        pending_permissions: 0,
        children: 0,
    })
}

/// SQLite timeline head plus live-session state, for the daemon's
/// timeline freshness check (`docs/timeline-sync.md`). `seq` is the
/// head source sequence (`next_seq - 1`); `min_seq` is 0 while the
/// timeline holds no rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimelineHeadInfo {
    pub epoch: String,
    pub seq: i64,
    pub min_seq: i64,
    pub next_seq: i64,
    pub retirement_count: i64,
    /// Active (projected, non-retired) row count — the head's
    /// `active_count`, maintained by the store on every append/
    /// retire, so counting never fetches rows.
    pub active_count: i64,
    /// A provider session for this agent is loaded in this process.
    /// After a restart this is false until a turn loads one, even
    /// though the durable head survives.
    pub live_session_loaded: bool,
}

/// Receipt for [`AgentsCore::queue_provider_switch`] /
/// [`AgentsCore::promote_provider_switch`]: the queued message id,
/// whether the switch is still queued (mid-turn, held, or behind a
/// dispatch in flight), and the last drain result when this call
/// dispatched synchronously.
#[derive(Debug, Clone)]
pub struct ProviderSwitchReceipt {
    pub message_id: String,
    pub queued: bool,
    pub result: Option<AgentRunResult>,
}

/// Point-in-time view of one agent's message queue (the queue
/// track, docs/agent-lifecycle.md): whether dispatch is held and
/// every row in dispatch order, including rows currently
/// dispatching to the provider (`dispatching: true` — those rows
/// take no withdraw/promote command). `cursor` is an opaque
/// version token (`{epoch}:{version}`): every queue mutation
/// bumps the per-agent version, the epoch changes per core
/// process, so a client can pass its last cursor back and learn
/// the snapshot is unchanged instead of refetching rows, and can
/// drop stale/coalesced snapshots by version. Row `seq` is
/// dispatch order, not a mutation version, and is never a cursor.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueSnapshot {
    pub agent_id: String,
    pub held: bool,
    pub messages: Vec<QueuedMessage>,
    pub cursor: String,
}

/// Receipt for [`AgentsCore::promote_queued`]: the promoted row,
/// the effective behaviour (a provider-switch row always promotes
/// as `interrupt` through the switch path), whether it is still
/// queued after the attempt (a steer the provider could not take
/// stays queued), and the last drain result when this call
/// dispatched synchronously.
#[derive(Debug, Clone)]
pub struct QueuePromoteReceipt {
    pub message_id: String,
    pub behavior: ActiveTurnBehavior,
    pub queued: bool,
    pub status: SendMessageStatus,
    pub result: Option<AgentRunResult>,
}

/// Receipt journal namespace for `agent.prompt` message ids
/// (`agent_request_receipts.namespace`); the scope is the agent id
/// and the key is the client-supplied `messageId`.
pub const PROMPT_RECEIPT_NAMESPACE: &str = "agent.prompt";

/// Receipt journal namespace for agent creation keys
/// (`agent.create.request` `idempotencyKey`); daemon-wide scope.
pub const AGENT_CREATE_RECEIPT_NAMESPACE: &str = "agent.create";

/// Receipt journal namespace for workspace creation keys
/// (`workspace.create.request` `idempotencyKey`); daemon-wide
/// scope, separate from agent creation keys (docs/hub.md).
pub const WORKSPACE_CREATE_RECEIPT_NAMESPACE: &str = "workspace.create";

/// Receipt journal namespace for fork timeline copies: the
/// scope is the forked agent's id, the key is the source agent
/// id. The row is claimed before the timeline copy starts and
/// deleted after the forked record is inserted, so a crash in
/// between leaves a journal entry naming the orphan timeline
/// scope for primary startup reconciliation
/// (`reconcile_fork_journals`) instead of rows no record owns
/// and nothing can find.
pub const FORK_JOURNAL_NAMESPACE: &str = "agent.fork";

/// Rows per fork-copy chunk: the source history pages by
/// cursor and each chunk appends in one transaction (SQLite)
/// or one batch write (JSONL), so a fork neither loads the
/// whole history nor pays a lock/transaction/sync per row.
const FORK_COPY_CHUNK_ROWS: usize = 256;

/// Fork-copy source cursor. The backend is chosen by the
/// first chunk (SQLite when a store is open in this process,
/// else the JSONL fallback) and pinned for the whole copy:
/// switching source backends mid-copy could duplicate or
/// skip rows, so a store that vanishes mid-copy fails the
/// chunk (and the fork discards) instead.
enum ForkSourceCursor {
    Start,
    #[cfg(feature = "sqlite")]
    Sqlite(i64),
    Jsonl(u64),
    Done,
}

/// Scope id for daemon-wide creation keys.
const CREATION_RECEIPT_SCOPE: &str = "daemon";

/// Admission outcome of one prompt (`agent.prompt` response
/// `status`): `queued` waits behind a running turn (or a held
/// queue), `dispatched` was handed to dispatch (turn starting, or
/// steered into the running turn), `duplicate` is a retry of an
/// already-claimed `messageId` that was not submitted again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SendMessageStatus {
    Queued,
    Dispatched,
    Duplicate,
}

impl SendMessageStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            SendMessageStatus::Queued => "queued",
            SendMessageStatus::Dispatched => "dispatched",
            SendMessageStatus::Duplicate => "duplicate",
        }
    }
}

/// Receipt for [`AgentsCore::admit_message`] /
/// [`AgentsCore::send_message`]: the effective message id (the
/// client's, or the generated queue id when none was supplied),
/// the admission status, and the effective behaviour.
#[derive(Debug, Clone)]
pub struct SendMessageReceipt {
    pub message_id: String,
    pub status: SendMessageStatus,
    pub behavior: ActiveTurnBehavior,
}

/// Receipt state a transition may start from (core-local mirror
/// of the journal states, so signatures do not depend on the
/// `sqlite` feature).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReceiptFrom {
    Admitted,
    Dispatching,
}

/// Receipt state a transition moves to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReceiptTo {
    Admitted,
    Dispatching,
    Completed,
}

/// One admitted prompt: its receipt plus, when this admission
/// started dispatch, the dispatch task. Admission itself never
/// waits for the turn — transports acknowledge from the receipt,
/// then observe the dispatch outcome via [`MessageAdmission::wait`]
/// (or drop it; the task still runs).
pub struct MessageAdmission {
    pub receipt: SendMessageReceipt,
    dispatch: Option<tokio::task::JoinHandle<Result<()>>>,
}

impl MessageAdmission {
    /// Wait for the dispatch this admission started, if any.
    /// Queued/duplicate admissions resolve at once.
    pub async fn wait(self) -> Result<()> {
        match self.dispatch {
            Some(handle) => handle
                .await
                .map_err(|e| AgentsError::Other(format!("prompt dispatch task failed: {e}")))?,
            None => Ok(()),
        }
    }
}

/// Reject a blank (empty or whitespace-only) prompt as
/// [`AgentsError::InvalidConfig`] — wire `invalid_request`,
/// CLI exit 2. The single core check behind `run_agent`,
/// `admit_message`, and the pre-creation validation callers
/// (daemon `agent.create`, CLI `run`) run so a blank initial
/// prompt leaves no agent or other side effect behind.
pub fn validate_prompt(prompt: &str) -> Result<()> {
    if prompt.trim().is_empty() {
        return Err(AgentsError::InvalidConfig(
            "prompt must be non-empty".into(),
        ));
    }
    Ok(())
}

/// Reject a present-but-blank optional session setting
/// (`model`, `modeId`, `thinkingOptionId`) as
/// [`AgentsError::InvalidConfig`]. Absent means "provider
/// default / drop on switch"; a blank string is never a value
/// and must not be stored on the record or silently dropped
/// by a surface (MCP schema validation already rejects it
/// with -32602; core is the shared backstop for CLI/RPC).
fn validate_optional_setting(value: Option<&str>, field: &str) -> Result<()> {
    if value.is_some_and(|v| v.trim().is_empty()) {
        return Err(AgentsError::InvalidConfig(format!(
            "{field} must not be empty"
        )));
    }
    Ok(())
}

/// SHA-256 (hex) of one prompt request: agent id, text, sender
/// kind, and effective behaviour, each length-prefixed so field
/// boundaries cannot be forged by crafted text. This is the
/// `request_hash` stored in the receipt journal — the prompt text
/// itself is never stored there.
pub fn prompt_request_hash(
    agent_id: &str,
    text: &str,
    sender: MessageSenderKind,
    behavior: ActiveTurnBehavior,
) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    for field in [agent_id, text, sender.as_str(), behavior.as_str()] {
        hasher.update((field.len() as u64).to_be_bytes());
        hasher.update(field.as_bytes());
    }
    hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// A queue dispatch failure. `return_batch` distinguishes a
/// pre-dispatch failure (batch returns to the held queue: a
/// provider switch that failed before the swap leaves the current
/// provider untouched and its message queued) from a post-swap
/// prompt failure (batch consumed, the old provider is not
/// resurrected).
struct DispatchFailure {
    error: AgentsError,
    return_batch: bool,
}

impl DispatchFailure {
    fn return_batch(error: AgentsError) -> Self {
        DispatchFailure {
            error,
            return_batch: true,
        }
    }

    fn consumed(error: AgentsError) -> Self {
        DispatchFailure {
            error,
            return_batch: false,
        }
    }
}

/// SHA-256 (hex) of one creation request's identifying fields,
/// each length-prefixed. Stored as the receipt `request_hash`;
/// the request itself is never stored in the journal.
pub fn creation_request_hash(fields: &[&str]) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    for field in fields {
        hasher.update((field.len() as u64).to_be_bytes());
        hasher.update(field.as_bytes());
    }
    hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// Canonical JSON for idempotency hashing: object keys sorted
/// recursively (serde_json is built with `preserve_order`, so a
/// plain `to_string` of a `HashMap`/object would hash the same
/// payload differently per iteration/insertion order and turn a
/// legitimate retry into a conflict). Array order is payload and
/// stays.
pub(crate) fn canonical_json(value: &serde_json::Value) -> String {
    // Single output buffer: the recursive Vec<String>+join
    // version copied every subtree O(depth) times. Byte output
    // is unchanged (idempotency receipts must not conflict).
    fn write(value: &serde_json::Value, out: &mut String) {
        match value {
            serde_json::Value::Object(map) => {
                let mut keys: Vec<&String> = map.keys().collect();
                keys.sort();
                out.push('{');
                for (i, key) in keys.into_iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    out.push_str(&serde_json::to_string(key).unwrap_or_default());
                    out.push(':');
                    write(&map[key], out);
                }
                out.push('}');
            }
            serde_json::Value::Array(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    write(item, out);
                }
                out.push(']');
            }
            other => out.push_str(&serde_json::to_string(other).unwrap_or_default()),
        }
    }
    let mut out = String::new();
    write(value, &mut out);
    out
}

/// Canonical JSON of a string-keyed map (sorted keys, recursive).
pub(crate) fn canonical_map_json(map: &HashMap<String, serde_json::Value>) -> String {
    let mut keys: Vec<&String> = map.keys().collect();
    keys.sort();
    let mut out = String::from("{");
    for (i, key) in keys.into_iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&serde_json::to_string(key).unwrap_or_default());
        out.push(':');
        out.push_str(&canonical_json(&map[key]));
    }
    out.push('}');
    out
}

/// Persist-skip fingerprint of a message snapshot + held flag,
/// for tests asserting the recorded fingerprint tracks the
/// durable queue. Production persist paths fingerprint the
/// queue's cached descriptors directly
/// (`MessageQueue::persist_fingerprint`, O(rows) over text
/// digests, `seq`/`dispatching` excluded); this wrapper rebuilds
/// light rows from messages and must agree with it.
#[cfg(all(test, feature = "sqlite"))]
fn queue_persist_fingerprint(items: &[QueuedMessage], held: bool) -> u64 {
    let rows: Vec<QueuedPersistRow> = items.iter().map(QueuedPersistRow::from_message).collect();
    crate::tasks::queue_persist_fingerprint(&rows, held)
}

/// Tri-state field encoding for creation hashes: absent,
/// explicit false, and explicit true are different payloads.
fn tri_state(value: Option<bool>) -> &'static str {
    match value {
        None => "",
        Some(false) => "false",
        Some(true) => "true",
    }
}

/// What `agents()` returns — mirrors the TS `core.agents` facade.
pub struct AgentsHandle {
    core: AgentsCore,
}

impl AgentsHandle {
    pub async fn create(&self, config: AgentSessionConfig) -> Result<AgentRecord> {
        self.core.create_agent(config).await
    }

    pub fn get(&self, id: &str) -> Option<AgentSnapshot> {
        self.core.snapshot(id)
    }

    pub fn list(&self) -> Vec<AgentSnapshot> {
        self.core.list_snapshots(false, false)
    }
}

/// One workspace's archive lane state. `seq` stamps arrival
/// order before the first await; an undo whose seq is newer
/// than a running/queued archive's seq requests its abort.
/// Every pending archive is tracked, not just the first: a
/// second archive queued behind the first must also abort
/// when an undo arrives behind it, instead of running the
/// full archive (owned-worktree removal included) after the
/// first one rolls back.
struct WorkspaceLane {
    lock: Mutex<()>,
    state: std::sync::Mutex<WorkspaceLaneState>,
}

#[derive(Default)]
struct WorkspaceLaneState {
    next_seq: u64,
    /// Seqs of every archive holding or queued for the lane.
    archive_seqs: HashSet<u64>,
    /// Archive seqs an undo asked to abort.
    cancel_archive_seqs: HashSet<u64>,
}

impl WorkspaceLane {
    fn arrive(&self) -> u64 {
        let mut state = self.state.lock().expect("workspace lane lock");
        state.next_seq += 1;
        state.next_seq
    }
    fn archive_arrived(&self, seq: u64) {
        let mut state = self.state.lock().expect("workspace lane lock");
        state.archive_seqs.insert(seq);
    }
    fn undo_arrived(&self, seq: u64) {
        let mut state = self.state.lock().expect("workspace lane lock");
        // Cancel every archive that arrived before this undo;
        // archives arriving after it keep their place behind
        // the restore and run normally.
        let canceled: Vec<u64> = state
            .archive_seqs
            .iter()
            .copied()
            .filter(|archive_seq| *archive_seq < seq)
            .collect();
        state.cancel_archive_seqs.extend(canceled);
    }
    fn cancel_requested(&self, archive_seq: u64) -> bool {
        self.state
            .lock()
            .expect("workspace lane lock")
            .cancel_archive_seqs
            .contains(&archive_seq)
    }
    fn archive_finished(&self, archive_seq: u64) {
        let mut state = self.state.lock().expect("workspace lane lock");
        // Only this archive's own seq leaves the sets; other
        // queued archives keep their pending/cancel state.
        state.archive_seqs.remove(&archive_seq);
        state.cancel_archive_seqs.remove(&archive_seq);
    }
}

/// Close sessions concurrently: one slow/hung provider close
/// must not serialize teardown behind every other session
/// (stop, registry-replace eviction). A panicking close is
/// logged and does not stop the rest from closing.
/// Per-task deadline for stop/shutdown teardown: one wedged
/// provider close/shutdown must not hang stop (and daemon
/// shutdown behind it) forever. Past the deadline the task is
/// abandoned (its child is kill-on-drop / die-with-parent).
const STOP_TASK_DEADLINE: std::time::Duration = std::time::Duration::from_secs(10);

/// Concurrent startup-recovery provider runs (resume-on-startup
/// turns + restored-queue dispatch), matching the schedule-run
/// cap: a crash that left many agents `running` (or many queues
/// persisted) must not spawn every provider turn at once on the
/// next start. Jobs past the cap wait in start order; none are
/// dropped while this start epoch is live.
const MAX_STARTUP_RECOVERY_RUNS: usize = 4;

/// One startup-recovery job, in the order `start` queues them:
/// resume turns first, then restored-queue dispatch (the op
/// lock still serializes the two for the same agent).
enum StartupRecoveryJob {
    Resume { agent_id: String, prompt: String },
    RestoredQueue { agent_id: String },
}

async fn close_sessions_parallel(sessions: Vec<Arc<dyn AgentSession>>) {
    let mut tasks = tokio::task::JoinSet::new();
    for session in sessions {
        tasks.spawn(async move {
            if tokio::time::timeout(STOP_TASK_DEADLINE, session.close())
                .await
                .is_err()
            {
                eprintln!("warning: session close timed out during stop; abandoning");
            }
        });
    }
    while let Some(joined) = tasks.join_next().await {
        if let Err(e) = joined {
            eprintln!("warning: session close task failed: {e}");
        }
    }
}

/// Shut provider clients down concurrently (see
/// [`close_sessions_parallel`]): shared resources such as
/// OpenCode's serve child must not serialize stop/reload
/// pruning behind one slow provider.
async fn shutdown_clients_parallel(clients: Vec<Arc<dyn AgentClient>>) {
    let mut tasks = tokio::task::JoinSet::new();
    for client in clients {
        tasks.spawn(async move {
            if tokio::time::timeout(STOP_TASK_DEADLINE, client.shutdown())
                .await
                .is_err()
            {
                eprintln!("warning: provider shutdown timed out during stop; abandoning");
            }
        });
    }
    while let Some(joined) = tasks.join_next().await {
        if let Err(e) = joined {
            eprintln!("warning: provider shutdown task failed: {e}");
        }
    }
}

/// Finish-notice queue message id. A uuid, not the wall clock:
/// two children of one parent finishing in the same millisecond
/// minted the same `finish-{child}-{millis}`-style id space per
/// child, and a clock step backwards could re-mint an id a
/// queued notice already carries — queue admission dedups on
/// message id, so a collision silently drops a notice.
fn finish_notice_message_id(child_id: &str) -> String {
    format!("finish-{child_id}-{}", uuid::Uuid::new_v4().simple())
}

/// Schedule run id: schedule id + scheduled instant. The
/// instant alone collided across schedules firing at the same
/// time (run history / completion merge key on the id within a
/// schedule, and logs/claims across schedules read ambiguous).
fn schedule_run_id(schedule_id: &str, scheduled_for: DateTime<Utc>) -> String {
    format!("run-{schedule_id}-{}", scheduled_for.timestamp_millis())
}

/// RAII count of in-flight session creations per provider, so
/// retired-client pruning on registry replace never shuts a
/// client down while a session is being created/resumed from
/// it (the session is not in the sessions map yet). The guard
/// is taken before the client lookup, so a creation that
/// grabbed the pre-replace client is always counted.
struct SessionCreationGuard {
    counts: Arc<std::sync::Mutex<HashMap<String, usize>>>,
    provider: String,
}

impl SessionCreationGuard {
    fn new(counts: Arc<std::sync::Mutex<HashMap<String, usize>>>, provider: &str) -> Self {
        *counts
            .lock()
            .expect("session creation counts lock")
            .entry(provider.to_string())
            .or_insert(0) += 1;
        SessionCreationGuard {
            counts,
            provider: provider.to_string(),
        }
    }
}

impl Drop for SessionCreationGuard {
    fn drop(&mut self) {
        let mut counts = self.counts.lock().expect("session creation counts lock");
        if let Some(count) = counts.get_mut(&self.provider) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                counts.remove(&self.provider);
            }
        }
    }
}

/// How a core process owns the home it loads
/// ([`AgentsCore::start_with_mode`]).
///
/// Exactly one process per home should be `Primary` (the daemon):
/// it creates/migrates the home, repairs stale `running` records
/// to `closed`, resumes interrupted agents, restores and
/// dispatches persisted queues, observes workspaces, ticks
/// schedules, and collects idle runtimes. Every other process
/// sharing the home (CLI commands, the injected MCP server) must
/// not repeat that recovery against the running daemon's state:
///
/// * `Secondary` loads the same state and may run explicit
///   operations (create/run/archive/schedule edits/…), but does
///   no repair, resume, queue restore/dispatch, workspace
///   observation, schedule ticking, or idle collection.
/// * `ReadOnly` additionally creates nothing (a missing home
///   reads as empty), migrates nothing (legacy record files and
///   `paseo.db` are opened read-only), and refuses every mutation
///   with [`AgentsError::ReadOnly`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartMode {
    Primary,
    Secondary,
    ReadOnly,
}

impl StartMode {
    pub fn is_primary(self) -> bool {
        self == StartMode::Primary
    }

    pub fn is_read_only(self) -> bool {
        self == StartMode::ReadOnly
    }
}

/// Waiter that republishes a workspace's git-status event once its
/// pending `forgeWeb` reference-repository lookup settles
/// (docs/forge-providers.md: host first, reference follows in a
/// later update). Runs on the lookup's background thread; the
/// snapshot recompute is bounded git work.
pub(crate) fn forge_web_republish_waiter(
    bus: EventBus,
    workspace_id: String,
    cwd: String,
) -> (String, crate::forge_web::ForgeWebWaiter) {
    let waiter_id = workspace_id.clone();
    let callback: crate::forge_web::ForgeWebWaiter = Arc::new(move || {
        if let Ok(status) =
            crate::workspace_git::workspace_git_status_for(Some(workspace_id.clone()), &cwd)
        {
            bus.publish(CoreEvent::WorkspaceGitStatus {
                workspace_id: workspace_id.clone(),
                status,
            });
        }
    });
    (waiter_id, callback)
}

/// Outcome of one idle-collection eligibility evaluation; see
/// [`AgentsCore::idle_eligibility`].
enum IdleEligibility {
    /// Idle past the policy timeout, nothing blocking: collect.
    Ready,
    /// Idle past the timeout but protected/vetoed: retain and
    /// start a fresh idle hour.
    Blocked,
    /// Nothing blocking, but the fresh idle hour after an
    /// earlier block has not elapsed.
    Waiting,
    /// Not idle, or idle for less than the policy timeout.
    NotYet,
    /// No live record (gone or archived).
    Gone,
}

/// Core start/stop lifecycle. Transitions happen only under
/// `Inner::lifecycle_lock`, so concurrent `start`/`stop` calls
/// serialize in arrival order instead of racing a boolean:
/// a second start sees `Started` and no-ops (no duplicate
/// ticker/resume), a start issued during stop waits and then
/// starts (ends `Started`), and a stop issued during start
/// waits and then stops (ends `Stopped`). `stop` flips to
/// `Stopping` before any teardown, so `is_started` /
/// `require_started` refuse new work while sessions close.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CoreLifecycle {
    Stopped,
    Starting,
    Started,
    Stopping,
}

struct LifecycleState {
    phase: CoreLifecycle,
    /// Bumped on every start attempt. Background work spawned
    /// by a start (schedule/idle tickers, resume turns, restored
    /// queue drains) captures its generation and exits instead
    /// of running when a stop+restart has moved past it — a
    /// plain `is_started` check would let the previous epoch's
    /// ticker survive into the new one as a duplicate.
    generation: u64,
}

/// A rewind cut resolved without loading the timeline:
/// everything the locked rewind needs (cut seq/timestamp for
/// the journal and child retirement, provider target, rows
/// removed) and, on the JSONL fallback, the bounded mirror
/// tail + sequence floor for the rebuild.
struct ResolvedRewindCut {
    cut_seq: u64,
    cut_at: DateTime<Utc>,
    target: RewindTarget,
    removed: usize,
    jsonl_tail: Option<JsonlRetireTail>,
}

/// JSONL mirror rebuild inputs: retained tail rows before
/// the cut (mirror-capped) and the pre-cut max seq the
/// rebuilt projection's counter must not regress below.
struct JsonlRetireTail {
    tail: Vec<TimelineItem>,
    floor: u64,
}

/// Journaled rewind intent (`rewind-intents/<agent>.json`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RewindIntent {
    agent_id: String,
    message_id: String,
    cut_seq: u64,
    child_ids: Vec<String>,
    /// `prepared` (provider not yet called / outcome not
    /// journaled) or `provider_done` (handle returned, record
    /// and rows not yet moved).
    phase: String,
    handle: Option<crate::PersistenceHandle>,
}

/// Outcome of the autoArchive hook. `Archived` carries an
/// isolated workspace the caller must archive AFTER dropping
/// the agent op lock: the lock order is workspace lane ->
/// agent op lock, never the reverse.
enum AutoArchive {
    NotArchived,
    Archived(Option<String>),
}

/// Which side of the provider handoff a dispatch guard is on.
/// The cleanup differs by phase, so the guard is installed
/// BEFORE the first await after the queue mutation (taking a
/// batch, marking a steer row dispatching) and flipped with
/// [`DispatchCleanupGuard::mark_dispatching`] immediately
/// before the receipt transition / provider handoff:
/// - `PreDispatch`: the provider cannot have seen the prompt
///   (receipts are still `admitted`), so a batch returns to
///   the front of the held queue and a steer row unmarks and
///   restores its previous behaviour — nothing is consumed.
/// - `Dispatching`: the prompt may have reached the provider,
///   so the marker clears, the queue holds with the batch
///   consumed, and the in-process receipt claim is forgotten
///   so a retry answers outcome-unknown from the journal
///   instead of duplicate. Receipts stay `dispatching`,
///   matching crash semantics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DispatchPhase {
    PreDispatch,
    Dispatching,
}

/// Cleanup for a dispatch that never settles in-process: the
/// dispatching marker (batch map entry, or a steer row's flag)
/// is normally cleared when dispatch returns, so a panic or an
/// aborted task mid-dispatch used to wedge the agent's queue
/// track forever — rows stuck `dispatching`, withdraw/promote
/// refusing, until restart. On drop while armed, spawn the
/// phase-aware cleanup (see [`DispatchPhase`]) on the runtime
/// handle captured at construction (drop may happen outside
/// the runtime). Batch cleanup runs under the per-agent op
/// lock — the aborted drain held it, so cleanup either wins
/// it before the next drain/run or finds the batch already
/// settled by whoever took it next. Steer cleanup does not:
/// the running turn owns the op lock, and the queues lock
/// alone makes clear+hold atomic against a drain (which
/// breaks on a dispatching row, and on a held queue).
struct DispatchCleanupGuard {
    core: AgentsCore,
    agent_id: String,
    message_ids: Vec<String>,
    receipt_ids: Vec<String>,
    /// Full batch rows, for the pre-dispatch return. Empty for
    /// a steer row (it never left the queue).
    batch_rows: Vec<QueuedMessage>,
    /// Behaviour to restore on a pre-dispatch steer abort
    /// (promote restamps the row to `steer` before persisting).
    previous_behavior: Option<ActiveTurnBehavior>,
    steer_row: bool,
    phase: DispatchPhase,
    runtime: Option<tokio::runtime::Handle>,
    armed: bool,
}

impl DispatchCleanupGuard {
    fn batch(core: &AgentsCore, agent_id: &str, batch: &[QueuedMessage]) -> Self {
        DispatchCleanupGuard {
            core: core.clone(),
            agent_id: agent_id.to_string(),
            message_ids: batch.iter().map(|m| m.message_id.clone()).collect(),
            receipt_ids: batch
                .iter()
                .filter(|m| m.has_receipt)
                .map(|m| m.message_id.clone())
                .collect(),
            batch_rows: batch.to_vec(),
            previous_behavior: None,
            steer_row: false,
            phase: DispatchPhase::PreDispatch,
            runtime: tokio::runtime::Handle::try_current().ok(),
            armed: true,
        }
    }

    fn steer(
        core: &AgentsCore,
        agent_id: &str,
        message_id: &str,
        has_receipt: bool,
        previous_behavior: Option<ActiveTurnBehavior>,
    ) -> Self {
        DispatchCleanupGuard {
            core: core.clone(),
            agent_id: agent_id.to_string(),
            message_ids: vec![message_id.to_string()],
            receipt_ids: if has_receipt {
                vec![message_id.to_string()]
            } else {
                Vec::new()
            },
            batch_rows: Vec::new(),
            previous_behavior,
            steer_row: true,
            phase: DispatchPhase::PreDispatch,
            runtime: tokio::runtime::Handle::try_current().ok(),
            armed: true,
        }
    }

    /// Flip to the dispatching phase: call immediately before
    /// the first await that can hand the prompt (or its
    /// receipt transition) to the provider side.
    fn mark_dispatching(&mut self) {
        self.phase = DispatchPhase::Dispatching;
    }

    /// Flip back to pre-dispatch once dispatch has returned a
    /// failure that returns the batch / keeps the steer row
    /// queued: the settle awaits that follow (marker removal,
    /// return, persist) are then covered by the pre-dispatch
    /// cleanup instead of consuming the rows.
    fn mark_pre_dispatch(&mut self) {
        self.phase = DispatchPhase::PreDispatch;
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for DispatchCleanupGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let Some(handle) = self
            .runtime
            .take()
            .or_else(|| tokio::runtime::Handle::try_current().ok())
        else {
            return;
        };
        let core = self.core.clone();
        let agent_id = self.agent_id.clone();
        let message_ids = self.message_ids.clone();
        let receipt_ids = self.receipt_ids.clone();
        let batch_rows = std::mem::take(&mut self.batch_rows);
        let previous_behavior = self.previous_behavior;
        let steer_row = self.steer_row;
        let phase = self.phase;
        eprintln!(
            "warning: dispatch for agent {agent_id} dropped before settling ({phase:?}); \
             cleaning up dispatching marker"
        );
        handle.spawn(async move {
            // Batch cleanup serializes under the op lock (see
            // the guard doc); steer cleanup must not wait out
            // the running turn that owns it.
            let _op_guard = if steer_row {
                None
            } else {
                let lock = core.agent_op_lock(&agent_id).await;
                Some(lock.lock_owned().await)
            };
            let mut changed = false;
            if steer_row {
                let mut queues = core.inner.queues.lock().await;
                if let Some(q) = queues.get_mut(&agent_id) {
                    for message_id in &message_ids {
                        let marked = q
                            .peek_all()
                            .iter()
                            .any(|m| &m.message_id == message_id && m.dispatching);
                        if marked {
                            q.set_dispatching(message_id, false);
                            changed = true;
                            if phase == DispatchPhase::PreDispatch {
                                if let Some(previous) = previous_behavior {
                                    q.set_behavior(message_id, previous);
                                }
                            }
                        }
                    }
                    if changed && phase == DispatchPhase::Dispatching {
                        q.hold();
                    }
                }
            } else {
                let mut dispatching = core.inner.dispatching.lock().await;
                let ours = dispatching.get(&agent_id).is_some_and(|rows| {
                    rows.iter().map(|m| &m.message_id).collect::<Vec<_>>()
                        == message_ids.iter().collect::<Vec<_>>()
                });
                if ours {
                    dispatching.remove(&agent_id);
                }
                drop(dispatching);
                // Pre-dispatch, the batch returns even when the
                // abort landed before the dispatching-map
                // insert (no marker to clear): the rows left
                // the queue and nothing else owns them. Only
                // return rows that are not already queued, so
                // a settled/re-queued batch never duplicates.
                let mut queues = core.inner.queues.lock().await;
                if let Some(q) = queues.get_mut(&agent_id) {
                    if phase == DispatchPhase::PreDispatch {
                        let missing: Vec<QueuedMessage> = batch_rows
                            .into_iter()
                            .filter(|row| {
                                !q.peek_all().iter().any(|m| m.message_id == row.message_id)
                            })
                            .collect();
                        if !missing.is_empty() {
                            q.return_batch(missing);
                            changed = true;
                        }
                    }
                    if changed || ours {
                        q.hold();
                        changed = true;
                    }
                } else if phase == DispatchPhase::PreDispatch && !batch_rows.is_empty() {
                    // Queue entry itself is gone (delete/archive
                    // raced the abort): do not resurrect it.
                    changed = ours;
                }
            }
            // Pre-dispatch always re-persists: the detached
            // sync from the aborted persist may have landed a
            // snapshot with the batch removed / row marked,
            // and this persist (waiting on the sync gate)
            // overwrites it with the rolled-back queue even
            // when the in-memory rollback was already done.
            if changed || phase == DispatchPhase::PreDispatch {
                core.persist_queue_logged(&agent_id).await;
                core.publish_queue_changed(&agent_id);
            }
            if phase == DispatchPhase::Dispatching {
                let mut claims = core
                    .inner
                    .receipt_claims
                    .lock()
                    .expect("receipt claims lock poisoned");
                for key in receipt_ids {
                    claims.remove(&(PROMPT_RECEIPT_NAMESPACE.to_string(), agent_id.clone(), key));
                }
            }
        });
    }
}

/// Rollback for a queue mutation whose persist never settled
/// in-process (withdraw, provider-switch admit, message
/// admit): the in-memory mutation lands first and the durable
/// mirror second, so an abort at the persist await used to
/// leave the two diverged with no rollback — the `Err` arm
/// was the only one that put things back. Installed before
/// the persist await and disarmed once the mutation settles
/// (persisted, or rolled back on the `Err`/duplicate arm).
/// On drop while armed, spawn the rollback: it re-checks the
/// live queue under the queues lock, so a row another path
/// already settled is never duplicated or resurrected, then
/// re-persists. The persist waits on the queue sync gate, so
/// a detached `spawn_blocking` sync from the aborted persist
/// lands first and the rollback sync overwrites it — never
/// the reverse.
struct QueueMutationGuard {
    core: AgentsCore,
    agent_id: String,
    rollback: QueueRollback,
    runtime: Option<tokio::runtime::Handle>,
    armed: bool,
}

enum QueueRollback {
    /// A withdrawn row goes back at its old position.
    Withdrawn { pos: usize, row: QueuedMessage },
    /// A newly admitted row is withdrawn again — unless its
    /// receipt claim landed (the detached claim+sync can
    /// commit after the abort): then the row is claimed work
    /// and stays, held, instead of leaving an `admitted`
    /// receipt whose prompt no longer exists anywhere.
    Admitted {
        message_id: String,
        /// Whether this call inserted the row (an idempotent
        /// re-admit of an existing row owns no rollback).
        inserted: bool,
        has_receipt: bool,
    },
    /// A promote/interrupt reopened (or restamped a row in)
    /// the queue but its drain never settled: restore the
    /// row's previous behaviour when known and hold the
    /// queue, so a reopened queue is never left with no
    /// drain owning it.
    Promote {
        message_id: Option<String>,
        previous_behavior: Option<ActiveTurnBehavior>,
    },
}

impl QueueMutationGuard {
    fn new(core: &AgentsCore, agent_id: &str, rollback: QueueRollback) -> Self {
        QueueMutationGuard {
            core: core.clone(),
            agent_id: agent_id.to_string(),
            rollback,
            runtime: tokio::runtime::Handle::try_current().ok(),
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for QueueMutationGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let Some(handle) = self
            .runtime
            .take()
            .or_else(|| tokio::runtime::Handle::try_current().ok())
        else {
            return;
        };
        let core = self.core.clone();
        let agent_id = self.agent_id.clone();
        let rollback = std::mem::replace(
            &mut self.rollback,
            QueueRollback::Admitted {
                message_id: String::new(),
                inserted: false,
                has_receipt: false,
            },
        );
        eprintln!(
            "warning: queue mutation for agent {agent_id} dropped before settling; \
             rolling back"
        );
        handle.spawn(async move {
            // Serialize with admission/persist callers, then
            // check the receipt (admitted arm) only after the
            // sync gate inside the persist below would have
            // waited out a detached claim: acquiring the
            // persist lock here is not enough on its own, so
            // the receipt check runs under the sync gate via
            // `queue_sync_gate` permit held across check +
            // mutate + persist.
            let _persist_guard = core.inner.queue_persist_lock.lock().await;
            let _sync_permit = core
                .inner
                .queue_sync_gate
                .clone()
                .acquire_owned()
                .await
                .expect("queue sync gate closed");
            let mut changed = false;
            match rollback {
                QueueRollback::Withdrawn { pos, row } => {
                    let mut queues = core.inner.queues.lock().await;
                    if let Some(q) = queues.get_mut(&agent_id) {
                        if !q.peek_all().iter().any(|m| m.message_id == row.message_id) {
                            q.insert_at(pos, row);
                            changed = true;
                        }
                    }
                }
                QueueRollback::Admitted {
                    message_id,
                    inserted,
                    has_receipt,
                } => {
                    if !inserted {
                        return;
                    }
                    // Did the claim land? The sync permit above
                    // waited out the detached claim+sync, and
                    // the claim record is written inside that
                    // blocking closure, so the in-process claim
                    // set is authoritative here. A receipt
                    // claimed by an earlier call for the same
                    // id also reads claimed — keeping the row
                    // held is the safe side either way.
                    let claimed = has_receipt
                        && core
                            .inner
                            .receipt_claims
                            .lock()
                            .expect("receipt claims lock poisoned")
                            .contains(&(
                                PROMPT_RECEIPT_NAMESPACE.to_string(),
                                agent_id.clone(),
                                message_id.clone(),
                            ));
                    let mut queues = core.inner.queues.lock().await;
                    if let Some(q) = queues.get_mut(&agent_id) {
                        if claimed {
                            // Claimed work stays queued and held:
                            // no drain was spawned for it, and a
                            // retry answers duplicate against the
                            // receipt, so an operator/direct
                            // prompt reopens it deliberately.
                            if q.peek_all().iter().any(|m| m.message_id == message_id) {
                                q.set_dispatching(&message_id, false);
                                q.hold();
                                changed = true;
                            }
                        } else if q.withdraw(&message_id).is_some() {
                            changed = true;
                        }
                    }
                }
                QueueRollback::Promote {
                    message_id,
                    previous_behavior,
                } => {
                    let mut queues = core.inner.queues.lock().await;
                    if let Some(q) = queues.get_mut(&agent_id) {
                        if let (Some(message_id), Some(previous)) = (&message_id, previous_behavior)
                        {
                            q.set_behavior(message_id, previous);
                        }
                        q.hold();
                        changed = true;
                    }
                }
            }
            // Always re-persist, even when the in-memory
            // rollback found nothing to change: the detached
            // sync from the aborted persist may have landed
            // the mutated snapshot durably, and this sync
            // (ordered after it by the gate permit) is what
            // overwrites it with the rolled-back queue.
            let _ = changed;
            {
                // The sync permit is already held: persist
                // through the locked arm that takes it, so the
                // rollback sync cannot be overtaken by (or
                // deadlock against) the gate.
                let _ = core
                    .persist_queue_locked_with_permit(&agent_id, None, _sync_permit)
                    .await;
                core.publish_queue_changed(&agent_id);
            }
        });
    }
}

/// Test seam: blocks the first queue persist/claim sync that
/// reaches its blocking closure until released, so a test can
/// abort the owning future at the persist await and then let
/// the detached `spawn_blocking` commit land. One-shot: later
/// syncs (the abort cleanup's own persist) pass through.
#[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
struct QueuePersistTestGate {
    claimed: AtomicBool,
    state: std::sync::Mutex<(bool, bool)>, // (entered, released)
    condvar: std::sync::Condvar,
}

impl QueuePersistTestGate {
    #[cfg(test)]
    fn new() -> Self {
        QueuePersistTestGate {
            claimed: AtomicBool::new(false),
            state: std::sync::Mutex::new((false, false)),
            condvar: std::sync::Condvar::new(),
        }
    }

    #[cfg(test)]
    fn entered(&self) -> bool {
        self.state.lock().unwrap().0
    }

    #[cfg(test)]
    fn release(&self) {
        self.state.lock().unwrap().1 = true;
        self.condvar.notify_all();
    }

    /// Blocking-closure side: the first sync to arrive waits
    /// for release; every later sync returns immediately.
    fn block_once(&self) {
        if self.claimed.swap(true, Ordering::SeqCst) {
            return;
        }
        let mut state = self.state.lock().unwrap();
        state.0 = true;
        while !state.1 {
            state = self.condvar.wait(state).unwrap();
        }
    }
}

/// Cleanup for a turn whose owning future never settles it:
/// dropping/aborting `run_agent` (daemon RPC task abort, embedder
/// timeout, panic) used to detach the spawned provider task —
/// `JoinHandle` drop does not abort — and leave the machine and
/// record in `running` forever, so every later turn refused with
/// an invalid transition. Installed as soon as the turn opens in
/// the state machine and disarmed only after the normal settle
/// sequence (machine, record status, error/persistence, parent
/// notice) completes. On drop while armed it aborts the provider
/// task synchronously, then spawns the async settle on the
/// runtime handle captured at construction (drop may happen
/// outside the runtime). The settle runs under the per-agent op
/// lock and is generation-checked, so a newer turn, archive, or
/// delete that already owns the agent is never overwritten; a
/// session whose run future was aborted is evicted and closed
/// (its transport receiver is gone, like the budget-abort path),
/// so the next turn resumes/creates fresh.
struct TurnOutcome {
    success: bool,
    error: Option<String>,
    code: Option<String>,
}

struct TurnAbortGuard {
    core: AgentsCore,
    agent_id: String,
    turn_generation: u64,
    core_generation: u64,
    session: Arc<dyn AgentSession>,
    provider_abort: Option<tokio::task::AbortHandle>,
    provider_finished: bool,
    session_unusable: bool,
    outcome: Option<TurnOutcome>,
    runtime: Option<tokio::runtime::Handle>,
    armed: bool,
}

impl TurnAbortGuard {
    fn new(
        core: &AgentsCore,
        agent_id: &str,
        turn_generation: u64,
        core_generation: u64,
        session: Arc<dyn AgentSession>,
    ) -> Self {
        TurnAbortGuard {
            core: core.clone(),
            agent_id: agent_id.to_string(),
            turn_generation,
            core_generation,
            session,
            provider_abort: None,
            provider_finished: false,
            session_unusable: false,
            outcome: None,
            runtime: tokio::runtime::Handle::try_current().ok(),
            armed: true,
        }
    }

    fn set_provider_abort(&mut self, abort: tokio::task::AbortHandle) {
        self.provider_abort = Some(abort);
    }

    fn mark_provider_finished(&mut self) {
        self.provider_finished = true;
    }

    fn mark_session_unusable(&mut self) {
        self.session_unusable = true;
    }

    fn set_outcome(&mut self, success: bool, error: Option<String>, code: Option<String>) {
        self.outcome = Some(TurnOutcome {
            success,
            error,
            code,
        });
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for TurnAbortGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if !self.provider_finished {
            if let Some(abort) = &self.provider_abort {
                abort.abort();
            }
        }
        let Some(handle) = self
            .runtime
            .take()
            .or_else(|| tokio::runtime::Handle::try_current().ok())
        else {
            return;
        };
        let core = self.core.clone();
        let agent_id = self.agent_id.clone();
        let turn_generation = self.turn_generation;
        let core_generation = self.core_generation;
        let session = self.session.clone();
        let session_unusable = self.session_unusable || !self.provider_finished;
        let TurnOutcome {
            success,
            error,
            code,
        } = self.outcome.take().unwrap_or_else(|| TurnOutcome {
            success: false,
            error: Some("turn aborted before it settled".to_string()),
            code: Some("turn_aborted".to_string()),
        });
        eprintln!(
            "warning: turn for agent {agent_id} dropped before settling; \
             aborting provider task and settling the agent"
        );
        handle.spawn(async move {
            // Serialize against the next turn / archive / delete
            // for this agent: the aborted caller held this lock,
            // so cleanup either wins it first (and settles before
            // anyone else proceeds) or finds the state already
            // owned by whoever took it next.
            let lock = core.agent_op_lock(&agent_id).await;
            let _op_guard = lock.lock().await;
            let settled = {
                let mut machines = core.inner.machines.lock().await;
                match machines.get_mut(&agent_id) {
                    Some(machine) if machine.run_generation == turn_generation => {
                        match machine.status {
                            AgentStatus::Running => machine.settle_turn(turn_generation, success),
                            // The normal path settled the machine
                            // and was dropped before the record
                            // caught up: finish that settle below.
                            AgentStatus::Idle if success => true,
                            AgentStatus::Error if !success => true,
                            _ => false,
                        }
                    }
                    _ => false,
                }
            };
            // Even when a newer turn already owns the agent,
            // this turn's unanswered permissions are stale;
            // the generation scope keeps the newer turn's.
            core.clear_pending_permissions(
                &agent_id,
                Some(turn_generation),
                "turn ended without a permission response",
            )
            .await;
            if !settled {
                return;
            }
            if session_unusable {
                let evicted = {
                    let mut sessions = core.inner.sessions.lock().await;
                    match sessions.get(&agent_id) {
                        Some(current) if Arc::ptr_eq(current, &session) => {
                            sessions.remove(&agent_id)
                        }
                        _ => None,
                    }
                };
                if let Some(evicted) = evicted {
                    let _ = evicted.close().await;
                }
            }
            let record_running = {
                let owned_id = agent_id.clone();
                core.registry_read(move |registry| {
                    registry
                        .get(&owned_id)
                        .map(|record| record.last_status == AgentStatus::Running)
                })
                .await
            };
            if record_running.is_some() {
                // One blocking operation for the whole settle:
                // status save, then error/persistence save,
                // under one std lock hold, so a concurrent
                // snapshot never observes the settled status
                // without its error fields.
                let owned_id = agent_id.clone();
                let owned_error = error.clone();
                let owned_code = code.clone();
                let owned_session = session.clone();
                let bus = core.inner.bus.clone();
                core.registry_blocking(move |registry| {
                    if record_running == Some(true) {
                        let status = if success {
                            AgentStatus::Idle
                        } else {
                            AgentStatus::Error
                        };
                        let attention = if success {
                            AttentionReason::Finished
                        } else {
                            AttentionReason::Error
                        };
                        let _ =
                            registry_set_status(registry, &bus, &owned_id, status, Some(attention));
                    }
                    if let Some(record) = registry.get_mut(&owned_id) {
                        let mut changed = false;
                        if let Some(error) = &owned_error {
                            record.last_error = Some(error.clone());
                            record.last_error_code =
                                Some(owned_code.clone().unwrap_or_else(|| "turn_failed".into()));
                            changed = true;
                        }
                        if let Some(handle) = owned_session.describe_persistence() {
                            record.persistence = Some(handle);
                            changed = true;
                        }
                        if changed {
                            let snapshot = record.clone();
                            let _ = registry.save(&snapshot);
                        }
                    }
                })
                .await;
            }
            // A stop+restart superseded this epoch: settle the
            // agent (above) but do not wake a parent in the new
            // epoch for a turn it never saw run. The generation
            // is rechecked inside the notify spawn, closing the
            // check-then-spawn window this site used to have.
            core.notify_parent_finished(&agent_id, success, core_generation);
        });
    }
}

/// Removes a schedule id from `schedule_running` on drop, so a
/// panicking or aborted run task cannot wedge the schedule.
struct ScheduleRunningGuard {
    set: Arc<std::sync::Mutex<HashSet<String>>>,
    id: String,
}

impl Drop for ScheduleRunningGuard {
    fn drop(&mut self) {
        if let Ok(mut set) = self.set.lock() {
            set.remove(&self.id);
        }
    }
}

/// Outcome of one schedule file operation run on the
/// blocking pool (flock + reload + persist/remove); the
/// caller applies the map update under `schedules_io`.
enum ScheduleBlockingOutcome {
    /// Run recorded and persisted; fire it.
    Claimed(Schedule, String, ScheduleRunningGuard),
    /// Fresh on-disk record replaces the map entry (settled
    /// completed, not actually due, or outcome merged).
    Refresh(Schedule),
    /// Record gone on disk; drop the map entry.
    Remove,
    /// Nothing to fire or refresh this tick.
    Skip,
}

/// State guarded by `schedules_io` (the lock itself serializes
/// schedule file IO; this rides along so tick bookkeeping
/// needs no second lock and cannot race a load).
#[derive(Default)]
struct ScheduleIoState {
    /// Stat-only fingerprint of the schedules directory as it
    /// was *before* the last successful load parsed it. A tick
    /// whose fingerprint still matches skips re-reading and
    /// re-parsing every schedule file; any external create /
    /// edit / delete changes it and is picked up that tick.
    /// In-process writes deliberately do not refresh it (an
    /// external edit racing the refresh could be marked seen
    /// without entering the map): they cost one reparse on the
    /// next tick, which then re-arms the skip. `None` forces
    /// the next load to parse (start, reload, load failure).
    loaded_fingerprint: Option<u64>,
    /// Last run-claim prune, monotonic so wall-clock jumps and
    /// caller-supplied tick times cannot make the claims-dir
    /// scan run more than hourly. Claims only dedupe a
    /// `scheduled_for` a week old, so an hourly scan is ample;
    /// scanning on every 15s tick walked every retained claim
    /// file four times a minute.
    last_claims_prune: Option<std::time::Instant>,
}

impl ScheduleIoState {
    /// Reserve a claims prune if the hourly budget allows it.
    /// Reserving under `schedules_io` keeps concurrent ticks
    /// from both scanning; a failed scan still counts, since
    /// pruning is best-effort housekeeping on week-old files.
    fn take_claims_prune(&mut self, now: std::time::Instant) -> bool {
        const PRUNE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60 * 60);
        match self.last_claims_prune {
            Some(last) if now.duration_since(last) < PRUNE_INTERVAL => false,
            _ => {
                self.last_claims_prune = Some(now);
                true
            }
        }
    }
}

/// Stat-only fingerprint of the schedules directory: every
/// `*.json` entry's name, length, mtime, birth time, and (on
/// Unix) device/inode, so an atomic-rename external edit is
/// seen even at the same length and mtime granularity. No
/// file contents are read. A missing directory, an unreadable
/// directory/entry, and a vanished entry each hash as distinct
/// sentinels, so creation, deletion, and recovery from an
/// unreadable state all change the fingerprint. Non-JSON
/// entries (`.claims/`, lock files, temp files) are ignored,
/// matching the loader.
fn schedules_disk_fingerprint(dir: &Path) -> u64 {
    fn mix(hash: &mut u64, bytes: &[u8]) {
        for byte in bytes {
            *hash ^= u64::from(*byte);
            *hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            mix(&mut hash, b"no-schedules-dir");
            return hash;
        }
        Err(e) => {
            mix(&mut hash, b"unreadable-schedules-dir");
            mix(&mut hash, format!("{:?}", e.kind()).as_bytes());
            return hash;
        }
    };
    let mut names: Vec<std::ffi::OsString> = Vec::new();
    for entry in entries {
        match entry {
            Ok(entry) => {
                if entry.path().extension().and_then(|e| e.to_str()) == Some("json") {
                    names.push(entry.file_name());
                }
            }
            Err(_) => mix(&mut hash, b"unreadable-entry"),
        }
    }
    names.sort();
    for name in &names {
        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStrExt;
            mix(&mut hash, name.as_os_str().as_bytes());
        }
        #[cfg(not(unix))]
        mix(&mut hash, name.to_string_lossy().as_bytes());
        // `metadata` follows symlinks, like the loader's read.
        match std::fs::metadata(dir.join(name)) {
            Ok(meta) => {
                mix(&mut hash, &meta.len().to_le_bytes());
                let nanos = meta
                    .modified()
                    .ok()
                    .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                    .map(|d| d.as_nanos())
                    .unwrap_or(0);
                mix(&mut hash, &nanos.to_le_bytes());
                // Birth time where the platform reports it:
                // an atomic replace mints a new file even where
                // inode is unavailable (Windows).
                let created = meta
                    .created()
                    .ok()
                    .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                    .map(|d| d.as_nanos())
                    .unwrap_or(0);
                mix(&mut hash, &created.to_le_bytes());
                mix(
                    &mut hash,
                    &[u8::from(meta.is_file()), u8::from(meta.is_dir())],
                );
                #[cfg(unix)]
                {
                    use std::os::unix::fs::MetadataExt;
                    mix(&mut hash, &meta.dev().to_le_bytes());
                    mix(&mut hash, &meta.ino().to_le_bytes());
                }
            }
            Err(_) => mix(&mut hash, b"absent"),
        }
    }
    hash
}

/// Shutdown signal for one start epoch's periodic background
/// workers (WAL checkpoint, schedule ticker, idle collector).
/// The workers hold only a `Weak<Inner>` plus this token, never
/// a strong `AgentsCore` clone: a strong clone in an endless
/// loop would keep `Inner` alive forever after the embedder
/// dropped its last handle without `stop()`, and the schedule
/// ticker would keep firing. `stop()`, a failed start, and
/// `Inner`'s drop (last clone gone) signal the token, which
/// interrupts the workers' sleeps so they exit promptly instead
/// of lingering for a whole interval. A restart mints a fresh
/// token, so signalling one epoch never kills the next.
struct WorkerShutdown {
    stopped: AtomicBool,
    notify: tokio::sync::Notify,
}

impl WorkerShutdown {
    fn new() -> Arc<Self> {
        Arc::new(WorkerShutdown {
            stopped: AtomicBool::new(false),
            notify: tokio::sync::Notify::new(),
        })
    }

    fn signal(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::SeqCst)
    }

    async fn wait(&self) {
        loop {
            if self.is_stopped() {
                return;
            }
            let notified = self.notify.notified();
            tokio::pin!(notified);
            // Register before rechecking the flag: a signal
            // landing between the first check and registration
            // is caught by the second check, one landing after
            // wakes the registered waiter.
            if notified.as_mut().enable() {
                return;
            }
            if self.is_stopped() {
                return;
            }
            notified.await;
        }
    }

    /// Sleep for `duration`; `false` when shutdown interrupted
    /// the sleep (or had already been signalled), so the worker
    /// loop exits instead of doing another round of work.
    async fn sleep(&self, duration: std::time::Duration) -> bool {
        tokio::select! {
            _ = tokio::time::sleep(duration) => !self.is_stopped(),
            _ = self.wait() => false,
        }
    }
}

/// One core-side pending permission request, scoped to the
/// turn that raised it. Providers clear their own pending list
/// at turn end / interrupt / respawn without emitting
/// `PermissionResolved`, so the core entry must not outlive
/// its turn: the generation lets a settle drain exactly the
/// requests its turn (or an earlier, already-settled one)
/// raised, never a concurrently starting next turn's.
struct PendingPermission {
    turn_generation: u64,
    turn_id: Option<String>,
    request: crate::provider::AgentPermissionRequest,
}

/// One archive cascade's parent->children snapshot, built in a
/// single registry pass (`AgentRegistry::children_map`) instead
/// of a `children_of` scan+sort per descendant. Children are
/// `(id, workspace_id, has_open_tab)` in `children_of` order,
/// archived children excluded at snapshot time; `workspaces`
/// carries every record's workspace (archived included) for the
/// cross-workspace detach compare and the not-found check.
struct ArchiveCascade {
    children: HashMap<String, Vec<(String, Option<String>, bool)>>,
    workspaces: HashMap<String, Option<String>>,
}

struct Inner {
    config: CoreConfig,
    /// Single writer for `config.json`; its launch snapshot is
    /// taken here, at core construction (daemon launch), which
    /// is when listen/provider-registry resolution reads the
    /// same file (docs/data-model.md §2).
    config_store: Arc<DaemonConfigStore>,
    /// Agent registry behind two locks: `registry_order`
    /// (tokio) serializes async callers — the write guard is
    /// held across the `spawn_blocking` await in
    /// `registry_blocking`, so ordering is unchanged — and
    /// the std rwlock lets the registry itself move to a
    /// blocking thread by `Arc` clone instead of being
    /// taken out of the core. The `Arc` sits outside the
    /// tokio lock so the sync `snapshot`/`list_snapshots`
    /// reads can take the std lock directly: they wait out
    /// an in-flight blocking save instead of reporting the
    /// agent missing / the list empty for its whole flock
    /// wait, which the held-across-await tokio guard would
    /// otherwise make observable.
    registry: Arc<std::sync::RwLock<AgentRegistry>>,
    registry_order: RwLock<()>,
    timelines: TimelineStore,
    #[cfg(feature = "sqlite")]
    sqlite_timeline: Mutex<Option<Arc<std::sync::Mutex<crate::store::SqliteTimeline>>>>,
    projections: Mutex<HashMap<String, TimelineProjection>>,
    /// Per-agent timeline-append lock: serializes one agent's
    /// durable append + mirror fold (seq assignment, JSONL
    /// seed scan, write+sync) without holding the global
    /// `projections` mutex across blocking IO, so one agent's
    /// slow disk no longer stalls every other agent's appends
    /// and snapshots. Weak entries pruned on access, like
    /// `op_locks`. Delete/discard/retire take the same lock
    /// around their mirror+durable teardown/rebuild, so an
    /// in-flight append cannot resurrect a removed timeline
    /// or overwrite a rewound mirror. Lock order is always
    /// `op_locks` (when held by the caller) → this → the
    /// brief `projections` lock; nothing acquires an op lock
    /// while holding this one.
    timeline_locks: Mutex<HashMap<String, Weak<Mutex<()>>>>,
    machines: Mutex<HashMap<String, ManagedAgent>>,
    sessions: Mutex<HashMap<String, Arc<dyn AgentSession>>>,
    /// Client instance that created each live session, by
    /// agent id: retired-client pruning is per instance, not
    /// per provider id — a long-lived session from the newest
    /// client must not keep every older retired instance (and
    /// its serve child) alive across repeated reloads.
    /// Entries for ids no longer in `sessions` are ignored
    /// and cleaned by prune.
    session_clients: Mutex<HashMap<String, Arc<dyn AgentClient>>>,
    /// Config fingerprint of the provider registry the live
    /// session was created under, by agent id (`None` =
    /// unknown/manual registration). A registry replace
    /// whose fingerprint for the session's provider differs
    /// evicts the session once idle (mid-turn/pending at
    /// replace time evicts at the next `ensure_session`),
    /// so a same-id config change respawns with the new
    /// env/command/models instead of serving the old
    /// process indefinitely. Entries for ids no longer in
    /// `sessions` are cleaned by prune, like
    /// `session_clients`.
    session_fingerprints: Mutex<HashMap<String, Option<String>>>,
    queues: Mutex<HashMap<String, MessageQueue>>,
    /// Serializes queue snapshot+persist so a stale snapshot taken
    /// before a concurrent admission cannot overwrite the newer
    /// durable queue (the write itself was already serialized by
    /// the sqlite lock; the snapshot was not).
    queue_persist_lock: Mutex<()>,
    /// One-permit gate for the durable queue sync itself. The
    /// permit is acquired before the snapshot and moved into
    /// the `spawn_blocking` closure, so it is released only
    /// when the sync actually lands — aborting the persist
    /// future cannot release it early and let a later sync
    /// (an abort cleanup's rollback persist, a drain's batch
    /// removal) be overwritten by the detached sync landing
    /// after it. Lock order: `queue_persist_lock` -> this ->
    /// the sqlite store lock; nothing takes them in reverse.
    queue_sync_gate: Arc<Semaphore>,
    /// Test seam (see `QueuePersistTestGate`): when installed,
    /// the next queue persist/claim sync blocks in its
    /// blocking closure until the test releases it.
    #[cfg(test)]
    queue_persist_test_gate: std::sync::Mutex<Option<Arc<QueuePersistTestGate>>>,
    /// Fingerprint of each agent's queue+held as of the last
    /// *successful* durable sync in this process, so a persist
    /// with nothing changed (interrupt/rewind reopen paths
    /// re-persist after reopening an already-open queue) skips
    /// the whole-queue replace instead of rewriting every row.
    /// In-memory only and cleared on queue restore: the first
    /// persist after a restart always writes, preserving the
    /// restore re-sync (unknown/archived rows cleared,
    /// dispatching rows rewritten as queued). A failed persist
    /// records nothing, so the next call retries the sync.
    queue_persisted_fingerprints: Arc<std::sync::Mutex<HashMap<String, u64>>>,
    /// Set when the durable queue store was expected (writable
    /// start) but could not be opened, or persisted queues could
    /// not be loaded (corrupt row/db). While set, queue
    /// persistence is frozen/fail-closed: admission must not ack
    /// a volatile-only queued message, and an empty in-memory
    /// mirror must never overwrite the persisted rows we failed
    /// to read. Timeline JSONL fallback is unaffected.
    queue_store_error: Mutex<Option<String>>,
    /// Batches currently dispatching to the provider, by agent.
    /// `take_dispatch_batch` removes a batch from the queue before
    /// dispatch, so this is what keeps dispatching rows visible in
    /// [`AgentsCore::queue_snapshot`] and refused by
    /// withdraw/promote until the batch settles or returns.
    dispatching: Mutex<HashMap<String, Vec<QueuedMessage>>>,
    /// Per-agent queue mutation version for cursor sync; bumped
    /// by every `publish_queue_changed`. Versions come from the
    /// process-global `queue_version_counter`, never a per-agent
    /// count, so an entry pruned on agent delete/removal and
    /// later recreated can never re-issue a cursor a client
    /// already holds (which would wrongly answer `unchanged`).
    /// Process-scoped: the epoch in the cursor invalidates
    /// cursors across restarts.
    queue_versions: std::sync::Mutex<HashMap<String, u64>>,
    queue_version_counter: AtomicU64,
    queue_epoch: String,
    /// Prompt receipts claimed by this process
    /// `(namespace, scope_id, key)`. A `dispatching` receipt in
    /// this set is a live in-process dispatch (a duplicate is
    /// acknowledged, not resubmitted); a `dispatching` receipt
    /// absent from it was left by a previous process and its
    /// outcome is unknown. Entries leave on completion/rollback.
    receipt_claims: Arc<std::sync::Mutex<HashSet<(String, String, String)>>>,
    /// Test seam: when set, the next running-agent steer
    /// admission's receipt transition reports `Ok(false)`
    /// (receipt not in `admitted`), exercising the fail-closed
    /// path that otherwise needs a concurrent settler racing
    /// the claim.
    #[cfg(test)]
    fail_next_steer_receipt_transition: AtomicBool,
    /// Serializes idempotent creation in this process so
    /// concurrent retries share one operation (docs/hub.md).
    creation_lock: Mutex<()>,
    /// Per-agent operation lock: serializes turn dispatch (run +
    /// queue drain, provider-switch execution) against archive /
    /// close / delete for the same agent, so a switch can never
    /// swap the record/session under a running turn or an archive
    /// in flight. Weak entries, pruned on access: the lock lives
    /// exactly as long as some caller holds it (holder or
    /// waiter), so the map cannot grow one entry per agent id
    /// ever dispatched. A fresh lock is only minted when no
    /// holder/waiter remains, which is exactly when minting one
    /// cannot split the critical section.
    op_locks: Mutex<HashMap<String, Weak<Mutex<()>>>>,
    /// Per-workspace archive lane (docs/agent-lifecycle.md):
    /// archive and undo/restore for one workspace serialize in
    /// arrival order across every connection; an undo arriving
    /// while an archive runs aborts it at its next checkpoint.
    /// Weak entries pruned on access, like `op_locks`: a lane
    /// (and its arrival-seq state, only ever compared among
    /// concurrent holders) dies with its last holder instead of
    /// accumulating one entry per workspace id ever archived.
    workspace_lanes: Mutex<HashMap<String, Weak<WorkspaceLane>>>,
    /// In-flight session creations per provider (see
    /// [`SessionCreationGuard`]).
    session_creations: Arc<std::sync::Mutex<HashMap<String, usize>>>,
    pending_permissions: Mutex<HashMap<String, Vec<PendingPermission>>>,
    /// Fresh-idle-hour clocks for idle collection
    /// (docs/agent-lifecycle.md): when a sweep finds an
    /// otherwise-collectible agent blocked by protected work or
    /// a provider veto, collection is deferred until this
    /// instant — protected work finishing starts a fresh idle
    /// hour instead of collecting on the pre-block timestamp.
    /// In-memory: a restart re-derives eligibility from the
    /// record's activity timestamp.
    idle_collect_not_before: Mutex<HashMap<String, DateTime<Utc>>>,
    /// Workspace registry behind two locks: the outer tokio
    /// mutex serializes async callers (held across the
    /// `spawn_blocking` await in `workspace_blocking`, so
    /// ordering is unchanged), the inner std mutex lets the
    /// registry itself move to a blocking thread by `Arc`
    /// clone instead of being taken out of the core.
    workspaces: Mutex<Arc<std::sync::Mutex<WorkspaceRegistry>>>,
    /// Coalesces `refresh_external_state` and remembers the
    /// last disk fingerprint it merged, so repeated
    /// agent/workspace list reads stat the registry files
    /// instead of re-reading and re-parsing every record.
    external_refresh: Mutex<Option<u64>>,
    observations: Mutex<HashMap<String, crate::file_observer::WorkspaceObservation>>,
    schedules: Mutex<HashMap<String, Schedule>>,
    /// Serializes schedule file IO in this process (load /
    /// mutate / delete / tick record + completion) so a reload
    /// cannot replace the map with a pre-mutation snapshot.
    /// Cross-process, each schedule file additionally takes its
    /// sibling flock across reload -> mutate -> rename.
    schedules_io: Mutex<ScheduleIoState>,
    /// Schedule ids with a run currently executing in this
    /// process: a due tick skips instead of overlapping runs of
    /// the same schedule (a 1ms cadence must not spawn an agent
    /// per ticker interval). In-process only, so a crash cannot
    /// leave a schedule permanently blocked by a stale Running
    /// record.
    schedule_running: Arc<std::sync::Mutex<HashSet<String>>>,
    providers: RwLock<ProviderRegistry>,
    /// Clients retired by a registry replace (provider
    /// removed/disabled, or same id rebuilt from new config)
    /// that still back live sessions or an in-flight session
    /// creation. Their shared resources (OpenCode serve) may
    /// still serve those sessions, so they shut down only once
    /// a later replace finds no live session for the provider
    /// (see `prune_retired_clients`), or at core stop —
    /// without this a removed provider's serve orphaned on
    /// daemon shutdown, and with replace-time shutdown alone
    /// it leaked for the whole process lifetime.
    retired_clients: Mutex<Vec<Arc<dyn AgentClient>>>,
    bus: EventBus,
    lifecycle: std::sync::Mutex<LifecycleState>,
    /// Held across a whole start or stop (see [`CoreLifecycle`]).
    /// Start/stop are not reentrant: neither may be called from
    /// a session-close/provider-shutdown callback.
    lifecycle_lock: Mutex<()>,
    /// The mode this core was started in; retained after `stop`
    /// so a read-only core can never be upgraded in-process.
    start_mode: std::sync::Mutex<Option<StartMode>>,
    /// The live start epoch's background-worker shutdown token
    /// (see [`WorkerShutdown`]); taken and signalled by `stop`,
    /// a failed start, and `Inner`'s drop.
    worker_shutdown: std::sync::Mutex<Option<Arc<WorkerShutdown>>>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        // The last `AgentsCore` clone is gone (the periodic
        // workers hold only `Weak<Inner>`, so they cannot be
        // what kept this alive): wake them out of their sleeps
        // so they exit now instead of at their next interval.
        // Sessions/providers/observations drop with the fields
        // after this; graceful session/provider shutdown is
        // still `AgentsCore::stop`'s job, not drop's.
        if let Ok(mut token) = self.worker_shutdown.lock() {
            if let Some(token) = token.take() {
                token.signal();
            }
        }
    }
}

/// Dual label write: `agents.<name>` primary + `paseo.<name>`
/// compat alias, so old and new readers both see it.
fn label_insert_both(
    labels: &mut std::collections::HashMap<String, String>,
    name: &str,
    value: String,
) {
    labels.insert(format!("agents.{name}"), value.clone());
    labels.insert(format!("paseo.{name}"), value);
}
fn label_get<'a>(
    labels: &'a std::collections::HashMap<String, String>,
    name: &str,
) -> Option<&'a String> {
    labels
        .get(&format!("agents.{name}"))
        .or_else(|| labels.get(&format!("paseo.{name}")))
}
fn label_remove_both(labels: &mut std::collections::HashMap<String, String>, name: &str) {
    labels.remove(&format!("agents.{name}"));
    labels.remove(&format!("paseo.{name}"));
}

/// Status transition + save + AgentState publish, run inside
/// a `registry_blocking` closure. Settle paths that follow
/// the status save with an error/persistence save call this
/// from the same closure, so the sequence stays atomic
/// against readers (the std lock is held throughout) instead
/// of exposing the intermediate status at a yield point
/// between two blocking operations.
fn registry_set_status(
    registry: &mut AgentRegistry,
    bus: &EventBus,
    id: &str,
    status: AgentStatus,
    attention: Option<AttentionReason>,
) -> Result<()> {
    let record = registry
        .get_mut(id)
        .ok_or_else(|| AgentsError::AgentNotFound(id.to_string()))?;
    record.last_status = status;
    record.last_activity_at = Some(Utc::now());
    if let Some(reason) = attention {
        // Background agents never raise attention.
        if record.background != Some(true) {
            record.requires_attention = Some(true);
            record.attention_reason = Some(reason);
            record.attention_timestamp = Some(Utc::now());
        }
    }
    record.touch();
    let snapshot = record.clone();
    registry.save(&snapshot)?;
    // Published under the registry lock, as before, so
    // AgentState events cannot reorder against saves.
    bus.publish(CoreEvent::AgentState {
        agent_id: id.to_string(),
    });
    Ok(())
}

/// Stat-only fingerprint of the on-disk registries
/// `refresh_external_state` merges: agent record files under
/// `agents/` (one level of project dirs) plus the workspace
/// registry files under `projects/`. Length + mtime per file;
/// a missing file/dir hashes as absent, so creation and
/// deletion both change the fingerprint. Unreadable entries
/// hash their path with a sentinel, which differs from any
/// readable state and forces a real merge attempt.
fn external_state_fingerprint(home: &std::path::Path) -> u64 {
    fn mix(hash: &mut u64, bytes: &[u8]) {
        for byte in bytes {
            *hash ^= u64::from(*byte);
            *hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
    fn mix_file(hash: &mut u64, path: &std::path::Path) {
        mix(hash, path.to_string_lossy().as_bytes());
        match std::fs::metadata(path) {
            Ok(meta) => {
                mix(hash, &meta.len().to_le_bytes());
                let nanos = meta
                    .modified()
                    .ok()
                    .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                    .map(|d| d.as_nanos())
                    .unwrap_or(0);
                mix(hash, &nanos.to_le_bytes());
            }
            Err(_) => mix(hash, b"absent"),
        }
    }
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    let agents_root = home.join("agents");
    let mut files: Vec<std::path::PathBuf> = Vec::new();
    if let Ok(entries) = std::fs::read_dir(&agents_root) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                if let Ok(inner) = std::fs::read_dir(&path) {
                    files.extend(inner.flatten().map(|e| e.path()));
                } else {
                    mix(&mut hash, b"unreadable-dir");
                    mix(&mut hash, path.to_string_lossy().as_bytes());
                }
            } else {
                files.push(path);
            }
        }
    } else {
        mix(&mut hash, b"no-agents-root");
    }
    files.sort();
    for file in &files {
        if file.extension().and_then(|e| e.to_str()) == Some("json") {
            mix_file(&mut hash, file);
        }
    }
    for name in [
        "projects.json",
        "workspaces.json",
        "workspace-labels.json",
        "workspace-labels.transaction.json",
    ] {
        mix_file(&mut hash, &home.join("projects").join(name));
    }
    hash
}

/// Map `items` on up to `threads` scoped threads, preserving
/// input order. Work is split into contiguous chunks; a
/// panicking chunk propagates (the caller's `spawn_blocking`
/// fallback covers it). Small inputs run inline.
fn parallel_map_ordered<T, R, F>(items: Vec<T>, threads: usize, f: F) -> Vec<R>
where
    T: Send,
    R: Send,
    F: Fn(T) -> R + Sync,
{
    let threads = threads.max(1).min(items.len().max(1));
    if threads == 1 {
        return items.into_iter().map(f).collect();
    }
    let chunk = items.len().div_ceil(threads);
    let mut chunks: Vec<Vec<T>> = Vec::new();
    let mut iter = items.into_iter();
    loop {
        let part: Vec<T> = iter.by_ref().take(chunk).collect();
        if part.is_empty() {
            break;
        }
        chunks.push(part);
    }
    std::thread::scope(|scope| {
        let handles: Vec<_> = chunks
            .into_iter()
            .map(|part| scope.spawn(|| part.into_iter().map(&f).collect::<Vec<R>>()))
            .collect();
        let mut out = Vec::new();
        for handle in handles {
            out.extend(handle.join().expect("parallel map chunk panicked"));
        }
        out
    })
}

/// Headless agent orchestration core.
///
/// Clones share one core. Prefer [`AgentsCore::stop`] for
/// teardown (it closes sessions and shuts providers down), but
/// dropping the last clone without stopping does not leak the
/// periodic background workers (WAL checkpoint, schedule
/// ticker, idle collector): they hold only weak references, so
/// the core is freed and the workers exit instead of keeping
/// it alive and firing schedules.
#[derive(Clone)]
pub struct AgentsCore {
    inner: Arc<Inner>,
}

impl AgentsCore {
    pub fn new(config: CoreConfig) -> Self {
        let home = config.home.clone();
        AgentsCore {
            inner: Arc::new(Inner {
                config_store: Arc::new(DaemonConfigStore::new(&home)),
                config,
                registry: Arc::new(std::sync::RwLock::new(AgentRegistry::new(home.clone()))),
                registry_order: RwLock::new(()),
                timelines: TimelineStore::new(home.clone()),
                #[cfg(feature = "sqlite")]
                sqlite_timeline: Mutex::new(None),
                projections: Mutex::new(HashMap::new()),
                timeline_locks: Mutex::new(HashMap::new()),
                machines: Mutex::new(HashMap::new()),
                sessions: Mutex::new(HashMap::new()),
                session_clients: Mutex::new(HashMap::new()),
                session_fingerprints: Mutex::new(HashMap::new()),
                queues: Mutex::new(HashMap::new()),
                queue_persist_lock: Mutex::new(()),
                queue_sync_gate: Arc::new(Semaphore::new(1)),
                #[cfg(test)]
                queue_persist_test_gate: std::sync::Mutex::new(None),
                queue_persisted_fingerprints: Arc::new(std::sync::Mutex::new(HashMap::new())),
                queue_store_error: Mutex::new(None),
                dispatching: Mutex::new(HashMap::new()),
                queue_versions: std::sync::Mutex::new(HashMap::new()),
                queue_version_counter: AtomicU64::new(0),
                queue_epoch: uuid::Uuid::new_v4().simple().to_string(),
                receipt_claims: Arc::new(std::sync::Mutex::new(HashSet::new())),
                #[cfg(test)]
                fail_next_steer_receipt_transition: AtomicBool::new(false),
                creation_lock: Mutex::new(()),
                op_locks: Mutex::new(HashMap::new()),
                workspace_lanes: Mutex::new(HashMap::new()),
                session_creations: Arc::new(std::sync::Mutex::new(HashMap::new())),
                pending_permissions: Mutex::new(HashMap::new()),
                idle_collect_not_before: Mutex::new(HashMap::new()),
                workspaces: Mutex::new(Arc::new(std::sync::Mutex::new(WorkspaceRegistry::new(
                    home.clone(),
                )))),
                external_refresh: Mutex::new(None),
                observations: Mutex::new(HashMap::new()),
                schedules: Mutex::new(HashMap::new()),
                schedules_io: Mutex::new(ScheduleIoState::default()),
                schedule_running: Arc::new(std::sync::Mutex::new(HashSet::new())),
                providers: RwLock::new(ProviderRegistry::new()),
                retired_clients: Mutex::new(Vec::new()),
                bus: EventBus::new(),
                lifecycle: std::sync::Mutex::new(LifecycleState {
                    phase: CoreLifecycle::Stopped,
                    generation: 0,
                }),
                lifecycle_lock: Mutex::new(()),
                start_mode: std::sync::Mutex::new(None),
                worker_shutdown: std::sync::Mutex::new(None),
            }),
        }
    }

    /// Run one synchronous workspace-registry operation on
    /// the blocking pool. Every registry mutator (and load /
    /// external refresh) does sync file IO inline: the
    /// cross-process `projects/registry.lock` flock wait
    /// (up to 10s behind a wedged holder), re-reading up to
    /// four registry files, and atomic writes with fsync
    /// (label transactions write up to four files). None of
    /// that may pin an async worker. The outer tokio guard
    /// is held across the await, so operations keep their
    /// previous global serialization and ordering; only the
    /// worker is freed. The closure must not call back into
    /// the core (it would deadlock on the held guard).
    ///
    /// Cancellation caveat: dropping this future releases
    /// the tokio guard while the blocking operation still
    /// runs to completion (`spawn_blocking` cannot be
    /// cancelled), so the caller loses the result but the
    /// mutation may still land. The inner std mutex then
    /// serializes every later registry operation behind the
    /// dropped one, so data and apply order are preserved.
    async fn workspace_blocking<T, F>(&self, op: F) -> T
    where
        F: FnOnce(&mut WorkspaceRegistry) -> T + Send + 'static,
        T: Send + 'static,
    {
        let guard = self.inner.workspaces.lock().await;
        let registry = guard.clone();
        let result = tokio::task::spawn_blocking(move || {
            let mut registry = registry.lock().expect("workspace registry lock poisoned");
            op(&mut registry)
        })
        .await
        .expect("workspace blocking task panicked");
        drop(guard);
        result
    }

    /// In-memory workspace-registry read: the std lock is
    /// taken briefly under the tokio guard, inline on the
    /// async worker. Contention on the std lock is only
    /// possible after a dropped `workspace_blocking` future
    /// (see its caveat); that case waits on the blocking
    /// pool instead of pinning the worker behind the
    /// orphaned operation's flock wait.
    async fn workspace_read<T, F>(&self, op: F) -> T
    where
        F: FnOnce(&WorkspaceRegistry) -> T + Send + 'static,
        T: Send + 'static,
    {
        let guard = self.inner.workspaces.lock().await;
        let registry = guard.clone();
        match registry.try_lock() {
            Ok(registry) => return op(&registry),
            Err(std::sync::TryLockError::Poisoned(_)) => {
                panic!("workspace registry lock poisoned")
            }
            Err(std::sync::TryLockError::WouldBlock) => {}
        }
        let result = tokio::task::spawn_blocking(move || {
            let registry = registry.lock().expect("workspace registry lock poisoned");
            op(&registry)
        })
        .await
        .expect("workspace read task panicked");
        drop(guard);
        result
    }

    /// Run one synchronous agent-registry operation on the
    /// blocking pool. Every registry mutator (insert / save /
    /// remove) takes the per-record `record_lock` flock (up
    /// to 10s behind a wedged holder), re-reads the disk
    /// record, and persists with an atomic fsync write; load
    /// and merge scan every project dir and record file (up
    /// to 4MiB each), with quarantine/migration renames on
    /// load. This is the hottest path in the core (every
    /// status transition saves), and none of it may pin an
    /// async worker. The outer tokio write guard is held
    /// across the await, so operations keep their previous
    /// global serialization and ordering; only the worker
    /// is freed. The closure must not call back into the
    /// core (it would deadlock on the held guard).
    ///
    /// Cancellation caveat: dropping this future releases
    /// the tokio guard while the blocking operation still
    /// runs to completion (`spawn_blocking` cannot be
    /// cancelled), so the caller loses the result but the
    /// mutation may still land. The inner std rwlock then
    /// serializes every later registry operation behind the
    /// dropped one, so data and apply order are preserved.
    async fn registry_blocking<T, F>(&self, op: F) -> T
    where
        F: FnOnce(&mut AgentRegistry) -> T + Send + 'static,
        T: Send + 'static,
    {
        let guard = self.inner.registry_order.write().await;
        let result = Self::registry_blocking_on(self.inner.registry.clone(), op).await;
        drop(guard);
        result
    }

    /// [`AgentsCore::registry_blocking`] on an already-cloned
    /// registry `Arc`, for the few callers that must hold the
    /// tokio guard across follow-up async work after the
    /// blocking operation (archive's queue clear, start's
    /// machine seeding), exactly as they held the write
    /// guard before.
    async fn registry_blocking_on<T, F>(registry: Arc<std::sync::RwLock<AgentRegistry>>, op: F) -> T
    where
        F: FnOnce(&mut AgentRegistry) -> T + Send + 'static,
        T: Send + 'static,
    {
        tokio::task::spawn_blocking(move || {
            let mut registry = registry.write().expect("agent registry lock poisoned");
            op(&mut registry)
        })
        .await
        .expect("agent registry blocking task panicked")
    }

    /// In-memory agent-registry read: the std lock is taken
    /// briefly under the tokio read guard, inline on the
    /// async worker. Contention on the std lock is only
    /// possible after a dropped `registry_blocking` future
    /// (see its caveat); that case waits on the blocking
    /// pool instead of pinning the worker behind the
    /// orphaned operation's flock wait.
    async fn registry_read<T, F>(&self, op: F) -> T
    where
        F: FnOnce(&AgentRegistry) -> T + Send + 'static,
        T: Send + 'static,
    {
        let guard = self.inner.registry_order.read().await;
        let result = Self::registry_read_on(self.inner.registry.clone(), op).await;
        drop(guard);
        result
    }

    /// [`AgentsCore::registry_read`] on an already-cloned
    /// registry `Arc`, for callers holding the tokio read
    /// guard across follow-up async work (external-refresh
    /// machine seeding), as they held it before.
    async fn registry_read_on<T, F>(registry: Arc<std::sync::RwLock<AgentRegistry>>, op: F) -> T
    where
        F: FnOnce(&AgentRegistry) -> T + Send + 'static,
        T: Send + 'static,
    {
        match registry.try_read() {
            Ok(registry) => return op(&registry),
            Err(std::sync::TryLockError::Poisoned(_)) => {
                panic!("agent registry lock poisoned")
            }
            Err(std::sync::TryLockError::WouldBlock) => {}
        }
        tokio::task::spawn_blocking(move || {
            let registry = registry.read().expect("agent registry lock poisoned");
            op(&registry)
        })
        .await
        .expect("agent registry read task panicked")
    }

    /// Run one synchronous SQLite operation on the blocking
    /// pool. The outer mutex guard is held across the await,
    /// so operations keep their previous global serialization
    /// and ordering; only the async worker is freed. `None`
    /// when no store is open in this process. The closure
    /// must not call back into the core (it would deadlock on
    /// the held guard).
    #[cfg(feature = "sqlite")]
    async fn sqlite_blocking<T, F>(&self, op: F) -> Option<T>
    where
        F: FnOnce(&crate::store::SqliteTimeline) -> T + Send + 'static,
        T: Send + 'static,
    {
        let guard = self.inner.sqlite_timeline.lock().await;
        let sqlite = guard.as_ref()?.clone();
        let result = tokio::task::spawn_blocking(move || {
            let sqlite = sqlite.lock().expect("sqlite timeline lock poisoned");
            op(&sqlite)
        })
        .await
        .expect("sqlite blocking task panicked");
        drop(guard);
        Some(result)
    }

    pub fn config(&self) -> &CoreConfig {
        &self.inner.config
    }

    pub fn home(&self) -> &PathBuf {
        &self.inner.config.home
    }

    pub fn is_started(&self) -> bool {
        self.lifecycle_phase() == CoreLifecycle::Started
    }

    fn lifecycle_phase(&self) -> CoreLifecycle {
        self.inner.lifecycle.lock().expect("lifecycle lock").phase
    }

    fn set_lifecycle_phase(&self, phase: CoreLifecycle) {
        self.inner.lifecycle.lock().expect("lifecycle lock").phase = phase;
    }

    /// Whether `generation` is still the live start epoch:
    /// started, and no stop+restart has superseded it.
    fn is_current_generation(&self, generation: u64) -> bool {
        let state = self.inner.lifecycle.lock().expect("lifecycle lock");
        state.phase == CoreLifecycle::Started && state.generation == generation
    }

    /// Weak handle for spawned background work: it must not
    /// keep the core alive past the embedder's last clone.
    /// Work already running holds the upgraded clone only for
    /// its own duration; work not yet started finds the core
    /// gone and does not run.
    fn downgrade(&self) -> Weak<Inner> {
        Arc::downgrade(&self.inner)
    }

    fn from_weak(weak: &Weak<Inner>) -> Option<AgentsCore> {
        weak.upgrade().map(|inner| AgentsCore { inner })
    }

    /// Run startup-recovery jobs (resume turns, then
    /// restored-queue dispatch) with at most
    /// [`MAX_STARTUP_RECOVERY_RUNS`] provider runs in flight.
    /// One coordinator acquires each permit in job order before
    /// spawning that job's worker, so starts keep the queued
    /// order and a job past the cap waits instead of being
    /// dropped. Weak throughout: waiting for a permit (or, for
    /// a restored queue, its op lock) must not keep a dropped
    /// core alive, and a stop+restart supersedes the remaining
    /// jobs — the new epoch's start decides recovery again and
    /// restored queues stay persisted for it.
    fn spawn_startup_recovery(&self, generation: u64, jobs: Vec<StartupRecoveryJob>) {
        if jobs.is_empty() {
            return;
        }
        let weak = self.downgrade();
        let slots = Arc::new(tokio::sync::Semaphore::new(MAX_STARTUP_RECOVERY_RUNS));
        tokio::spawn(async move {
            for job in jobs {
                let Ok(permit) = slots.clone().acquire_owned().await else {
                    return;
                };
                let Some(core) = AgentsCore::from_weak(&weak) else {
                    return;
                };
                if !core.is_current_generation(generation) {
                    return;
                }
                match job {
                    StartupRecoveryJob::Resume { agent_id, prompt } => {
                        let weak = weak.clone();
                        tokio::spawn(async move {
                            let _permit = permit;
                            let Some(core) = AgentsCore::from_weak(&weak) else {
                                return;
                            };
                            if !core.is_current_generation(generation) {
                                return;
                            }
                            let _ = core.run_agent(&agent_id, &prompt).await;
                        });
                    }
                    StartupRecoveryJob::RestoredQueue { agent_id } => {
                        // Op lock taken up front, as before:
                        // waiting on it holds the recovery slot
                        // (dispatch starts are what the cap
                        // bounds) but not the core.
                        let lock = core.agent_op_lock(&agent_id).await;
                        drop(core);
                        let weak = weak.clone();
                        tokio::spawn(async move {
                            let _permit = permit;
                            let _guard = lock.lock().await;
                            let Some(core) = AgentsCore::from_weak(&weak) else {
                                return;
                            };
                            if !core.is_current_generation(generation) {
                                return;
                            }
                            if let Err(e) = core.drain_queue_locked(&agent_id, generation).await {
                                eprintln!(
                                    "warning: restored queue dispatch for agent {agent_id} failed: {e}"
                                );
                            }
                        });
                    }
                }
            }
        });
    }

    /// Mint this start epoch's worker shutdown token, signalling
    /// any previous epoch's token left unsignalled (defensive:
    /// stop/failed-start already signal theirs).
    fn begin_worker_epoch(&self) -> Arc<WorkerShutdown> {
        let token = WorkerShutdown::new();
        let previous = self
            .inner
            .worker_shutdown
            .lock()
            .expect("worker shutdown lock")
            .replace(token.clone());
        if let Some(previous) = previous {
            previous.signal();
        }
        token
    }

    /// Signal and clear the live epoch's worker token: the
    /// periodic workers wake and exit instead of sleeping out
    /// their interval. Idempotent.
    fn signal_workers(&self) {
        let token = self
            .inner
            .worker_shutdown
            .lock()
            .expect("worker shutdown lock")
            .take();
        if let Some(token) = token {
            token.signal();
        }
    }

    /// The mode this core was started in, or `None` before the
    /// first start. Retained after [`AgentsCore::stop`].
    pub fn start_mode(&self) -> Option<StartMode> {
        *self.inner.start_mode.lock().expect("start mode lock")
    }

    pub fn is_read_only(&self) -> bool {
        self.start_mode().is_some_and(StartMode::is_read_only)
    }

    /// Refuse a mutation on a read-only core. A core that has not
    /// started yet is not read-only: schedule/config writes have
    /// always worked pre-start (the CLI/MCP relied on it) and keep
    /// working; only an explicit `ReadOnly` start locks writes.
    fn require_writable(&self, operation: &str) -> Result<()> {
        if self.is_read_only() {
            Err(AgentsError::ReadOnly(operation.to_string()))
        } else {
            Ok(())
        }
    }

    pub fn agents(&self) -> AgentsHandle {
        AgentsHandle { core: self.clone() }
    }

    /// Register a provider client (claude, codex, mock, …).
    pub async fn register_provider(&self, client: Arc<dyn AgentClient>) {
        self.inner.providers.write().await.register(client);
    }

    /// Register a whole provider registry (clients, display
    /// metadata, and config diagnostics) built from
    /// `agents.providers` overrides.
    pub async fn register_provider_registry(&self, registry: ProviderRegistry) {
        self.inner.providers.write().await.absorb(registry);
    }

    /// Replace the whole provider registry (config live reload):
    /// providers removed/disabled in config disappear instead of
    /// lingering from the launch registry. Idle sessions of a
    /// provider absent from the new registry are evicted and
    /// closed (a disabled provider must not keep serving turns
    /// from cache), and so are idle sessions whose provider's
    /// config fingerprint changed (same id rebuilt with new
    /// env/command/models/options: the next turn respawns
    /// under the new config instead of serving the old
    /// process indefinitely). An unchanged fingerprint —
    /// rebuild-all on an unrelated daemon patch or an MCP
    /// reload — keeps live sessions. A session mid-turn or
    /// holding pending permissions finishes its turn, and a
    /// later replace (or `ensure_session`) evicts it once
    /// idle. Retired clients (removed, or same id rebuilt)
    /// whose provider has no live session and no in-flight
    /// session creation shut down now; the rest stay retired
    /// until a later replace prunes them or core stop shuts
    /// them down.
    pub async fn replace_provider_registry(&self, registry: ProviderRegistry) {
        let retired = {
            let mut current = self.inner.providers.write().await;
            let retired: Vec<Arc<dyn AgentClient>> = current
                .clients
                .iter()
                .filter(|(id, client)| {
                    registry
                        .clients
                        .get(*id)
                        .is_none_or(|next| !Arc::ptr_eq(client, next))
                })
                .map(|(_, client)| client.clone())
                .collect();
            *current = registry;
            retired
        };
        if !retired.is_empty() {
            self.inner.retired_clients.lock().await.extend(retired);
        }
        // Evict idle sessions whose provider is absent from
        // the new registry or whose recorded config
        // fingerprint no longer matches it — removed/changed
        // by this replace, or by an earlier one while the
        // session was mid-turn.
        let (live_providers, fingerprints): (HashSet<String>, HashMap<String, Option<String>>) = {
            let registry = self.inner.providers.read().await;
            (
                registry.clients.keys().cloned().collect(),
                registry
                    .clients
                    .keys()
                    .map(|id| (id.clone(), registry.fingerprint(id).map(str::to_string)))
                    .collect(),
            )
        };
        let recorded = self.inner.session_fingerprints.lock().await.clone();
        let evicted: Vec<Arc<dyn AgentSession>> = {
            let mut sessions = self.inner.sessions.lock().await;
            let ids: Vec<String> = sessions
                .iter()
                .filter(|(id, session)| {
                    let stale = !live_providers.contains(session.provider())
                        || recorded.get(*id).cloned().flatten()
                            != fingerprints.get(session.provider()).cloned().flatten();
                    stale
                        && !session.is_turn_active()
                        && session.get_pending_permissions().is_empty()
                })
                .map(|(id, _)| id.clone())
                .collect();
            let evicted: Vec<Arc<dyn AgentSession>> =
                ids.iter().filter_map(|id| sessions.remove(id)).collect();
            if !ids.is_empty() {
                let mut recorded = self.inner.session_fingerprints.lock().await;
                for id in &ids {
                    recorded.remove(id);
                }
            }
            evicted
        };
        close_sessions_parallel(evicted).await;
        self.prune_retired_clients().await;
    }

    /// Shut down retired clients that no longer back anything:
    /// no live session for their provider and no session
    /// creation in flight for it. A retired instance that is
    /// somehow current again is kept (stop shuts it down once,
    /// as a current client). Duplicates from repeated replaces
    /// collapse to one shutdown / one kept entry.
    async fn prune_retired_clients(&self) {
        let live_ids: HashSet<String> = self.inner.sessions.lock().await.keys().cloned().collect();
        let backed_clients: Vec<Arc<dyn AgentClient>> = {
            let mut map = self.inner.session_clients.lock().await;
            map.retain(|id, _| live_ids.contains(id));
            map.values().cloned().collect()
        };
        self.inner
            .session_fingerprints
            .lock()
            .await
            .retain(|id, _| live_ids.contains(id));
        // Sessions with no recorded client instance still
        // back their provider's retired clients.
        let untracked_providers: HashSet<String> = {
            let sessions = self.inner.sessions.lock().await;
            let map = self.inner.session_clients.lock().await;
            sessions
                .iter()
                .filter(|(id, _)| !map.contains_key(*id))
                .map(|(_, session)| session.provider().to_string())
                .collect()
        };
        let creating_providers: HashSet<String> = self
            .inner
            .session_creations
            .lock()
            .expect("session creation counts lock")
            .keys()
            .cloned()
            .collect();
        let current: Vec<Arc<dyn AgentClient>> = self
            .inner
            .providers
            .read()
            .await
            .clients
            .values()
            .cloned()
            .collect();
        let prune: Vec<Arc<dyn AgentClient>> = {
            let mut retired = self.inner.retired_clients.lock().await;
            let mut keep: Vec<Arc<dyn AgentClient>> = Vec::new();
            let mut prune: Vec<Arc<dyn AgentClient>> = Vec::new();
            for client in retired.drain(..) {
                let backed = backed_clients.iter().any(|c| Arc::ptr_eq(c, &client))
                    || untracked_providers.contains(client.provider())
                    || creating_providers.contains(client.provider())
                    || current.iter().any(|c| Arc::ptr_eq(c, &client));
                let bucket = if backed { &mut keep } else { &mut prune };
                if !bucket.iter().any(|c| Arc::ptr_eq(c, &client)) {
                    bucket.push(client);
                }
            }
            *retired = keep;
            prune
        };
        shutdown_clients_parallel(prune).await;
    }

    pub async fn providers(&self) -> Vec<String> {
        self.inner.providers.read().await.providers()
    }

    /// Config diagnostics collected while building the provider
    /// registry (entries that could not register as written).
    pub async fn provider_diagnostics(&self) -> Vec<ProviderDiagnostic> {
        self.inner.providers.read().await.diagnostics().to_vec()
    }

    /// Catalog (models/modes/availability/capabilities) for
    /// every registered
    /// provider, or one `provider_id`. A provider whose catalog
    /// fetch fails degrades to an entry with empty models/modes
    /// and `error` set — it never fails the whole list. Config
    /// entries that failed to register (invalid id, unknown
    /// `extends`, …) list as unavailable, non-runnable entries
    /// carrying the diagnostic as `error` — including a broken
    /// entry for a built-in id, whose default client is
    /// unregistered rather than left runnable behind the error.
    /// Catalog-only bases (muse) list `runnable: false` even
    /// when their binary makes them `available`.
    /// Entries sort by configured `order`, then provider id. An
    /// unknown/disabled single id with no diagnostic is
    /// `ProviderUnavailable`.
    ///
    /// Each provider's availability + catalog probe is bounded
    /// independently by `agents.catalogRefreshTimeoutMs`
    /// (config > `$PASEO_PROVIDER_REFRESH_TIMEOUT_MS` > 120s,
    /// docs/custom-providers.md), re-read from `config.json` on
    /// every call so a patch applies live. A provider that
    /// exceeds the limit degrades to an `incomplete` entry with
    /// empty models/modes and a timeout `error`; the remaining
    /// providers still list.
    pub async fn provider_catalogs(
        &self,
        provider_id: Option<&str>,
    ) -> Result<Vec<ProviderCatalogEntry>> {
        struct Listing {
            id: String,
            client: Option<Arc<dyn AgentClient>>,
            metadata: ProviderMetadata,
            diagnostic: Option<ProviderDiagnostic>,
        }
        let listings: Vec<Listing> = {
            let registry = self.inner.providers.read().await;
            let ids = match provider_id {
                Some(id) => {
                    if registry.get(id).is_none() && registry.diagnostic(id).is_none() {
                        return Err(AgentsError::ProviderUnavailable(id.to_string()));
                    }
                    vec![id.to_string()]
                }
                None => registry.listing_ids(),
            };
            ids.into_iter()
                .map(|id| {
                    let diagnostic = registry.diagnostic(&id).cloned();
                    let mut metadata = registry.metadata(&id).cloned().unwrap_or_default();
                    if let Some(diagnostic) = &diagnostic {
                        metadata.label = metadata.label.or_else(|| diagnostic.label.clone());
                        metadata.description = metadata
                            .description
                            .or_else(|| diagnostic.description.clone());
                        metadata.order = metadata.order.or(diagnostic.order);
                    }
                    Listing {
                        client: registry.get(&id),
                        id,
                        metadata,
                        diagnostic,
                    }
                })
                .collect()
        };
        // Re-read per call: `agents.catalogRefreshTimeoutMs`
        // applies live (config > env > 120s). A malformed
        // config file falls back to env/default rather than
        // failing the whole catalog list.
        let catalog_timeout = resolve_catalog_refresh_timeout(
            self.load_daemon_config_async()
                .await
                .ok()
                .and_then(|config| config.agents.catalog_refresh_timeout_ms),
            agents_config::env_alias::var("PROVIDER_REFRESH_TIMEOUT_MS")
                .ok_or(std::env::VarError::NotPresent)
                .ok()
                .as_deref(),
        );
        let mut entries = Vec::with_capacity(listings.len());
        for listing in listings {
            let Listing {
                id,
                client,
                metadata,
                diagnostic,
            } = listing;
            let diagnostic_error = diagnostic.map(|d| d.error);
            let runnable =
                diagnostic_error.is_none() && client.as_ref().is_some_and(|c| c.runnable());
            // Caps are known even when the catalog probe
            // fails/times out; only a diagnostic (no client)
            // entry omits them.
            let capabilities = client.as_ref().map(|c| c.capabilities_snapshot());
            let entry = match client {
                None => ProviderCatalogEntry {
                    provider: id,
                    label: metadata.label,
                    description: metadata.description,
                    order: metadata.order,
                    available: false,
                    runnable,
                    models: Vec::new(),
                    modes: Vec::new(),
                    default_mode_id: None,
                    incomplete: Some(true),
                    error: diagnostic_error,
                    capabilities,
                },
                Some(client) => {
                    let probe = async {
                        let available = client.is_available().await;
                        (available, client.fetch_catalog().await)
                    };
                    match tokio::time::timeout(catalog_timeout, probe).await {
                        Ok((available, Ok(catalog))) => ProviderCatalogEntry {
                            provider: id,
                            label: metadata.label,
                            description: metadata.description,
                            order: metadata.order,
                            available,
                            runnable,
                            models: catalog.models,
                            modes: catalog.modes,
                            default_mode_id: catalog.default_mode_id,
                            incomplete: catalog.incomplete,
                            error: diagnostic_error,
                            capabilities: capabilities.clone(),
                        },
                        Ok((available, Err(e))) => ProviderCatalogEntry {
                            provider: id,
                            label: metadata.label,
                            description: metadata.description,
                            order: metadata.order,
                            available,
                            runnable,
                            models: Vec::new(),
                            modes: Vec::new(),
                            default_mode_id: None,
                            incomplete: Some(true),
                            error: Some(match diagnostic_error {
                                Some(diagnostic) => format!("{diagnostic}; {e}"),
                                None => e.to_string(),
                            }),
                            capabilities: capabilities.clone(),
                        },
                        Err(_elapsed) => {
                            let timeout_error = format!(
                                "catalog refresh timed out after {}ms",
                                catalog_timeout.as_millis()
                            );
                            ProviderCatalogEntry {
                                provider: id,
                                label: metadata.label,
                                description: metadata.description,
                                order: metadata.order,
                                available: false,
                                runnable,
                                models: Vec::new(),
                                modes: Vec::new(),
                                default_mode_id: None,
                                incomplete: Some(true),
                                error: Some(match diagnostic_error {
                                    Some(diagnostic) => {
                                        format!("{diagnostic}; {timeout_error}")
                                    }
                                    None => timeout_error,
                                }),
                                capabilities,
                            }
                        }
                    }
                }
            };
            entries.push(entry);
        }
        Ok(entries)
    }

    /// Subscribe to all core events.
    pub fn subscribe(&self) -> crate::events::EventReceiver {
        self.inner.bus.subscribe()
    }

    pub fn subscribe_agent(&self, agent_id: impl Into<String>) -> crate::events::AgentSubscription {
        self.inner.bus.subscribe_agent(agent_id)
    }

    fn require_started(&self) -> Result<()> {
        if self.is_started() {
            Ok(())
        } else {
            Err(AgentsError::NotStarted)
        }
    }

    /// The live start epoch, if started. Work that awaits
    /// (op lock, provider session creation, queue dispatch,
    /// schedule outcome merge) captures this at entry and
    /// rechecks with [`AgentsCore::require_generation`] after
    /// the await: `stop()` bumps the generation, so work
    /// admitted before a stop cannot spawn a provider
    /// session, dispatch a queue batch, or merge a schedule
    /// outcome after stop returns — including across a
    /// stop+restart, where a plain `is_started` check would
    /// pass again under the new epoch.
    fn current_generation(&self) -> Option<u64> {
        let state = self.inner.lifecycle.lock().expect("lifecycle lock");
        (state.phase == CoreLifecycle::Started).then_some(state.generation)
    }

    fn require_started_generation(&self) -> Result<u64> {
        self.current_generation().ok_or(AgentsError::NotStarted)
    }

    /// Schedule-tick epoch: a started core's live generation,
    /// or the pre-start generation for a never-started core
    /// (manual `tick_schedules` in tests/embedders). A stopped
    /// core (started once, now Stopped/Stopping) yields
    /// `None`: no claim/fire/merge after stop.
    fn schedule_tick_generation(&self) -> Option<u64> {
        let state = self.inner.lifecycle.lock().expect("lifecycle lock");
        match state.phase {
            CoreLifecycle::Started => Some(state.generation),
            CoreLifecycle::Stopped if self.start_mode().is_none() => Some(state.generation),
            _ => None,
        }
    }

    fn schedule_generation_current(&self, generation: u64) -> bool {
        self.schedule_tick_generation() == Some(generation)
    }

    fn require_generation(&self, generation: u64) -> Result<()> {
        if self.is_current_generation(generation) {
            Ok(())
        } else {
            Err(AgentsError::NotStarted)
        }
    }

    /// The per-agent operation lock (see `Inner::op_locks`).
    /// Dead Weak entries are pruned on every access, so the map
    /// holds only locks some caller currently holds or waits on.
    async fn agent_op_lock(&self, id: &str) -> Arc<Mutex<()>> {
        let mut locks = self.inner.op_locks.lock().await;
        locks.retain(|_, lock| lock.strong_count() > 0);
        if let Some(lock) = locks.get(id).and_then(Weak::upgrade) {
            return lock;
        }
        let lock = Arc::new(Mutex::new(()));
        locks.insert(id.to_string(), Arc::downgrade(&lock));
        lock
    }

    /// The per-agent timeline lock (see `Inner::timeline_locks`).
    async fn timeline_lock(&self, id: &str) -> Arc<Mutex<()>> {
        let mut locks = self.inner.timeline_locks.lock().await;
        locks.retain(|_, lock| lock.strong_count() > 0);
        if let Some(lock) = locks.get(id).and_then(Weak::upgrade) {
            return lock;
        }
        let lock = Arc::new(Mutex::new(()));
        locks.insert(id.to_string(), Arc::downgrade(&lock));
        lock
    }

    async fn workspace_lane(&self, id: &str) -> Arc<WorkspaceLane> {
        let mut lanes = self.inner.workspace_lanes.lock().await;
        lanes.retain(|_, lane| lane.strong_count() > 0);
        if let Some(lane) = lanes.get(id).and_then(Weak::upgrade) {
            return lane;
        }
        let lane = Arc::new(WorkspaceLane {
            lock: Mutex::new(()),
            state: std::sync::Mutex::new(WorkspaceLaneState::default()),
        });
        lanes.insert(id.to_string(), Arc::downgrade(&lane));
        lane
    }

    /// Start the core as the home's primary owner (the daemon):
    /// create the home layout, load registries and schedules,
    /// repair stale `running` records to `closed`, resume
    /// interrupted agents, dispatch restored queues, observe
    /// workspaces, tick schedules, collect idle runtimes. See
    /// [`StartMode`] for the secondary/read-only loads other
    /// processes sharing the home must use instead.
    pub async fn start(&self) -> Result<()> {
        self.start_with_mode(StartMode::Primary).await
    }

    /// Start the core in `mode` (see [`StartMode`]). Starting
    /// again in the same mode is a no-op; a different mode is
    /// [`AgentsError::AlreadyStarted`] — a read-only core is
    /// never upgraded in-process. Concurrent start/stop calls
    /// serialize on the lifecycle lock (see [`CoreLifecycle`]):
    /// a start during stop waits for the stop, then starts; a
    /// second concurrent start no-ops instead of duplicating
    /// tickers and resume turns.
    pub async fn start_with_mode(&self, mode: StartMode) -> Result<()> {
        let _lifecycle = self.inner.lifecycle_lock.lock().await;
        if let Some(current) = self.start_mode() {
            if current != mode {
                return Err(AgentsError::AlreadyStarted);
            }
            if self.is_started() {
                return Ok(());
            }
        }
        let generation = {
            let mut state = self.inner.lifecycle.lock().expect("lifecycle lock");
            state.phase = CoreLifecycle::Starting;
            state.generation += 1;
            state.generation
        };
        match self.start_locked(mode, generation).await {
            Ok(()) => {
                self.set_lifecycle_phase(CoreLifecycle::Started);
                Ok(())
            }
            Err(e) => {
                // Workers spawned before the failure (the WAL
                // checkpoint worker starts early) exit now, not
                // at their next interval.
                self.signal_workers();
                self.set_lifecycle_phase(CoreLifecycle::Stopped);
                Err(e)
            }
        }
    }

    /// Start body, run under the lifecycle lock in `Starting`.
    /// Flips to `Started` before spawning resume/queue/ticker
    /// work so that work's `require_started` checks pass.
    async fn start_locked(&self, mode: StartMode, generation: u64) -> Result<()> {
        // This epoch's background-worker shutdown token; every
        // periodic worker spawned below captures a clone.
        let worker_shutdown = self.begin_worker_epoch();
        let home = self.home().clone();
        if !mode.is_read_only() {
            // Home creation/tightening is filesystem IO (a slow
            // or wedged mount must not pin the worker holding
            // the lifecycle lock); same for the layout dirs
            // below and the store open/migration after them.
            {
                let home = home.clone();
                tokio::task::spawn_blocking(move || crate::config::ensure_core_home(&home))
                    .await
                    .map_err(|e| AgentsError::Other(format!("home setup task failed: {e}")))??;
            }
            // Daemon-global git process limits from persisted config
            // (env overrides win inside the limiter resolution).
            let git = match self.load_daemon_config_async().await {
                Ok(config) => config.daemon.git,
                Err(e) => {
                    eprintln!(
                        "error: daemon config could not be loaded: {e}; \
                         git process limits use defaults"
                    );
                    Default::default()
                }
            };
            crate::subprocess::configure_git_limits(
                git.max_processes_per_second,
                git.max_process_concurrency,
            );
            {
                let home = home.clone();
                tokio::task::spawn_blocking(move || {
                    for dir in ["agents", "projects", "schedules", "timeline"] {
                        agents_fs::ensure_private_dir(&home.join(dir))?;
                    }
                    Ok::<(), std::io::Error>(())
                })
                .await
                .map_err(|e| AgentsError::Other(format!("home layout task failed: {e}")))??;
            }
        }
        #[cfg(feature = "sqlite")]
        {
            // Primary/secondary: open paseo.db (creating it and
            // importing any JSONL timelines once, when new) and
            // keep the handle: it is the durable write path from
            // here on. Read-only: open the existing file read-only
            // (absent reads as no timeline) and migrate nothing.
            // Timeline-non-fatal either way: if the database
            // cannot be opened, timelines keep running on the
            // JSONL fallback (see `append_timeline_item`) and the
            // migration can be retried on the next start. But it
            // is never silent, and queues have no JSONL fallback:
            // a writable start that expected the durable store
            // freezes queue admission (see `queue_store_error`)
            // instead of acking volatile-only queued messages.
            // The open runs on the blocking pool: the writable
            // path waits up to 10s on the migration flock and
            // then imports every JSONL timeline inline, and the
            // read-only open still touches the filesystem/SQLite
            // headers. Neither may pin the async worker holding
            // the lifecycle lock. Cancellation caveat (as with
            // `registry_blocking`): dropping the start future
            // leaves the blocking open running to completion;
            // the migration flock + pending marker keep a
            // concurrent retry from double-importing, and the
            // store is only handed out on success either way.
            let opened = if mode.is_read_only() {
                let store_home = home.clone();
                let opened = tokio::task::spawn_blocking(move || {
                    crate::store::open_sqlite_store_read_only(&store_home)
                })
                .await
                .unwrap_or_else(|e| {
                    Err(AgentsError::Other(format!(
                        "durable store open task failed: {e}"
                    )))
                });
                match opened {
                    Ok(opened) => opened,
                    Err(e) => {
                        eprintln!(
                            "error: durable store in {} could not be opened read-only: {e}; \
                             timelines/queues read as empty",
                            home.display()
                        );
                        None
                    }
                }
            } else {
                let store_home = home.clone();
                let ensured = tokio::task::spawn_blocking(move || {
                    crate::store::ensure_sqlite_store(&store_home).map(|ensured| ensured.store)
                })
                .await
                .unwrap_or_else(|e| {
                    Err(AgentsError::Other(format!(
                        "durable store open task failed: {e}"
                    )))
                });
                match ensured {
                    Ok(store) => Some(store),
                    Err(e) => {
                        eprintln!(
                            "error: durable store in {} could not be opened: {e}; \
                             timelines fall back to JSONL, queue admission is refused \
                             until the store is repaired and the daemon restarted",
                            home.display()
                        );
                        *self.inner.queue_store_error.lock().await =
                            Some(format!("durable queue store unavailable: {e}"));
                        None
                    }
                }
            };
            if let Some(store) = opened {
                let checkpoint_path = if mode.is_read_only() {
                    None
                } else {
                    store.path().map(|path| path.to_path_buf())
                };
                *self.inner.sqlite_timeline.lock().await = Some(Arc::new(std::sync::Mutex::new(
                    crate::store::SqliteTimeline::from_store(store),
                )));
                // Passive WAL checkpoint worker: writer
                // connections run wal_autocheckpoint=0 so no
                // turn pays the checkpoint stall; this worker
                // folds the WAL every 30s on its own connection
                // via spawn_blocking. Read-only cores never
                // checkpoint (it writes). Generation-guarded
                // like the other tickers, and weak like them:
                // dropping the last core clone without `stop()`
                // frees the core and exits this worker instead
                // of leaking it (see `WorkerShutdown`).
                if let Some(path) = checkpoint_path {
                    let weak = self.downgrade();
                    let shutdown = worker_shutdown.clone();
                    tokio::spawn(async move {
                        loop {
                            if !shutdown.sleep(std::time::Duration::from_secs(30)).await {
                                break;
                            }
                            let Some(core) = AgentsCore::from_weak(&weak) else {
                                break;
                            };
                            if !core.is_current_generation(generation) {
                                break;
                            }
                            // Release the core before the
                            // checkpoint: it needs only the path,
                            // and holding it would keep the core
                            // alive past the embedder's drop.
                            drop(core);
                            let path = path.clone();
                            match tokio::task::spawn_blocking(move || {
                                agents_store::SqliteStore::checkpoint_passive(&path)
                            })
                            .await
                            {
                                // Busy (a reader pinned the WAL)
                                // or an error must be visible, not
                                // silently dropped: a WAL that
                                // never folds grows without bound.
                                Ok(Ok((busy, log, done))) if busy != 0 => {
                                    eprintln!(
                                        "agents-core: WAL checkpoint busy \
                                         (log={log} checkpointed={done}); \
                                         will retry next interval"
                                    );
                                }
                                Ok(Err(e)) => {
                                    eprintln!("agents-core: WAL checkpoint failed: {e}");
                                }
                                Err(e) => {
                                    eprintln!("agents-core: WAL checkpoint task failed: {e}");
                                }
                                _ => {}
                            }
                        }
                    });
                }
            }
        }
        // Only the primary migrates legacy record files; a
        // secondary/read-only load is a pure read of the registry.
        self.registry_blocking(move |registry| {
            if mode.is_primary() {
                registry.load_from_disk()
            } else {
                registry.load_from_disk_without_migration()
            }
        })
        .await?;
        // Only the primary recovers a leftover label transaction;
        // secondary/read-only loads are pure reads that freeze
        // writes instead of racing the daemon's compound commit.
        self.workspace_blocking(move |workspaces| {
            if mode.is_primary() {
                workspaces.load()
            } else {
                workspaces.load_read_only()
            }
        })
        .await?;
        if mode.is_primary() {
            // File observation: one observer per active workspace
            // (docs/file-observation.md). Baseline snapshots are not
            // published; changes fan out as WorkspaceGitStatus events.
            let active: Vec<Workspace> = self
                .workspace_read(|workspaces| {
                    workspaces
                        .list_workspaces(false)
                        .into_iter()
                        .cloned()
                        .collect()
                })
                .await;
            for workspace in active {
                self.observe_workspace(&workspace).await;
            }
        }
        self.load_schedules().await?;
        if mode.is_primary() {
            self.reconcile_rewind_intents().await;
            self.reconcile_fork_journals().await;
            self.repair_interrupted_schedule_runs(Utc::now()).await;
        }
        // Queue restore/dispatch is primary recovery: a secondary
        // process must not dispatch (or re-sync/drop) queues the
        // daemon owns.
        let restored_queues = if mode.is_primary() {
            self.restore_queues().await
        } else {
            Vec::new()
        };
        // Repair stale running records (primary only): a crash
        // between saving intent and dispatching leaves them
        // `running` with no live runtime. Secondary/read-only
        // loads keep the recorded status exactly as the daemon
        // left it.
        let recovered_running: Vec<String>;
        {
            // The tokio write guard stays held across the
            // machine seeding below, as before; the registry
            // scan + stale-record saves run on the blocking
            // pool. Machines seed after the saves (they were
            // inserted first, then flipped to Closed per save):
            // the closure reports which stale saves landed, so
            // the seeded statuses — including on a save error
            // partway through — match the previous state.
            let guard = self.inner.registry_order.write().await;
            let primary = mode.is_primary();
            let (records, stale, saved_stale, result) =
                Self::registry_blocking_on(self.inner.registry.clone(), move |registry| {
                    let records: Vec<(String, AgentStatus)> = registry
                        .list(true, true)
                        .iter()
                        .map(|r| (r.id.clone(), r.last_status))
                        .collect();
                    let mut stale: Vec<String> = Vec::new();
                    let mut saved_stale: Vec<String> = Vec::new();
                    let mut result: Result<()> = Ok(());
                    if primary {
                        stale = registry
                            .list(true, true)
                            .iter()
                            .filter(|r| r.last_status == AgentStatus::Running)
                            .map(|r| r.id.clone())
                            .collect();
                        for id in &stale {
                            if let Some(record) = registry.get_mut(id) {
                                record.last_status = AgentStatus::Closed;
                                record.touch();
                                let snapshot = record.clone();
                                if let Err(e) = registry.save(&snapshot) {
                                    result = Err(e);
                                    break;
                                }
                            }
                            saved_stale.push(id.clone());
                        }
                    }
                    (records, stale, saved_stale, result)
                })
                .await;
            recovered_running = stale;
            let mut machines = self.inner.machines.lock().await;
            for (id, status) in records {
                machines.insert(
                    id.clone(),
                    ManagedAgent {
                        id,
                        status,
                        active_turn_id: None,
                        run_generation: 0,
                    },
                );
            }
            for id in &saved_stale {
                if let Some(m) = machines.get_mut(id) {
                    m.status = AgentStatus::Closed;
                }
            }
            drop(machines);
            drop(guard);
            result?;
        }
        *self.inner.start_mode.lock().expect("start mode lock") = Some(mode);
        self.set_lifecycle_phase(CoreLifecycle::Started);
        if !mode.is_primary() {
            // No resume, no restored-queue dispatch, no schedule
            // ticker, no idle collection: the primary daemon owns
            // all of it. Explicit operations still work in
            // secondary mode; read-only refuses them.
            return Ok(());
        }
        // Restart recovery is off by default (docs/agent-lifecycle.md):
        // only `agents.resumeOnStartup: true` resends the resume
        // prompt to agents left `running` by a crash
        // (`agents.resumePrompt` overrides the text, default
        // `Resume working.`). Archived/background agents are not
        // resumed.
        let config = match self.load_daemon_config_async().await {
            Ok(config) => config,
            Err(e) => {
                eprintln!(
                    "error: daemon config could not be loaded: {e}; \
                     resume-on-startup disabled this start"
                );
                Default::default()
            }
        };
        let mut recovery_jobs: Vec<StartupRecoveryJob> = Vec::new();
        if config.agents.resume_on_startup.unwrap_or(false) {
            let prompt = config
                .agents
                .resume_prompt
                .clone()
                .unwrap_or_else(|| "Resume working.".to_string());
            let visible: std::collections::HashSet<String> = self
                .registry_read(|registry| {
                    registry
                        .list(false, false)
                        .iter()
                        .map(|r| r.id.clone())
                        .collect()
                })
                .await;
            for agent_id in recovered_running
                .into_iter()
                .filter(|id| visible.contains(id))
            {
                recovery_jobs.push(StartupRecoveryJob::Resume {
                    agent_id,
                    prompt: prompt.clone(),
                });
            }
        }
        // Queue durability: restored queues dispatch on startup
        // (held queues stay held until reopened). The operation
        // lock serializes against restart-resume turns above.
        for agent_id in restored_queues {
            recovery_jobs.push(StartupRecoveryJob::RestoredQueue { agent_id });
        }
        self.spawn_startup_recovery(generation, recovery_jobs);
        // Schedule runner: due_schedules existed but nothing ever
        // fired it (dogfood 2026-12-13: an MCP-created cron schedule
        // never ran). Tick periodically; each tick reloads schedule
        // files so schedules created by another process (MCP/CLI)
        // against the same home are picked up. Weak + shutdown
        // token (see `WorkerShutdown`): dropping the last core
        // clone without `stop()` exits the ticker instead of
        // leaking it firing schedules forever. The upgraded
        // clone lives only for one tick.
        {
            let weak = self.downgrade();
            let shutdown = worker_shutdown.clone();
            tokio::spawn(async move {
                loop {
                    if !shutdown.sleep(std::time::Duration::from_secs(15)).await {
                        break;
                    }
                    let Some(core) = AgentsCore::from_weak(&weak) else {
                        break;
                    };
                    if !core.is_current_generation(generation) {
                        break;
                    }
                    core.tick_schedules(Utc::now()).await;
                }
            });
        }
        // Idle-runtime collection (docs/agent-lifecycle.md): sweep
        // once a minute; the toggle is re-read from config each
        // sweep so `agents.idleRuntimeCleanup: false` applies on
        // reload without restart. Weak + shutdown token like
        // the schedule ticker: no leak past the last clone.
        {
            let weak = self.downgrade();
            let shutdown = worker_shutdown;
            tokio::spawn(async move {
                loop {
                    if !shutdown.sleep(std::time::Duration::from_secs(60)).await {
                        break;
                    }
                    let Some(core) = AgentsCore::from_weak(&weak) else {
                        break;
                    };
                    if !core.is_current_generation(generation) {
                        break;
                    }
                    core.collect_idle_runtimes(Utc::now()).await;
                }
            });
        }
        Ok(())
    }

    /// Prune the in-memory residue of agents another process
    /// removed, shared by `refresh_external_state` (primary
    /// merge tombstones) and `reload_state` (secondary/read-only
    /// re-read). Refresh used to drop only the machine and
    /// queue version, and reload dropped nothing, so a gone
    /// agent's queue, timeline projection, pending permissions,
    /// idle-collection deferral, and session-client entry
    /// leaked for the process lifetime — pending prompts stayed
    /// answerable-looking and vetoed idle collection, and the
    /// session-client entry kept a retired client alive.
    ///
    /// In-memory only, no durable touch: the removing process
    /// owns the record/timeline/queue/receipt teardown, and a
    /// secondary mirroring its empty queue view would erase the
    /// primary's persisted rows (see `persist_queue_locked`).
    /// Pending permissions clear through
    /// `clear_pending_permissions`, publishing a
    /// `PermissionResolved` deny per request like `delete_agent`
    /// does before `AgentRemoved`. A machine with an active
    /// turn is kept — its settle path still expects it — while
    /// the rest of the residue goes; the next refresh/reload
    /// after the turn settles prunes the machine itself.
    async fn prune_external_removal_residue(&self, removed: &[String]) {
        for id in removed {
            self.clear_pending_permissions(id, None, "agent removed")
                .await;
            {
                let mut machines = self.inner.machines.lock().await;
                if machines
                    .get(id)
                    .is_none_or(|machine| machine.active_turn_id.is_none())
                {
                    machines.remove(id);
                }
            }
            self.inner.queues.lock().await.remove(id);
            self.inner.projections.lock().await.remove(id);
            self.inner.idle_collect_not_before.lock().await.remove(id);
            self.inner.session_clients.lock().await.remove(id);
            self.inner.session_fingerprints.lock().await.remove(id);
            self.inner.queue_versions.lock().unwrap().remove(id);
            self.inner
                .queue_persisted_fingerprints
                .lock()
                .unwrap()
                .remove(id);
        }
    }

    /// Re-read registry, workspaces, and schedules from disk
    /// without migration or recovery, so a secondary/read-only
    /// core observes what the primary daemon (or another process)
    /// changed since it loaded — `agents wait` reloads per poll
    /// instead of watching its stale snapshot. Primary cores
    /// refuse: their in-memory state is the authority and a disk
    /// reload could clobber live turns.
    pub async fn reload_state(&self) -> Result<()> {
        match self.start_mode() {
            Some(StartMode::Secondary) | Some(StartMode::ReadOnly) => {}
            Some(StartMode::Primary) => {
                return Err(AgentsError::Other(
                    "reload_state is only for secondary/read-only cores".into(),
                ))
            }
            None => return Err(AgentsError::NotStarted),
        }
        self.registry_blocking(|registry| registry.load_from_disk_without_migration())
            .await?;
        self.workspace_blocking(|workspaces| workspaces.load_read_only())
            .await?;
        self.load_schedules().await?;
        // Seed machines for agents that appeared since load;
        // existing machines may hold a live turn in this process
        // and are left alone.
        let records: Vec<(String, AgentStatus)> = self
            .registry_read(|registry| {
                registry
                    .list(true, true)
                    .iter()
                    .map(|r| (r.id.clone(), r.last_status))
                    .collect()
            })
            .await;
        // Agents gone from disk since load: prune their
        // in-memory residue (see
        // `prune_external_removal_residue`) instead of leaking
        // it across every poll. Candidates are every id the
        // residue maps still hold that the re-read registry
        // no longer lists.
        let present: HashSet<&str> = records.iter().map(|(id, _)| id.as_str()).collect();
        let mut removed: HashSet<String> = HashSet::new();
        for id in self.inner.machines.lock().await.keys() {
            if !present.contains(id.as_str()) {
                removed.insert(id.clone());
            }
        }
        for id in self.inner.queues.lock().await.keys() {
            if !present.contains(id.as_str()) {
                removed.insert(id.clone());
            }
        }
        for id in self.inner.projections.lock().await.keys() {
            if !present.contains(id.as_str()) {
                removed.insert(id.clone());
            }
        }
        for id in self.inner.pending_permissions.lock().await.keys() {
            if !present.contains(id.as_str()) {
                removed.insert(id.clone());
            }
        }
        for id in self.inner.idle_collect_not_before.lock().await.keys() {
            if !present.contains(id.as_str()) {
                removed.insert(id.clone());
            }
        }
        for id in self.inner.session_clients.lock().await.keys() {
            if !present.contains(id.as_str()) {
                removed.insert(id.clone());
            }
        }
        for id in self.inner.queue_versions.lock().unwrap().keys() {
            if !present.contains(id.as_str()) {
                removed.insert(id.clone());
            }
        }
        for id in self
            .inner
            .queue_persisted_fingerprints
            .lock()
            .unwrap()
            .keys()
        {
            if !present.contains(id.as_str()) {
                removed.insert(id.clone());
            }
        }
        let mut removed: Vec<String> = removed.into_iter().collect();
        removed.sort();
        self.prune_external_removal_residue(&removed).await;
        let mut machines = self.inner.machines.lock().await;
        for (id, status) in records {
            machines.entry(id.clone()).or_insert(ManagedAgent {
                id,
                status,
                active_turn_id: None,
                run_generation: 0,
            });
        }
        Ok(())
    }

    /// Primary read-visibility refresh: merge agent/workspace
    /// records another process (CLI/MCP secondary) created,
    /// changed, or deleted since start. Live agents are never
    /// clobbered; new workspaces get observed, archived/gone
    /// ones unobserved. No-op for non-primary cores.
    pub async fn refresh_external_state(&self) {
        if !matches!(self.start_mode(), Some(StartMode::Primary)) {
            return;
        }
        // Coalesce concurrent refreshes (list reads arrive in
        // bursts) and skip the merge entirely when no registry
        // file changed since the last successful pass. The
        // fingerprint is stat-only (path, length, mtime) over
        // the agent record files and the workspace registry
        // files, computed before merging: a change landing
        // mid-merge changes the next fingerprint, so it is
        // picked up by the following read instead of being
        // marked merged. No time-based throttle: an external
        // create is visible on the very next list.
        let mut last_fingerprint = self.inner.external_refresh.lock().await;
        // Stat walk off the async workers: concurrent list
        // callers queue on the refresh lock (async), and the
        // fingerprint itself must not pin a runtime thread.
        let fingerprint = {
            let home = self.home().to_path_buf();
            match tokio::task::spawn_blocking(move || external_state_fingerprint(&home)).await {
                Ok(fingerprint) => fingerprint,
                Err(_) => return,
            }
        };
        if *last_fingerprint == Some(fingerprint) {
            return;
        }
        let mut merged_ok = true;
        let live: std::collections::HashSet<String> = {
            let mut live: std::collections::HashSet<String> =
                self.inner.sessions.lock().await.keys().cloned().collect();
            for (id, machine) in self.inner.machines.lock().await.iter() {
                if machine.active_turn_id.is_some() {
                    live.insert(id.clone());
                }
            }
            live
        };
        let merged = self
            .registry_blocking(move |registry| registry.merge_from_disk(&live))
            .await;
        if merged.is_err() {
            merged_ok = false;
        }
        if let Ok((added, updated, removed)) = merged {
            if !added.is_empty() {
                // Read guard held across the machine seeding,
                // as before, so a delete cannot interleave
                // between the status read and the insert.
                let guard = self.inner.registry_order.read().await;
                let owned_added = added.clone();
                let statuses =
                    Self::registry_read_on(self.inner.registry.clone(), move |registry| {
                        owned_added
                            .iter()
                            .filter_map(|id| {
                                registry
                                    .get(id)
                                    .map(|record| (id.clone(), record.last_status))
                            })
                            .collect::<Vec<_>>()
                    })
                    .await;
                let mut machines = self.inner.machines.lock().await;
                for (id, status) in statuses {
                    machines.entry(id.clone()).or_insert(ManagedAgent {
                        id,
                        status,
                        active_turn_id: None,
                        run_generation: 0,
                    });
                }
                drop(machines);
                drop(guard);
            }
            for id in added.into_iter().chain(updated) {
                self.inner
                    .bus
                    .publish(CoreEvent::AgentState { agent_id: id });
            }
            // Residue first (pending-permission resolved
            // denies included), then `AgentRemoved`, matching
            // `delete_agent`'s order.
            self.prune_external_removal_residue(&removed).await;
            for id in removed {
                self.inner
                    .bus
                    .publish(CoreEvent::AgentRemoved { agent_id: id });
            }
        }
        let new_workspaces = match self
            .workspace_blocking(|store| {
                store.refresh_external().map(|ids| {
                    ids.iter()
                        .filter_map(|id| {
                            store
                                .list_workspaces(true)
                                .into_iter()
                                .find(|w| &w.workspace_id == id)
                                .cloned()
                        })
                        .collect::<Vec<_>>()
                })
            })
            .await
        {
            Ok(new_workspaces) => new_workspaces,
            Err(_) => {
                merged_ok = false;
                Vec::new()
            }
        };
        if merged_ok {
            *last_fingerprint = Some(fingerprint);
        }
        drop(last_fingerprint);
        for workspace in new_workspaces {
            if !workspace.is_archived() {
                self.observe_workspace(&workspace).await;
            }
        }
    }

    /// Stop the core: close all live sessions, keep durable
    /// state. Serializes with concurrent start/stop on the
    /// lifecycle lock and flips to `Stopping` first, so new
    /// work is refused (`require_started`) while teardown runs
    /// and a start issued meanwhile waits, then starts.
    pub async fn stop(&self) -> Result<()> {
        let _lifecycle = self.inner.lifecycle_lock.lock().await;
        if self.lifecycle_phase() != CoreLifecycle::Started {
            return Ok(());
        }
        {
            // Invalidate the live epoch first: in-flight work
            // holding the captured generation fails its next
            // recheck instead of spawning/dispatching/merging
            // after stop returns.
            let mut state = self.inner.lifecycle.lock().expect("lifecycle lock");
            state.phase = CoreLifecycle::Stopping;
            state.generation = state.generation.wrapping_add(1);
        }
        // Wake the periodic workers out of their sleeps so
        // they exit now; a tick/sweep already running finishes
        // under its generation rechecks, as before. A restart
        // mints a fresh token, so this cannot kill its workers.
        self.signal_workers();
        let result = self.stop_locked().await;
        self.set_lifecycle_phase(CoreLifecycle::Stopped);
        result
    }

    /// Stop body, run under the lifecycle lock in `Stopping`.
    async fn stop_locked(&self) -> Result<()> {
        // Observation teardown is an awaited barrier: no workspace
        // event can publish after stop resolves.
        let observations: Vec<_> = {
            let mut map = self.inner.observations.lock().await;
            map.drain().map(|(_, o)| o).collect()
        };
        for observation in observations {
            if tokio::time::timeout(STOP_TASK_DEADLINE, observation.unsubscribe())
                .await
                .is_err()
            {
                eprintln!("warning: observation unsubscribe timed out during stop");
            }
        }
        let sessions: Vec<Arc<dyn AgentSession>> = {
            let mut map = self.inner.sessions.lock().await;
            map.drain().map(|(_, s)| s).collect()
        };
        // Pending permissions die with their sessions; a
        // restart in this process must not resurrect them as
        // answerable prompts or an idle-collection veto.
        let pending_ids: Vec<String> = self
            .inner
            .pending_permissions
            .lock()
            .await
            .keys()
            .cloned()
            .collect();
        for pending_id in pending_ids {
            self.clear_pending_permissions(&pending_id, None, "core stopped")
                .await;
        }
        // Parallel: one hung provider close must not serialize
        // stop behind every other session.
        close_sessions_parallel(sessions).await;
        // Provider-level shared resources (OpenCode's serve
        // child) outlive individual sessions; without this the
        // serve process orphans on daemon shutdown, holding its
        // port and per-spawn password.
        let mut clients: Vec<Arc<dyn AgentClient>> = self
            .inner
            .providers
            .read()
            .await
            .clients
            .values()
            .cloned()
            .collect();
        // Retired clients (registry replace) shut down here
        // too, once each even if a reload retired the same
        // instance repeatedly or it is somehow current again.
        for client in self.inner.retired_clients.lock().await.drain(..) {
            if !clients.iter().any(|c| Arc::ptr_eq(c, &client)) {
                clients.push(client);
            }
        }
        shutdown_clients_parallel(clients).await;
        // Final passive checkpoint so a clean stop leaves a
        // folded WAL (the periodic worker is generation-dead
        // by now). Writable cores only: checkpointing writes.
        #[cfg(feature = "sqlite")]
        if !self.is_read_only() {
            let path = self
                .sqlite_blocking(|timeline| timeline.store().path().map(|p| p.to_path_buf()))
                .await
                .flatten();
            if let Some(path) = path {
                match tokio::task::spawn_blocking(move || {
                    agents_store::SqliteStore::checkpoint_passive(&path)
                })
                .await
                {
                    Ok(Ok((busy, log, done))) if busy != 0 => {
                        eprintln!(
                            "agents-core: final WAL checkpoint busy \
                             (log={log} checkpointed={done})"
                        );
                    }
                    Ok(Err(e)) => {
                        eprintln!("agents-core: final WAL checkpoint failed: {e}");
                    }
                    Err(e) => {
                        eprintln!("agents-core: final WAL checkpoint task failed: {e}");
                    }
                    _ => {}
                }
            }
        }
        Ok(())
    }

    // -- agents ------------------------------------------------------------

    pub async fn create_agent(&self, config: AgentSessionConfig) -> Result<AgentRecord> {
        self.create_agent_with_id(config, new_agent_id()).await
    }

    /// Provider option defaults for `provider` from
    /// `agents.providers.<id>.options` in config.json
    /// (docs/custom-providers.md). A profile (custom provider with
    /// `extends`) inherits its base provider's options record
    /// unless it sets its own; the chain is followed with a cycle
    /// guard. Core-owned keys (`supportsMcpServers`,
    /// `rpcTimeoutMs`, `clientCapabilities`) are consumed by the
    /// core/registry, not the provider, so they never reach the
    /// provider's option validation or session config.
    fn provider_option_defaults(
        &self,
        provider: &str,
        daemon: Option<&DaemonConfig>,
    ) -> Option<HashMap<String, serde_json::Value>> {
        const CORE_OPTION_KEYS: [&str; 3] =
            ["supportsMcpServers", "rpcTimeoutMs", "clientCapabilities"];
        let daemon = daemon?;
        let mut current = provider.to_string();
        let mut seen: HashSet<String> = HashSet::new();
        loop {
            if !seen.insert(current.clone()) {
                return None;
            }
            let over = daemon.agents.providers.get(&current)?;
            if let Some(options) = over.effective_options() {
                let defaults: HashMap<String, serde_json::Value> = options
                    .iter()
                    .filter(|(key, _)| !CORE_OPTION_KEYS.contains(&key.as_str()))
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect();
                return if defaults.is_empty() {
                    None
                } else {
                    Some(defaults)
                };
            }
            current = over.extends.clone()?;
        }
    }

    /// Effective `providerOptions` for a session: provider
    /// defaults deep-merged under the agent's own options (agent
    /// wins per key, plain objects merge recursively). Computed
    /// fresh at each launch/resume so edits to provider defaults
    /// apply on the next session; only the agent's own options
    /// are persisted on the record.
    fn merged_provider_options(
        &self,
        provider: &str,
        agent_options: Option<&HashMap<String, serde_json::Value>>,
        daemon: Option<&DaemonConfig>,
    ) -> Option<HashMap<String, serde_json::Value>> {
        crate::provider::merge_provider_options(
            self.provider_option_defaults(provider, daemon).as_ref(),
            agent_options,
        )
    }

    /// Creation preflight shared by plain and idempotent create:
    /// the provider must be registered and the merged
    /// `providerOptions` must pass the provider client's
    /// validation, so an unknown key is a creation error before
    /// any record (or idempotency receipt) exists.
    async fn validate_create_options(&self, config: &AgentSessionConfig) -> Result<()> {
        // Blank model/thinking are input validation, before the
        // provider lookup: storing `model: ""` made the first
        // turn fail (or silently use a default) instead of the
        // create failing as `invalid_request` / CLI exit 2.
        validate_optional_setting(config.model.as_deref(), "model")?;
        validate_optional_setting(config.thinking_option_id.as_deref(), "thinkingOptionId")?;
        let client = self
            .inner
            .providers
            .read()
            .await
            .get(&config.provider)
            .ok_or_else(|| {
                AgentsError::ProviderUnavailable(format!(
                    "no provider client registered for '{}'",
                    config.provider
                ))
            })?;
        // workspaceId must name an existing workspace: a typo
        // previously created a dangling agent no cascade or
        // workspace status ever touches. Refresh external state
        // first so a secondary core sees daemon-created
        // workspaces.
        if let Some(workspace_id) = config.workspace_id.as_deref() {
            if workspace_id.trim().is_empty() {
                return Err(AgentsError::InvalidConfig(
                    "workspaceId must not be empty".into(),
                ));
            }
            self.refresh_external_state().await;
            let exists = self
                .list_workspaces(true)
                .await
                .iter()
                .any(|w| w.workspace_id == workspace_id);
            if !exists {
                return Err(AgentsError::WorkspaceNotFound(workspace_id.to_string()));
            }
        }
        // Config re-read off the async worker (blocking pool).
        let daemon = self.load_daemon_config_async().await.ok();
        let merged = self.merged_provider_options(
            &config.provider,
            config.provider_options.as_ref(),
            daemon.as_ref(),
        );
        client.validate_provider_options(merged.as_ref())?;
        // cwd must exist as a directory at create time: a typo'd
        // path previously created the agent happily and only
        // failed obscurely at first turn spawn (real dogfood).
        let cwd = normalize_cwd(&config.cwd);
        if !std::path::Path::new(&cwd).is_dir() {
            return Err(AgentsError::InvalidConfig(format!(
                "cwd '{cwd}' does not exist or is not a directory"
            )));
        }
        // Mode must be one the provider catalog offers, same
        // rule set_mode applies; an empty catalog mode list
        // means the provider does not declare modes, so any
        // mode passes through to the provider itself.
        if let Some(mode_id) = config.mode_id.as_deref() {
            if mode_id.trim().is_empty() {
                return Err(AgentsError::InvalidConfig(
                    "modeId must not be empty".into(),
                ));
            }
            if let Ok(catalog) = client.fetch_catalog().await {
                let known: Vec<String> = catalog.modes.into_iter().map(|m| m.id).collect();
                if !known.is_empty() && !known.iter().any(|m| m == mode_id) {
                    return Err(AgentsError::InvalidConfig(format!(
                        "unknown mode '{mode_id}' for provider '{}' (known: {})",
                        config.provider,
                        known.join(", ")
                    )));
                }
            }
        }
        Ok(())
    }

    async fn create_agent_with_id(
        &self,
        config: AgentSessionConfig,
        id: String,
    ) -> Result<AgentRecord> {
        self.require_started()?;
        self.require_writable("create_agent")?;
        self.validate_create_options(&config).await?;
        // Normalize the cwd to an absolute path: the on-disk layout keys
        // agent files by cwd (`agents/{sanitized-cwd}/{id}.json`), and a
        // relative cwd would collapse every project into one directory.
        let cwd = normalize_cwd(&config.cwd);
        let mut record = AgentRecord::new(id.clone(), config.provider.clone(), cwd);
        record.workspace_id = config.workspace_id.clone();
        record.title = config.title.clone();
        record.last_mode_id = config.mode_id.clone();
        record.background = config.background;
        record.auto_archive = config.auto_archive;
        record.config = Some(SerializableConfig {
            title: config.title.clone(),
            mode_id: config.mode_id.clone(),
            model: config.model.clone(),
            thinking_option_id: config.thinking_option_id.clone(),
            // Only the agent's own providerOptions persist
            // (docs/custom-providers.md); provider defaults are
            // re-merged at each launch/resume.
            feature_values: config
                .provider_options
                .clone()
                .filter(|options| !options.is_empty()),
            extra: None,
            system_prompt: config.system_prompt.clone(),
            mcp_servers: config.mcp_servers.as_ref().map(|servers| {
                servers
                    .iter()
                    .filter_map(|(name, server)| {
                        serde_json::to_value(server).ok().map(|v| (name.clone(), v))
                    })
                    .collect()
            }),
        });
        if let Some(parent) = &config.parent_agent_id {
            label_insert_both(&mut record.labels, "parent-agent-id", parent.clone());
        }
        if config.notify_on_finish == Some(false) {
            label_insert_both(&mut record.labels, "notify-on-finish", "false".to_string());
        }
        if let Some(internal) = config.internal {
            record.internal = Some(internal);
        }
        let record = self
            .registry_blocking(move |registry| registry.insert(record))
            .await?;
        self.inner
            .machines
            .lock()
            .await
            .insert(id.clone(), ManagedAgent::new(id.clone()));
        self.inner
            .bus
            .publish(CoreEvent::AgentState { agent_id: id });
        Ok(record)
    }

    /// Claim a creation receipt, journaling the assigned id
    /// before the record exists (docs/hub.md). Returns
    /// `(assigned_id, already_claimed)`: a retry with the same
    /// key and request hash gets the originally assigned id; the
    /// same key with a different hash conflicts. The receipt
    /// stays `admitted` until [`AgentsCore::complete_creation`];
    /// an `admitted` receipt whose record is missing is a
    /// creation interrupted by restart, and the caller finishes
    /// it under the assigned id instead of minting a second one.
    async fn claim_creation(
        &self,
        namespace: &str,
        key: &str,
        hash: &str,
        assigned_id: &str,
        result_field: &str,
    ) -> Result<(String, bool)> {
        if key.is_empty() || key.len() > 256 {
            return Err(AgentsError::InvalidConfig(
                "idempotencyKey must be 1..=256 bytes".into(),
            ));
        }
        #[cfg(feature = "sqlite")]
        {
            use agents_store::ReceiptClaim;
            let result_json = serde_json::json!({ result_field: assigned_id }).to_string();
            let now = Utc::now().to_rfc3339();
            let (namespace, key, hash) = (namespace.to_string(), key.to_string(), hash.to_string());
            let (key_op, hash_op) = (key.clone(), hash.clone());
            let Some(claim) = self
                .sqlite_blocking(move |sqlite| {
                    sqlite.claim_receipt(
                        &namespace,
                        CREATION_RECEIPT_SCOPE,
                        &key_op,
                        &hash_op,
                        Some(&result_json),
                        &now,
                    )
                })
                .await
            else {
                return Err(AgentsError::storage(
                    "idempotency receipt journal unavailable (paseo.db is not open); creation not attempted",
                ));
            };
            let claim = claim?;
            match claim {
                ReceiptClaim::Claimed(_) => Ok((assigned_id.to_string(), false)),
                ReceiptClaim::Existing(record) => {
                    if record.request_hash != hash {
                        return Err(AgentsError::MessageIdConflict {
                            message_id: key.to_string(),
                        });
                    }
                    let existing_id = record
                        .result_json
                        .as_deref()
                        .and_then(|json| serde_json::from_str::<serde_json::Value>(json).ok())
                        .and_then(|value| {
                            value
                                .get(result_field)
                                .and_then(serde_json::Value::as_str)
                                .map(str::to_string)
                        })
                        .ok_or_else(|| AgentsError::RequestOutcomeUnknown {
                            message_id: key.to_string(),
                        })?;
                    Ok((existing_id, true))
                }
            }
        }
        #[cfg(not(feature = "sqlite"))]
        {
            let _ = (namespace, hash, assigned_id, result_field);
            Err(AgentsError::storage(
                "idempotency receipt journal unavailable (core built without sqlite); creation not attempted",
            ))
        }
    }

    /// Mark a creation receipt completed (best-effort: the record
    /// exists either way, and an `admitted` leftover still returns
    /// the same assigned id on retry).
    async fn complete_creation(&self, namespace: &str, key: &str) {
        #[cfg(feature = "sqlite")]
        {
            use agents_store::ReceiptState;
            let now = Utc::now().to_rfc3339();
            let (namespace, key) = (namespace.to_string(), key.to_string());
            let _ = self
                .sqlite_blocking(move |sqlite| {
                    sqlite.transition_receipt(
                        &namespace,
                        CREATION_RECEIPT_SCOPE,
                        &key,
                        &[ReceiptState::Admitted],
                        ReceiptState::Completed,
                        None,
                        &now,
                    )
                })
                .await;
        }
        #[cfg(not(feature = "sqlite"))]
        let _ = (namespace, key);
    }

    /// Roll back a creation claim rejected before the record was
    /// created, so the same key can retry.
    async fn rollback_creation(&self, namespace: &str, key: &str) {
        #[cfg(feature = "sqlite")]
        {
            let (namespace, key) = (namespace.to_string(), key.to_string());
            let _ = self
                .sqlite_blocking(move |sqlite| {
                    sqlite.delete_admitted_receipt(&namespace, CREATION_RECEIPT_SCOPE, &key)
                })
                .await;
        }
        #[cfg(not(feature = "sqlite"))]
        let _ = (namespace, key);
    }

    /// Whether a creation receipt already completed. A completed
    /// receipt whose record is gone means the record was deleted
    /// after creation; the key stays spent (outcome unknown),
    /// while an `admitted` receipt is an interrupted creation a
    /// retry finishes under the assigned id.
    async fn creation_receipt_completed(&self, namespace: &str, key: &str) -> bool {
        #[cfg(feature = "sqlite")]
        {
            use agents_store::ReceiptState;
            let (namespace, key) = (namespace.to_string(), key.to_string());
            self.sqlite_blocking(move |sqlite| {
                sqlite
                    .get_receipt(&namespace, CREATION_RECEIPT_SCOPE, &key)
                    .ok()
                    .flatten()
                    .is_some_and(|r| r.state == ReceiptState::Completed)
            })
            .await
            .unwrap_or(false)
        }
        #[cfg(not(feature = "sqlite"))]
        {
            let _ = (namespace, key);
            false
        }
    }

    /// Workspace lookup for an idempotency retry, refreshing the
    /// registry from disk first: the creating process may be
    /// another core on the same home (CLI local vs daemon), and
    /// this instance's cache predates its record. Without the
    /// refresh a completed creation read as outcome-unknown (or
    /// an admitted one pushed a duplicate row).
    async fn lookup_workspace_refreshed(&self, workspace_id: &str) -> Option<Workspace> {
        let workspace_id = workspace_id.to_string();
        self.workspace_blocking(move |registry| {
            if registry.get_workspace(&workspace_id).is_none() {
                let _ = registry.refresh_external();
            }
            registry.get_workspace(&workspace_id).cloned()
        })
        .await
    }

    /// Idempotent agent creation (`idempotencyKey`, docs/hub.md):
    /// the assigned agent id is journaled before creation, a
    /// retry after a lost acknowledgement or restart returns the
    /// durable agent without creating a second one, and reusing
    /// the key with different arguments conflicts. Deleting the
    /// agent does not make the key reusable: a completed receipt
    /// whose record is gone answers outcome-unknown. Returns the
    /// record and whether this call was a duplicate retry.
    pub async fn create_agent_idempotent(
        &self,
        config: AgentSessionConfig,
        key: &str,
    ) -> Result<(AgentRecord, bool)> {
        self.require_started()?;
        self.require_writable("create_agent")?;
        // Validate before claiming so a rejected creation leaves
        // no receipt and the key stays retryable.
        self.validate_create_options(&config).await?;
        let _guard = self.inner.creation_lock.lock().await;
        // Every create field feeds the hash: reusing the key
        // with any argument changed (system prompt, thinking
        // option, MCP servers, internal, notify-on-finish
        // included) conflicts instead of silently returning the
        // first agent. Maps hash canonically (sorted keys,
        // recursively) so insertion order is not a difference.
        // Option fields distinguish absent from empty via a
        // presence marker field.
        let options_json = config
            .provider_options
            .as_ref()
            .map(canonical_map_json)
            .unwrap_or_default();
        let mcp_json = config
            .mcp_servers
            .as_ref()
            .map(|servers| {
                let sorted: std::collections::BTreeMap<&String, &McpServerConfig> =
                    servers.iter().collect();
                let parts: Vec<String> = sorted
                    .into_iter()
                    .map(|(name, server)| {
                        let value = serde_json::to_value(server).unwrap_or_default();
                        format!(
                            "{}:{}",
                            serde_json::to_string(name).unwrap_or_default(),
                            canonical_json(&value)
                        )
                    })
                    .collect();
                format!("{{{}}}", parts.join(","))
            })
            .unwrap_or_default();
        fn opt(value: &Option<String>) -> &str {
            value.as_deref().unwrap_or("")
        }
        let present = |value: &Option<String>| if value.is_some() { "1" } else { "" };
        let hash = creation_request_hash(&[
            &config.provider,
            &normalize_cwd(&config.cwd),
            present(&config.system_prompt),
            opt(&config.system_prompt),
            present(&config.mode_id),
            opt(&config.mode_id),
            present(&config.model),
            opt(&config.model),
            present(&config.thinking_option_id),
            opt(&config.thinking_option_id),
            present(&config.title),
            opt(&config.title),
            if config.provider_options.is_some() {
                "1"
            } else {
                ""
            },
            &options_json,
            if config.mcp_servers.is_some() {
                "1"
            } else {
                ""
            },
            &mcp_json,
            tri_state(config.internal),
            present(&config.parent_agent_id),
            opt(&config.parent_agent_id),
            present(&config.workspace_id),
            opt(&config.workspace_id),
            tri_state(config.background),
            tri_state(config.auto_archive),
            tri_state(config.notify_on_finish),
        ]);
        let (assigned_id, existing) = self
            .claim_creation(
                AGENT_CREATE_RECEIPT_NAMESPACE,
                key,
                &hash,
                &new_agent_id(),
                "agentId",
            )
            .await?;
        if existing {
            let existing_record = {
                let owned_id = assigned_id.clone();
                self.registry_read(move |registry| registry.get(&owned_id).cloned())
                    .await
            };
            if let Some(record) = existing_record {
                self.complete_creation(AGENT_CREATE_RECEIPT_NAMESPACE, key)
                    .await;
                return Ok((record, true));
            }
            // Admitted but no record: creation was interrupted
            // (restart) after journaling the id. Finish it under
            // the assigned id. A completed receipt with no record
            // means the agent was deleted; the key stays spent.
            #[cfg(feature = "sqlite")]
            {
                use agents_store::ReceiptState;
                let key_owned = key.to_string();
                let state = self
                    .sqlite_blocking(move |sqlite| {
                        sqlite
                            .get_receipt(
                                AGENT_CREATE_RECEIPT_NAMESPACE,
                                CREATION_RECEIPT_SCOPE,
                                &key_owned,
                            )
                            .ok()
                            .flatten()
                            .map(|r| r.state)
                    })
                    .await
                    .flatten();
                if state == Some(ReceiptState::Completed) {
                    return Err(AgentsError::RequestOutcomeUnknown {
                        message_id: key.to_string(),
                    });
                }
            }
        }
        match self.create_agent_with_id(config, assigned_id).await {
            Ok(record) => {
                self.complete_creation(AGENT_CREATE_RECEIPT_NAMESPACE, key)
                    .await;
                Ok((record, existing))
            }
            Err(e) => {
                if !existing {
                    self.rollback_creation(AGENT_CREATE_RECEIPT_NAMESPACE, key)
                        .await;
                }
                Err(e)
            }
        }
    }

    /// Pending-permission counts per agent, `try_lock` like
    /// the sync snapshot paths always did: a contended lock
    /// reads as zero rather than queueing the snapshot behind
    /// whoever is mutating the map.
    fn pending_permission_counts(&self) -> std::collections::HashMap<String, usize> {
        self.inner
            .pending_permissions
            .try_lock()
            .map(|m| m.iter().map(|(id, v)| (id.clone(), v.len())).collect())
            .unwrap_or_default()
    }

    fn snapshot_from(
        registry: &AgentRegistry,
        pending: &std::collections::HashMap<String, usize>,
        id: &str,
    ) -> Option<AgentSnapshot> {
        let record = registry.get(id)?.clone();
        Some(AgentSnapshot {
            runtime_info: record.runtime_info.clone(),
            pending_permissions: pending.get(id).copied().unwrap_or(0),
            children: registry.children_of(id).len(),
            record,
        })
    }

    fn snapshots_from(
        registry: &AgentRegistry,
        pending: &std::collections::HashMap<String, usize>,
        include_archived: bool,
        include_background: bool,
    ) -> Vec<AgentSnapshot> {
        // Precompute child counts once: children_of per agent
        // was an O(n^2) registry scan+sort.
        let mut child_counts: std::collections::HashMap<String, usize> =
            std::collections::HashMap::new();
        for record in registry.list(true, true) {
            if !record.is_archived() {
                if let Some(parent) = record.parent_agent_id() {
                    *child_counts.entry(parent.to_string()).or_default() += 1;
                }
            }
        }
        registry
            .list(include_archived, include_background)
            .iter()
            .map(|r| AgentSnapshot {
                runtime_info: r.runtime_info.clone(),
                record: (*r).clone(),
                pending_permissions: pending.get(&r.id).copied().unwrap_or(0),
                children: child_counts.get(&r.id).copied().unwrap_or(0),
            })
            .collect()
    }

    pub fn snapshot(&self, id: &str) -> Option<AgentSnapshot> {
        // Sync in-memory read for sync contexts (the
        // `AgentsHandle` facade, tests). This waits on the std
        // lock behind an in-flight blocking-pool save (its
        // flock wait included) rather than reporting the agent
        // missing for the save's duration; the save completes
        // independently on the blocking pool, so this cannot
        // deadlock, but a caller on an async worker is pinned
        // for the wait — async callers use `snapshot_async`.
        let registry = self
            .inner
            .registry
            .read()
            .expect("agent registry lock poisoned");
        Self::snapshot_from(&registry, &self.pending_permission_counts(), id)
    }

    /// [`AgentsCore::snapshot`] for async callers: the
    /// registry read goes through `registry_read`, so a
    /// wedged in-flight save queues this future (tokio read
    /// guard, then the blocking pool if the std lock is still
    /// held) instead of pinning the async worker for the
    /// save's whole flock wait. Same result, including
    /// waiting out the save rather than reporting the agent
    /// missing. Must not be called while holding the
    /// registry-order guard (see `registry_read`).
    pub async fn snapshot_async(&self, id: &str) -> Option<AgentSnapshot> {
        let pending = self.pending_permission_counts();
        let id = id.to_string();
        self.registry_read(move |registry| Self::snapshot_from(registry, &pending, &id))
            .await
    }

    pub fn list_snapshots(
        &self,
        include_archived: bool,
        include_background: bool,
    ) -> Vec<AgentSnapshot> {
        // Waits behind an in-flight save, like `snapshot`:
        // an empty list for a save's whole flock wait would
        // read as every agent deleted. Sync contexts only;
        // async callers use `list_snapshots_async`.
        let registry = self
            .inner
            .registry
            .read()
            .expect("agent registry lock poisoned");
        Self::snapshots_from(
            &registry,
            &self.pending_permission_counts(),
            include_archived,
            include_background,
        )
    }

    /// [`AgentsCore::list_snapshots`] for async callers; see
    /// [`AgentsCore::snapshot_async`].
    pub async fn list_snapshots_async(
        &self,
        include_archived: bool,
        include_background: bool,
    ) -> Vec<AgentSnapshot> {
        let pending = self.pending_permission_counts();
        self.registry_read(move |registry| {
            Self::snapshots_from(registry, &pending, include_archived, include_background)
        })
        .await
    }

    /// Per-session MCP servers: operator-configured servers from
    /// the agent record plus the injected core tools server
    /// (`paseo` -> `agents-mcp --home <home> --provider <id>
    /// --caller-agent <agent-id>`),
    /// unless the resolved tool policy disables core tools or no
    /// agents-mcp binary is discoverable. The injected server is
    /// how `paseoTools`/`daemon.tools` reach a live session: the
    /// MCP process re-resolves the same policy for the provider.
    fn session_mcp_servers(
        &self,
        record: &AgentRecord,
        cfg: &SerializableConfig,
        daemon: &std::result::Result<DaemonConfig, String>,
    ) -> Option<HashMap<String, McpServerConfig>> {
        let mut servers: HashMap<String, McpServerConfig> = cfg
            .mcp_servers
            .as_ref()
            .map(|stored| {
                stored
                    .iter()
                    .filter_map(|(name, value)| {
                        serde_json::from_value::<McpServerConfig>(value.clone())
                            .ok()
                            .map(|server| (name.clone(), server))
                    })
                    .collect()
            })
            .unwrap_or_default();
        if record.provider != "mock"
            && !servers.contains_key("agents-core")
            && !servers.contains_key("paseo")
        {
            let daemon = match daemon {
                Ok(config) => config,
                Err(e) => {
                    eprintln!("agents-core: config load failed, MCP injection disabled: {e}");
                    return if servers.is_empty() {
                        None
                    } else {
                        Some(servers)
                    };
                }
            };
            let provider_override = daemon.agents.providers.get(&record.provider);
            let policy = crate::tools::ToolPolicy::resolve_daemon(
                &daemon.daemon,
                provider_override.and_then(|p| p.agents_tools.as_ref()),
            );
            // Opt-outs: operator `options.supportsMcpServers:
            // false`, or a provider client that cannot consume
            // per-session MCP servers (capability honesty).
            let opted_out = provider_override
                .map(|p| !p.supports_mcp_servers())
                .unwrap_or(false)
                || self
                    .inner
                    .providers
                    .try_read()
                    .ok()
                    .and_then(|providers| providers.get(&record.provider))
                    .map(|client| !client.capabilities_snapshot().supports_mcp_servers)
                    .unwrap_or(false);
            if policy.enabled && !opted_out {
                if let Some(binary) = find_agents_mcp_binary() {
                    servers.insert(
                        "agents-core".to_string(),
                        McpServerConfig::Stdio {
                            command: binary.to_string_lossy().to_string(),
                            args: Some(vec![
                                "--home".to_string(),
                                self.inner.config.home.to_string_lossy().to_string(),
                                "--provider".to_string(),
                                record.provider.clone(),
                                "--caller-agent".to_string(),
                                record.id.clone(),
                            ]),
                            env: None,
                            always_load: None,
                        },
                    );
                }
            }
        }
        if servers.is_empty() {
            None
        } else {
            Some(servers)
        }
    }

    /// Sync variant for tests; async paths use
    /// [`Self::session_config_for_async`].
    #[cfg(test)]
    fn session_config_for(&self, record: &AgentRecord) -> AgentSessionConfig {
        let daemon = self.load_daemon_config().map_err(|e| e.to_string());
        self.session_config_with_daemon(record, &daemon)
    }

    /// [`Self::session_config_for`] with the config re-read on
    /// the blocking pool: session creation/resume and provider
    /// switches run on async workers, and a contended
    /// `config.json` flock must not pin one. One read feeds MCP
    /// injection, `appendSystemPrompt`, and provider-option
    /// defaults, so the three can no longer observe different
    /// config versions within one session build.
    async fn session_config_for_async(&self, record: &AgentRecord) -> AgentSessionConfig {
        let daemon = self
            .load_daemon_config_async()
            .await
            .map_err(|e| e.to_string());
        self.session_config_with_daemon(record, &daemon)
    }

    fn session_config_with_daemon(
        &self,
        record: &AgentRecord,
        daemon: &std::result::Result<DaemonConfig, String>,
    ) -> AgentSessionConfig {
        let cfg = record.config.clone().unwrap_or_default();
        let mcp_servers = self.session_mcp_servers(record, &cfg, daemon);
        // `daemon.appendSystemPrompt` (config.json) and the
        // embedder's `CoreConfig.append_system_prompt` append to
        // the agent's own system prompt at session creation, so a
        // config change reaches the next session (docs/data-model.md).
        let daemon_append = daemon
            .as_ref()
            .ok()
            .and_then(|c| c.daemon.append_system_prompt.clone());
        let system_prompt = compose_system_prompt(
            cfg.system_prompt.as_deref(),
            [
                self.inner.config.append_system_prompt.as_deref(),
                daemon_append.as_deref(),
            ],
        );
        AgentSessionConfig {
            provider: record.provider.clone(),
            cwd: record.cwd.clone(),
            system_prompt,
            mode_id: record.last_mode_id.clone().or(cfg.mode_id),
            model: cfg.model,
            thinking_option_id: cfg.thinking_option_id,
            title: record.title.clone(),
            // Provider defaults deep-merged under the agent's
            // persisted options at each launch/resume
            // (docs/custom-providers.md).
            provider_options: self.merged_provider_options(
                &record.provider,
                cfg.feature_values.as_ref(),
                daemon.as_ref().ok(),
            ),
            mcp_servers,
            internal: record.internal,
            parent_agent_id: record.parent_agent_id().map(str::to_string),
            workspace_id: record.workspace_id.clone(),
            background: record.background,
            auto_archive: record.auto_archive,
            notify_on_finish: None,
        }
    }

    /// Ensure a live provider session exists for the agent (create or
    /// resume from its persistence handle).
    async fn ensure_session(&self, id: &str, generation: u64) -> Result<Arc<dyn AgentSession>> {
        // Stale-epoch callers get nothing: not a cached live
        // session (that belongs to the new epoch), and no new
        // provider session spawned after stop.
        self.require_generation(generation)?;
        // Provider death mid-turn (stdout EOF, server death,
        // grace-expiry kill) bricks the cached session: every
        // later turn would fail on the dead transport forever.
        // Evict it and respawn below via resume/create. The
        // dead session's own persistence handle wins over the
        // record's — it is the freshest (e.g. Pi's session file
        // only exists after the first turn).
        let mut dead_handle = None;
        // Bind first: a lock guard temporary in an `if let`
        // scrutinee would live for the whole block and deadlock
        // the eviction re-lock below.
        let cached = self.inner.sessions.lock().await.get(id).cloned();
        if let Some(session) = cached {
            // A session whose provider was removed/disabled —
            // or whose config fingerprint changed — in a
            // registry replace while it was mid-turn is
            // evicted once idle instead of serving new turns
            // from cache forever (removed: the lookup below
            // then fails ProviderUnavailable; changed: it
            // respawns under the new config). Mid-turn/pending
            // sessions keep serving their current turn.
            let (provider_gone, current_fingerprint) = {
                let registry = self.inner.providers.read().await;
                (
                    registry.get(session.provider()).is_none(),
                    registry.fingerprint(session.provider()).map(str::to_string),
                )
            };
            let recorded_fingerprint = self
                .inner
                .session_fingerprints
                .lock()
                .await
                .get(id)
                .cloned()
                .flatten();
            let stale = provider_gone || recorded_fingerprint != current_fingerprint;
            if stale && !session.is_turn_active() && session.get_pending_permissions().is_empty() {
                let removed = {
                    let mut sessions = self.inner.sessions.lock().await;
                    match sessions.get(id) {
                        Some(existing) if Arc::ptr_eq(existing, &session) => sessions.remove(id),
                        _ => None,
                    }
                };
                if let Some(evicted) = removed {
                    self.inner.session_fingerprints.lock().await.remove(id);
                    let _ = evicted.close().await;
                }
            } else if !session.is_dead() {
                return Ok(session);
            }
            dead_handle = session.describe_persistence();
            let removed = {
                let mut sessions = self.inner.sessions.lock().await;
                match sessions.get(id) {
                    Some(existing) if Arc::ptr_eq(existing, &session) => sessions.remove(id),
                    _ => None,
                }
            };
            if let Some(dead) = removed {
                let _ = dead.close().await;
            } else if let Some(current) = self.inner.sessions.lock().await.get(id).cloned() {
                // Swapped concurrently; the replacement is the
                // live session unless it too is dead.
                if !current.is_dead() {
                    return Ok(current);
                }
            }
        }
        let record = {
            let owned_id = id.to_string();
            self.registry_read(move |registry| registry.get(&owned_id).cloned())
                .await
        }
        .ok_or_else(|| AgentsError::AgentNotFound(id.to_string()))?;
        // Counted before the client lookup: a registry replace
        // retiring the client grabbed below must not prune it
        // while this creation is in flight (the session is not
        // in the sessions map until it is inserted).
        let _creation =
            SessionCreationGuard::new(self.inner.session_creations.clone(), &record.provider);
        let (client, fingerprint) = {
            let registry = self.inner.providers.read().await;
            let client = registry
                .get(&record.provider)
                .ok_or_else(|| AgentsError::ProviderUnavailable(record.provider.clone()))?;
            let fingerprint = registry.fingerprint(&record.provider).map(str::to_string);
            (client, fingerprint)
        };
        let config = self.session_config_for_async(&record).await;
        let handle = dead_handle.or_else(|| record.persistence.clone());
        let session = if let Some(handle) = &handle {
            match client.resume_session(handle, &config).await {
                Ok(session) => session,
                // Only a typed stale handle falls back to a fresh
                // session (logged: history continuity is lost).
                // Auth/config/transport failures propagate —
                // falling back would mask them and silently drop
                // the provider conversation.
                Err(e) if e.is_stale_session_handle() => {
                    eprintln!(
                        "agents-core: agent {id} resume failed ({e}); starting a fresh {} session",
                        record.provider
                    );
                    client.create_session(&config).await?
                }
                Err(e) => return Err(e),
            }
        } else {
            client.create_session(&config).await?
        };
        // Stop may have landed while the provider spawned:
        // close the new session instead of registering a live
        // session stop already returned past.
        if let Err(e) = self.require_generation(generation) {
            let _ = session.close().await;
            return Err(e);
        }
        self.inner
            .sessions
            .lock()
            .await
            .insert(id.to_string(), session.clone());
        self.inner
            .session_clients
            .lock()
            .await
            .insert(id.to_string(), client);
        self.inner
            .session_fingerprints
            .lock()
            .await
            .insert(id.to_string(), fingerprint);
        Ok(session)
    }

    /// Refuse work for an archived (soft-deleted) agent: a prompt
    /// or turn must never resurrect it or its provider session.
    /// Unknown agents keep the `AgentNotFound` taxonomy. Public
    /// so the CLI `run --detach` preflight can refuse an
    /// unknown/archived agent before spawning a worker whose
    /// stdio is discarded (the failure was silent success).
    pub async fn require_agent_not_archived(&self, id: &str) -> Result<()> {
        let owned_id = id.to_string();
        let archived = self
            .registry_read(move |registry| {
                registry.get(&owned_id).map(|record| record.is_archived())
            })
            .await
            .ok_or_else(|| AgentsError::AgentNotFound(id.to_string()))?;
        if archived {
            return Err(AgentsError::AgentArchived(id.to_string()));
        }
        Ok(())
    }

    /// Run one turn on an agent, then drain any queued follow-ups.
    /// Serialized per agent by the operation lock: a concurrent
    /// run / switch dispatch / archive for the same agent waits
    /// instead of racing the record and session swap.
    pub async fn run_agent(&self, id: &str, prompt: &str) -> Result<AgentRunResult> {
        self.run_agent_with_user_message_id(id, prompt, None).await
    }

    /// [`AgentsCore::run_agent`] where the canonical user timeline
    /// row carries `user_message_id` (a client-supplied prompt
    /// `messageId`) instead of a generated id.
    async fn run_agent_with_user_message_id(
        &self,
        id: &str,
        prompt: &str,
        user_message_id: Option<&str>,
    ) -> Result<AgentRunResult> {
        validate_prompt(prompt)?;
        let generation = self.require_started_generation()?;
        self.run_agent_in_generation(id, prompt, user_message_id, generation)
            .await
    }

    /// [`AgentsCore::run_agent_with_user_message_id`] under a
    /// caller-captured generation: work admitted in one start
    /// epoch (the parent finish notice) must not re-capture a
    /// fresh generation after a stop+restart and run in the
    /// new epoch. The generation is rechecked after the op
    /// lock, as on the capturing path.
    async fn run_agent_in_generation(
        &self,
        id: &str,
        prompt: &str,
        user_message_id: Option<&str>,
        generation: u64,
    ) -> Result<AgentRunResult> {
        validate_prompt(prompt)?;
        self.require_writable("run_agent")?;
        let lock = self.agent_op_lock(id).await;
        let guard = lock.lock().await;
        // Stop while queued on the op lock: no turn, no new
        // provider session after stop returns.
        self.require_generation(generation)?;
        let mut result = self
            .run_turn_recorded(id, prompt, prompt, user_message_id, generation)
            .await?;
        // autoArchive: archive after the first terminal turn event
        // (completed/failed/canceled all settle through run_turn),
        // before any queued follow-up can dispatch.
        match self.maybe_auto_archive(id).await {
            AutoArchive::NotArchived => {}
            AutoArchive::Archived(workspace_to_archive) => {
                // Lock ordering: workspace lane -> agent op lock
                // (archive_workspace cascades into archive_agent).
                // Taking the lane while holding this agent's op
                // lock deadlocked against a concurrent workspace
                // archive waiting on that op lock, so the isolated
                // workspace archives only after the guard drops.
                drop(guard);
                if let Some(workspace_id) = workspace_to_archive {
                    let _ = self.archive_workspace(&workspace_id).await;
                }
                return Ok(result);
            }
        }
        // Drain the queue: queued messages dispatch after the turn settles.
        // A stop during the turn leaves queued messages for the
        // next start's restored-queue dispatch; the settled
        // turn's result still returns.
        match self.drain_queue_locked(id, generation).await {
            Ok(Some(drained)) => result = drained,
            Ok(None) => {}
            Err(AgentsError::NotStarted) if !self.is_current_generation(generation) => {}
            Err(e) => return Err(e),
        }
        Ok(result)
    }

    /// Drain the agent's queue batch by batch. Caller holds the
    /// per-agent operation lock. A switch batch always dispatches
    /// alone through the switch executor — its prompt is never
    /// text-joined into a batch for the current provider. On a
    /// pre-dispatch failure (including a pre-swap switch failure)
    /// the batch returns to the front of the queue and the queue
    /// is held, never dropped; a post-swap prompt failure surfaces
    /// with the batch consumed and the queue held behind it.
    async fn drain_queue_locked(
        &self,
        id: &str,
        generation: u64,
    ) -> Result<Option<AgentRunResult>> {
        let mut last = None;
        loop {
            // Per batch: a stop between batches leaves the
            // rest queued instead of dispatching after stop.
            self.require_generation(generation)?;
            // A dispatching entry under the op lock means an
            // aborted drain's cleanup has not run yet (a live
            // drain removes its entry before the next batch):
            // do not dispatch rows behind it ahead of the
            // batch cleanup is about to return/hold.
            if self
                .inner
                .dispatching
                .lock()
                .await
                .get(id)
                .is_some_and(|rows| !rows.is_empty())
            {
                break;
            }
            let batch = {
                let mut queues = self.inner.queues.lock().await;
                match queues.get_mut(id) {
                    Some(q) => q.take_dispatch_batch(),
                    None => None,
                }
            };
            let Some(batch) = batch else { break };
            if batch.is_empty() {
                break;
            }
            // Abort guard before the first await after taking
            // the batch: pre-dispatch cleanup returns it to
            // the held queue (see `DispatchPhase`).
            let mut cleanup = DispatchCleanupGuard::batch(self, id, &batch);
            // The batch leaves the durable queue before dispatch:
            // a crash mid-turn is outcome-unknown via the receipt
            // journal, never a blind resubmission from the queue.
            // It stays visible as dispatching rows meanwhile.
            self.inner
                .dispatching
                .lock()
                .await
                .insert(id.to_string(), batch.clone());
            // Fail closed: the durable removal of the batch must
            // land before the provider sees it. A logged-only
            // failure here left the rows durable, so a restart
            // resubmitted a batch that already ran (duplicate).
            if let Err(e) = self.persist_queue(id).await {
                self.inner.dispatching.lock().await.remove(id);
                let mut queues = self.inner.queues.lock().await;
                if let Some(q) = queues.get_mut(id) {
                    q.return_batch(batch);
                    q.hold();
                }
                drop(queues);
                self.publish_queue_changed(id);
                cleanup.disarm();
                return Err(e);
            }
            self.publish_queue_changed(id);
            // Provider handoff (receipt transition first)
            // starts here: an abort from now on consumes the
            // batch and holds the queue.
            cleanup.mark_dispatching();
            let dispatched = self.dispatch_batch_locked(id, &batch, generation).await;
            if matches!(&dispatched, Err(failure) if failure.return_batch) {
                // The batch returns to the queue; cover the
                // settle awaits below with pre-dispatch
                // cleanup so an abort there cannot consume it.
                cleanup.mark_pre_dispatch();
            }
            self.inner.dispatching.lock().await.remove(id);
            match dispatched {
                Ok(result) => {
                    last = Some(result);
                    self.publish_queue_changed(id);
                    cleanup.disarm();
                }
                Err(failure) => {
                    let mut queues = self.inner.queues.lock().await;
                    if let Some(q) = queues.get_mut(id) {
                        if failure.return_batch {
                            q.return_batch(batch);
                        }
                        q.hold();
                    }
                    drop(queues);
                    self.persist_queue_logged(id).await;
                    self.publish_queue_changed(id);
                    cleanup.disarm();
                    return Err(failure.error);
                }
            }
        }
        Ok(last)
    }

    /// Dispatch one queue batch. Caller holds the operation lock.
    async fn dispatch_batch_locked(
        &self,
        id: &str,
        batch: &[QueuedMessage],
        generation: u64,
    ) -> std::result::Result<AgentRunResult, DispatchFailure> {
        if batch.iter().any(|m| m.provider_switch.is_some()) {
            // The divider invariant: a switch shares a prompt with
            // nothing. `take_dispatch_batch` guarantees this; if a
            // batch ever violates it, hold it rather than joining
            // the switch prompt into the wrong provider's turn.
            if batch.len() != 1 {
                return Err(DispatchFailure::return_batch(AgentsError::Other(
                    "provider switch batch must dispatch alone".into(),
                )));
            }
            return self
                .execute_provider_switch_locked(id, &batch[0], generation)
                .await;
        }
        let joined = batch
            .iter()
            .map(|m| &*m.text)
            .collect::<Vec<_>>()
            .join("\n");
        // Receipts move to `dispatching` before the provider can
        // receive the batch, so a crash from here leaves an
        // outcome-unknown receipt instead of a resubmittable one.
        let receipted: Vec<(String, ActiveTurnBehavior)> = batch
            .iter()
            .filter(|m| m.has_receipt)
            .map(|m| (m.message_id.clone(), m.behavior))
            .collect();
        // Fail closed, all-or-none: without the durable
        // `dispatching` transition a crash mid-turn would leave
        // an `admitted` receipt a retry could resubmit, and a
        // part-moved batch would strand its head as
        // outcome-unknown while the batch itself is held.
        match self
            .transition_prompt_receipts(
                id,
                &receipted,
                ReceiptFrom::Admitted,
                ReceiptTo::Dispatching,
                SendMessageStatus::Dispatched,
            )
            .await
        {
            Ok(true) => {}
            Ok(false) => {
                return Err(DispatchFailure::return_batch(AgentsError::storage(
                    format!(
                        "a prompt receipt for agent {id} was not in admitted state; batch held"
                    ),
                )));
            }
            Err(e) => return Err(DispatchFailure::return_batch(e)),
        }
        // A lone receipted message owns the canonical user row id;
        // a joined batch keeps the generated row id (one row, many
        // message ids — no single owner).
        let user_message_id = if batch.len() == 1 && batch[0].has_receipt {
            Some(batch[0].message_id.as_str())
        } else {
            None
        };
        let result = self
            .run_turn_recorded(id, &joined, &joined, user_message_id, generation)
            .await;
        match &result {
            Ok(_) => {
                let _ = self
                    .transition_prompt_receipts(
                        id,
                        &receipted,
                        ReceiptFrom::Dispatching,
                        ReceiptTo::Completed,
                        SendMessageStatus::Dispatched,
                    )
                    .await;
            }
            Err(_) => {
                // The batch returns to the queue (see
                // `drain_queue_locked`) and will dispatch again in
                // this process, so receipts revert to `admitted`
                // rather than stranding as outcome-unknown.
                let _ = self
                    .transition_prompt_receipts(
                        id,
                        &receipted,
                        ReceiptFrom::Dispatching,
                        ReceiptTo::Admitted,
                        SendMessageStatus::Queued,
                    )
                    .await;
            }
        }
        result.map_err(DispatchFailure::return_batch)
    }

    /// Restore persisted queues into memory at startup; returns
    /// agent ids with a non-held, non-empty restored queue for
    /// the caller to drain once started. Items for unknown or
    /// archived agents are dropped (and the mirror re-synced).
    /// A receipted item whose receipt is `dispatching` from a
    /// previous process is dropped too: its outcome is unknown
    /// and resubmitting could duplicate provider work — the
    /// receipt journal answers outcome-unknown on retry.
    async fn restore_queues(&self) -> Vec<String> {
        #[cfg(feature = "sqlite")]
        {
            // Restart (or stop/start of this core): no queue
            // counts as already persisted, so the restore
            // re-sync below always writes (see
            // `Inner::queue_persisted_fingerprints`).
            self.inner
                .queue_persisted_fingerprints
                .lock()
                .unwrap()
                .clear();
            let grouped = {
                match self.sqlite_blocking(|sqlite| sqlite.load_queues()).await {
                    Some(loaded) => match loaded {
                        Ok(grouped) => grouped,
                        Err(e) => {
                            // A corrupt row/db must not read as an
                            // empty queue: freeze persistence so
                            // the in-memory mirror can never
                            // overwrite rows we failed to load.
                            eprintln!(
                                "error: persisted queues could not be loaded: {e}; \
                                 queue persistence frozen, persisted rows preserved"
                            );
                            *self.inner.queue_store_error.lock().await =
                                Some(format!("persisted queues could not be loaded: {e}"));
                            return Vec::new();
                        }
                    },
                    None => Vec::new(),
                }
            };
            if grouped.is_empty() {
                return Vec::new();
            }
            // One registry pass for every group, then one
            // batched (chunked) receipt-state query for every
            // receipted item of a known agent, instead of a
            // registry read per group and a blocking receipt
            // lookup per item. Group/item order, held flags,
            // and the persist/insert sequence below are
            // unchanged; only the reads are hoisted.
            let known: Vec<bool> = {
                let ids: Vec<String> = grouped
                    .iter()
                    .map(|(agent_id, _, _)| agent_id.clone())
                    .collect();
                self.registry_read(move |registry| {
                    ids.iter()
                        .map(|id| registry.get(id).map(|r| !r.is_archived()).unwrap_or(false))
                        .collect()
                })
                .await
            };
            let receipt_keys: Vec<(String, String)> = grouped
                .iter()
                .zip(&known)
                .filter(|(_, known)| **known)
                .flat_map(|((agent_id, items, _), _)| {
                    items
                        .iter()
                        .filter(|item| item.has_receipt)
                        .map(|item| (agent_id.clone(), item.message_id.clone()))
                })
                .collect();
            // Per-key results aligned with `receipt_keys`.
            let mut receipt_states: Vec<
                std::result::Result<Option<agents_store::ReceiptState>, String>,
            > = Vec::with_capacity(receipt_keys.len());
            if !receipt_keys.is_empty() {
                let query_keys = receipt_keys.clone();
                match self
                    .sqlite_blocking(move |sqlite| {
                        sqlite.receipt_states(PROMPT_RECEIPT_NAMESPACE, &query_keys)
                    })
                    .await
                {
                    Some(Ok(states)) if states.len() == receipt_keys.len() => {
                        receipt_states.extend(states.into_iter().map(Ok));
                    }
                    Some(Ok(_)) | Some(Err(_)) => {
                        // Batch failed (or answered misaligned):
                        // fall back to per-key reads on this
                        // error path only, so one corrupt receipt
                        // row freezes/skips exactly its own item
                        // below instead of holding out every
                        // receipted item in its chunk.
                        for (agent_owned, message_owned) in &receipt_keys {
                            let (agent_owned, message_owned) =
                                (agent_owned.clone(), message_owned.clone());
                            let state = match self
                                .sqlite_blocking(move |sqlite| {
                                    sqlite.get_receipt(
                                        PROMPT_RECEIPT_NAMESPACE,
                                        &agent_owned,
                                        &message_owned,
                                    )
                                })
                                .await
                            {
                                Some(Ok(record)) => Ok(record.map(|r| r.state)),
                                Some(Err(e)) => Err(e.to_string()),
                                None => Ok(None),
                            };
                            receipt_states.push(state);
                        }
                    }
                    None => {
                        receipt_states.resize_with(receipt_keys.len(), || Ok(None));
                    }
                }
            }
            let mut receipt_states = receipt_states.into_iter();
            let mut drain = Vec::new();
            for ((agent_id, items, held), known) in grouped.into_iter().zip(known) {
                if !known {
                    self.persist_queue_logged(&agent_id).await;
                    continue;
                }
                let mut kept = Vec::new();
                for item in items {
                    if item.has_receipt {
                        let state = match receipt_states
                            .next()
                            .expect("one receipt result per receipted item")
                        {
                            Ok(state) => state,
                            Err(e) => {
                                // Unknown receipt state: neither
                                // resubmit (could duplicate) nor
                                // drop-and-overwrite. Freeze
                                // persistence and hold the row
                                // out of dispatch this start.
                                eprintln!(
                                    "error: receipt lookup for queued {} failed: {e}; \
                                     queue persistence frozen",
                                    item.message_id
                                );
                                *self.inner.queue_store_error.lock().await =
                                    Some(format!("receipt lookup failed: {e}"));
                                continue;
                            }
                        };
                        if state == Some(agents_store::ReceiptState::Dispatching)
                            || state == Some(agents_store::ReceiptState::Completed)
                        {
                            continue;
                        }
                    }
                    kept.push(item);
                }
                if kept.is_empty() {
                    self.persist_queue_logged(&agent_id).await;
                    continue;
                }
                self.inner
                    .queues
                    .lock()
                    .await
                    .insert(agent_id.clone(), MessageQueue::restore(kept, held));
                self.persist_queue_logged(&agent_id).await;
                if !held {
                    drain.push(agent_id);
                }
            }
            drain
        }
        #[cfg(not(feature = "sqlite"))]
        {
            Vec::new()
        }
    }

    /// Mirror the agent's queue into the durable queue store
    /// after a mutation (restart recovery). Best-effort at
    /// dispatch-side call sites; admission sites propagate the
    /// error so a message is never acknowledged as queued when
    /// it was not saved.
    async fn persist_queue(&self, id: &str) -> Result<()> {
        let _persist_guard = self.inner.queue_persist_lock.lock().await;
        self.persist_queue_locked(id, None).await
    }

    /// [`Self::persist_queue`] with `queue_persist_lock` already
    /// held. Admission holds that lock across the in-memory admit
    /// and the claim+persist, so a drain that takes the new row
    /// cannot dispatch it before its receipt is durable (the
    /// drain's own persist waits on the same lock, before the
    /// provider handoff). `held_override` is the held state to
    /// mirror when admission is about to reopen the queue.
    async fn persist_queue_locked(&self, id: &str, held_override: Option<bool>) -> Result<()> {
        // The sync-gate permit is taken before the snapshot and
        // moved into the blocking closure (see
        // `Inner::queue_sync_gate`): a detached sync from an
        // aborted persist lands — and records its fingerprint —
        // before this snapshot/fingerprint check runs, so the
        // skip decision and the sync order both see it.
        let permit = self
            .inner
            .queue_sync_gate
            .clone()
            .acquire_owned()
            .await
            .expect("queue sync gate closed");
        self.persist_queue_locked_with_permit(id, held_override, permit)
            .await
    }

    /// [`Self::persist_queue_locked`] with the sync-gate permit
    /// already held (the abort-rollback cleanup holds it across
    /// its receipt check + queue mutation + this persist, so a
    /// detached claim+sync cannot land in between).
    async fn persist_queue_locked_with_permit(
        &self,
        id: &str,
        held_override: Option<bool>,
        permit: tokio::sync::OwnedSemaphorePermit,
    ) -> Result<()> {
        // The durable queue belongs to the primary daemon: a
        // secondary core starts with an empty in-memory queue
        // map, so mirroring its view would replace (erase) the
        // daemon's persisted rows for the agent on switch /
        // archive / delete / rewind. Secondary queue mutations
        // stay in-process; routing them to the daemon is the
        // queue CLI's existing path.
        if matches!(
            self.start_mode(),
            Some(StartMode::Secondary) | Some(StartMode::ReadOnly)
        ) {
            return Ok(());
        }
        #[cfg(feature = "sqlite")]
        {
            if let Some(error) = self.inner.queue_store_error.lock().await.clone() {
                return Err(AgentsError::storage(format!(
                    "{error}; queued message not acknowledged as durable"
                )));
            }
            // Fingerprint from cached descriptors first, under
            // the queues lock, and build the light snapshot only
            // when it changed: an unchanged persist clones and
            // hashes no text at all. The fingerprint map (std
            // mutex, held briefly, never across an await) is
            // checked under the same lock acquisition so the
            // recorded fingerprint always matches the snapshot
            // synced below; lock order queues -> fingerprints.
            let (items, held, fingerprint) = {
                let queues = self.inner.queues.lock().await;
                let (held, fingerprint) = match queues.get(id) {
                    Some(q) => {
                        let held = held_override.unwrap_or_else(|| q.is_held());
                        (held, q.persist_fingerprint(held))
                    }
                    None => {
                        let held = held_override.unwrap_or(false);
                        (held, crate::tasks::queue_persist_fingerprint(&[], held))
                    }
                };
                // Unchanged since the last successful sync (the
                // store-error freeze above still fails closed
                // first): the durable rows already mirror this
                // queue+held, so skip the whole-queue replace.
                // `seq` renumbers and `dispatching` flips alone
                // also skip: neither is mirrored durably.
                if self
                    .inner
                    .queue_persisted_fingerprints
                    .lock()
                    .unwrap()
                    .get(id)
                    == Some(&fingerprint)
                {
                    return Ok(());
                }
                let items = queues.get(id).map(|q| q.persist_rows()).unwrap_or_default();
                (items, held, fingerprint)
            };
            let id_owned = id.to_string();
            let fingerprints = self.inner.queue_persisted_fingerprints.clone();
            let test_gate = self.queue_persist_test_gate();
            match self
                .sqlite_blocking(move |sqlite| {
                    // The permit rides into the closure: it
                    // releases only when this sync lands, even
                    // if the awaiting future was aborted.
                    let _permit = permit;
                    if let Some(gate) = &test_gate {
                        gate.block_once();
                    }
                    let result = sqlite.sync_queue_rows(&id_owned, &items, held);
                    if result.is_ok() {
                        // Record inside the closure, on success
                        // only: aborting the await after the
                        // commit used to leave the fingerprint
                        // stale, so a later revert to the
                        // previously persisted queue wrongly
                        // skipped its sync. A failed sync leaves
                        // the old fingerprint, so the next
                        // persist retries instead of skipping.
                        fingerprints
                            .lock()
                            .unwrap()
                            .insert(id_owned.clone(), fingerprint);
                    }
                    result
                })
                .await
            {
                Some(result) => result?,
                // Writable primary with no store open and no
                // recorded open error should not happen (start
                // records it); refuse rather than ack volatile.
                None if matches!(self.start_mode(), Some(StartMode::Primary)) => {
                    return Err(AgentsError::storage(
                        "durable queue store is not open; queued message not acknowledged",
                    ));
                }
                None => {}
            }
            Ok(())
        }
        #[cfg(not(feature = "sqlite"))]
        {
            let _ = (id, held_override, permit);
            Ok(())
        }
    }

    /// The installed queue-persist test gate, if any (see
    /// `QueuePersistTestGate`). Always `None` outside tests.
    #[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
    fn queue_persist_test_gate(&self) -> Option<Arc<QueuePersistTestGate>> {
        #[cfg(test)]
        {
            self.inner.queue_persist_test_gate.lock().unwrap().clone()
        }
        #[cfg(not(test))]
        {
            None
        }
    }

    /// [`AgentsCore::persist_queue`] logging instead of failing:
    /// dispatch already happened, so a mirror failure must not
    /// undo it; the next mutation re-syncs the whole queue.
    async fn persist_queue_logged(&self, id: &str) {
        if let Err(e) = self.persist_queue(id).await {
            eprintln!("warning: queue persist for agent {id} failed: {e}");
        }
    }

    /// The agent's queued messages, in dispatch order. Rows
    /// currently dispatching are not included; see
    /// [`AgentsCore::queue_snapshot`] for the full queue track.
    pub async fn queued_messages(&self, id: &str) -> Vec<QueuedMessage> {
        self.inner
            .queues
            .lock()
            .await
            .get(id)
            .map(|q| q.peek_all().into_iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Announce a queue mutation to subscribers and bump the
    /// agent's queue version, so snapshots carry a cursor that
    /// changes on every mutation (every mutation path publishes
    /// through here).
    fn publish_queue_changed(&self, id: &str) {
        {
            // Process-global monotonic version (see
            // `Inner::queue_versions`): a pruned-then-recreated
            // entry can never re-issue an old cursor.
            let version = self
                .inner
                .queue_version_counter
                .fetch_add(1, Ordering::SeqCst)
                .saturating_add(1);
            self.inner
                .queue_versions
                .lock()
                .unwrap()
                .insert(id.to_string(), version);
        }
        self.inner.bus.publish(CoreEvent::QueueChanged {
            agent_id: id.to_string(),
        });
    }

    fn queue_cursor(&self, id: &str) -> String {
        let version = self
            .inner
            .queue_versions
            .lock()
            .unwrap()
            .get(id)
            .copied()
            .unwrap_or(0);
        format!("{}:{version}", self.inner.queue_epoch)
    }

    /// The agent's queue track: held state plus every row in
    /// dispatch order, dispatching rows included. Unknown agent
    /// is [`AgentsError::AgentNotFound`]; an agent with no queue
    /// reads as empty and not held.
    pub async fn queue_snapshot(&self, id: &str) -> Result<QueueSnapshot> {
        let owned_id = id.to_string();
        if self
            .registry_read(move |registry| registry.get(&owned_id).is_none())
            .await
        {
            return Err(AgentsError::AgentNotFound(id.to_string()));
        }
        // Cursor first: a mutation landing while rows are read
        // bumps the version, so this cursor is older than the
        // rows and a since-cursor refetch answers full instead
        // of wrongly claiming unchanged.
        let cursor = self.queue_cursor(id);
        let (held, mut messages) = {
            let queues = self.inner.queues.lock().await;
            match queues.get(id) {
                Some(q) => (
                    q.is_held(),
                    q.peek_all().into_iter().cloned().collect::<Vec<_>>(),
                ),
                None => (false, Vec::new()),
            }
        };
        // Dispatching batches left the queue before dispatch;
        // merge them back in seq order. A steer attempt marks its
        // row dispatching in place, so ids already present win.
        let dispatching = self
            .inner
            .dispatching
            .lock()
            .await
            .get(id)
            .cloned()
            .unwrap_or_default();
        for row in dispatching {
            if !messages.iter().any(|m| m.message_id == row.message_id) {
                messages.push(row);
            }
        }
        messages.sort_by_key(|m| m.seq);
        Ok(QueueSnapshot {
            agent_id: id.to_string(),
            held,
            messages,
            cursor,
        })
    }

    /// Withdraw one queued message (queue-track Cancel/Edit):
    /// removes it, mirrors the queue to the durable store, and
    /// returns the row so an editor can restore its text/switch.
    /// A dispatching row refuses with
    /// [`AgentsError::QueuedMessageDispatching`]; an unknown id
    /// with [`AgentsError::QueuedMessageNotFound`]. The prompt
    /// receipt is deliberately left `admitted`: the `messageId`
    /// stays spent and a retry answers `duplicate` instead of
    /// resubmitting (docs/agent-lifecycle.md).
    pub async fn withdraw_queued(&self, id: &str, message_id: &str) -> Result<QueuedMessage> {
        self.require_started()?;
        self.require_writable("withdraw_queued")?;
        let owned_id = id.to_string();
        if self
            .registry_read(move |registry| registry.get(&owned_id).is_none())
            .await
        {
            return Err(AgentsError::AgentNotFound(id.to_string()));
        }
        if self
            .inner
            .dispatching
            .lock()
            .await
            .get(id)
            .is_some_and(|rows| rows.iter().any(|m| m.message_id == message_id))
        {
            return Err(AgentsError::QueuedMessageDispatching {
                agent_id: id.to_string(),
                message_id: message_id.to_string(),
            });
        }
        let (pos, withdrawn) = {
            let mut queues = self.inner.queues.lock().await;
            let queue = queues
                .get_mut(id)
                .ok_or_else(|| AgentsError::QueuedMessageNotFound {
                    agent_id: id.to_string(),
                    message_id: message_id.to_string(),
                })?;
            if queue
                .peek_all()
                .iter()
                .any(|m| m.message_id == message_id && m.dispatching)
            {
                return Err(AgentsError::QueuedMessageDispatching {
                    agent_id: id.to_string(),
                    message_id: message_id.to_string(),
                });
            }
            let pos =
                queue
                    .position(message_id)
                    .ok_or_else(|| AgentsError::QueuedMessageNotFound {
                        agent_id: id.to_string(),
                        message_id: message_id.to_string(),
                    })?;
            let withdrawn = queue.withdraw(message_id).expect("position checked");
            (pos, withdrawn)
        };
        // Abort guard before the persist await: an abort
        // there rolls the row back in, like the Err arm.
        let mut rollback = QueueMutationGuard::new(
            self,
            id,
            QueueRollback::Withdrawn {
                pos,
                row: withdrawn.clone(),
            },
        );
        if let Err(e) = self.persist_queue(id).await {
            // The durable mirror still holds the row; put it back
            // rather than acknowledging a withdraw a restart undoes.
            if let Some(q) = self.inner.queues.lock().await.get_mut(id) {
                q.insert_at(pos, withdrawn);
            }
            rollback.disarm();
            return Err(e);
        }
        self.publish_queue_changed(id);
        rollback.disarm();
        Ok(withdrawn)
    }

    /// Promote one queued message ("Send now") as `steer` or
    /// `interrupt`; any other behaviour is refused. A
    /// provider-switch row delegates to
    /// [`AgentsCore::promote_provider_switch`] (preflight, then
    /// interrupt and dispatch in queue order) whatever behaviour
    /// was asked for — a switch cannot enter a running turn. A
    /// dispatching row refuses; an unknown id is
    /// [`AgentsError::QueuedMessageNotFound`].
    ///
    /// `steer` into a running turn delivers only this row; when
    /// the provider cannot steer the row stays queued (receipt
    /// `queued`, never an interrupt fallback). Steering a row
    /// queued behind a staged provider switch refuses, because it
    /// would enter the current provider's turn instead of the
    /// switch target's. `interrupt` (and `steer` with no running
    /// turn) reopens a held queue and dispatches in queue order,
    /// so nothing overtakes an older row; that dispatch is
    /// synchronous and its result rides the receipt.
    pub async fn promote_queued(
        &self,
        id: &str,
        message_id: &str,
        behavior: ActiveTurnBehavior,
    ) -> Result<QueuePromoteReceipt> {
        let generation = self.require_started_generation()?;
        self.require_writable("promote_queued")?;
        if behavior == ActiveTurnBehavior::Queue {
            return Err(AgentsError::InvalidConfig(
                "promote behaviour must be 'steer' or 'interrupt'".into(),
            ));
        }
        let snapshot = self.queue_snapshot(id).await?;
        let row = snapshot
            .messages
            .iter()
            .find(|m| m.message_id == message_id)
            .cloned()
            .ok_or_else(|| AgentsError::QueuedMessageNotFound {
                agent_id: id.to_string(),
                message_id: message_id.to_string(),
            })?;
        if row.dispatching {
            return Err(AgentsError::QueuedMessageDispatching {
                agent_id: id.to_string(),
                message_id: message_id.to_string(),
            });
        }
        if row.provider_switch.is_some() {
            let receipt = self.promote_provider_switch(id, message_id).await?;
            return Ok(QueuePromoteReceipt {
                message_id: receipt.message_id,
                behavior: ActiveTurnBehavior::Interrupt,
                queued: receipt.queued,
                status: if receipt.queued {
                    SendMessageStatus::Queued
                } else {
                    SendMessageStatus::Dispatched
                },
                result: receipt.result,
            });
        }
        let running = {
            let owned_id = id.to_string();
            self.registry_read(move |registry| {
                registry
                    .get(&owned_id)
                    .map(|r| r.last_status == AgentStatus::Running)
                    .unwrap_or(false)
            })
            .await
        };
        if behavior == ActiveTurnBehavior::Steer && running {
            let switch_ahead = snapshot
                .messages
                .iter()
                .take_while(|m| m.message_id != message_id)
                .any(|m| m.provider_switch.is_some());
            if switch_ahead {
                return Err(AgentsError::Other(format!(
                    "queued message '{message_id}' for agent {id} is behind a staged provider switch; promote it as 'interrupt' so queue order decides the provider"
                )));
            }
            return self.promote_queued_steer(id, &row).await;
        }
        // Interrupt, or steer with nothing to steer into: cut any
        // running turn, reopen, and dispatch in queue order (the
        // provider-switch promote shape). Restamp the row first so
        // its receipt records the promote behaviour.
        let previous_behavior = match self.inner.queues.lock().await.get_mut(id) {
            Some(q) => q.set_behavior(message_id, behavior),
            None => None,
        };
        // Abort guard before the interrupt/reopen/drain
        // awaits: an abort restores the behaviour and holds
        // the queue instead of leaving it reopened with no
        // drain owning it.
        let mut rollback = QueueMutationGuard::new(
            self,
            id,
            QueueRollback::Promote {
                message_id: Some(message_id.to_string()),
                previous_behavior,
            },
        );
        if running {
            if let Err(e) = self.interrupt_agent(id).await {
                // Settled Err, not an abort: no async rollback
                // racing a caller's retry.
                rollback.disarm();
                return Err(e);
            }
        }
        let lock = self.agent_op_lock(id).await;
        let _guard = lock.lock().await;
        if let Some(q) = self.inner.queues.lock().await.get_mut(id) {
            q.reopen();
        }
        self.persist_queue_logged(id).await;
        self.publish_queue_changed(id);
        let result = match self.drain_queue_locked(id, generation).await {
            Ok(result) => result,
            Err(e) => {
                rollback.disarm();
                return Err(e);
            }
        };
        let queued = self
            .queue_snapshot(id)
            .await
            .map(|s| s.messages.iter().any(|m| m.message_id == message_id))
            .unwrap_or(false);
        rollback.disarm();
        Ok(QueuePromoteReceipt {
            message_id: message_id.to_string(),
            behavior,
            queued,
            status: if queued {
                SendMessageStatus::Queued
            } else {
                SendMessageStatus::Dispatched
            },
            result,
        })
    }

    /// The steer arm of [`AgentsCore::promote_queued`]: mark the
    /// row dispatching (withdraw/promote/drain all refuse it while
    /// the attempt runs), steer its text into the running turn,
    /// and settle the receipt. Cannot-steer and steer errors keep
    /// the row queued with its receipt back at `admitted`.
    async fn promote_queued_steer(
        &self,
        id: &str,
        row: &QueuedMessage,
    ) -> Result<QueuePromoteReceipt> {
        let message_id = row.message_id.as_str();
        let previous_behavior = {
            let mut queues = self.inner.queues.lock().await;
            let queue = queues
                .get_mut(id)
                .ok_or_else(|| AgentsError::QueuedMessageNotFound {
                    agent_id: id.to_string(),
                    message_id: message_id.to_string(),
                })?;
            let previous = queue.set_behavior(message_id, ActiveTurnBehavior::Steer);
            if previous.is_none() || !queue.set_dispatching(message_id, true) {
                return Err(AgentsError::QueuedMessageNotFound {
                    agent_id: id.to_string(),
                    message_id: message_id.to_string(),
                });
            }
            previous.expect("checked above")
        };
        // Abort guard before the persist await: pre-dispatch
        // cleanup unmarks the row and restores its behaviour.
        let mut cleanup = DispatchCleanupGuard::steer(
            self,
            id,
            message_id,
            row.has_receipt,
            Some(previous_behavior),
        );
        if let Err(e) = self.persist_queue(id).await {
            if let Some(q) = self.inner.queues.lock().await.get_mut(id) {
                q.set_dispatching(message_id, false);
                q.set_behavior(message_id, previous_behavior);
            }
            cleanup.disarm();
            return Err(e);
        }
        self.publish_queue_changed(id);
        // Receipt transition + provider steer start here.
        cleanup.mark_dispatching();
        if row.has_receipt {
            let transitioned = self
                .transition_prompt_receipt(
                    id,
                    message_id,
                    ReceiptFrom::Admitted,
                    ReceiptTo::Dispatching,
                    Some((SendMessageStatus::Dispatched, ActiveTurnBehavior::Steer)),
                )
                .await;
            if !matches!(transitioned, Ok(true)) {
                // Provider never saw it: pre-dispatch cleanup
                // covers the rollback awaits below.
                cleanup.mark_pre_dispatch();
                if let Some(q) = self.inner.queues.lock().await.get_mut(id) {
                    q.set_dispatching(message_id, false);
                    q.set_behavior(message_id, previous_behavior);
                }
                self.publish_queue_changed(id);
                cleanup.disarm();
                return Err(match transitioned {
                    Ok(_) => AgentsError::storage(format!(
                        "prompt receipt {message_id} for agent {id} was not in admitted state; steer held"
                    )),
                    Err(e) => e,
                });
            }
        }
        let steered = match self.inner.sessions.lock().await.get(id).cloned() {
            Some(session) => {
                let turn_id = self
                    .inner
                    .machines
                    .lock()
                    .await
                    .get(id)
                    .and_then(|m| m.active_turn_id.clone())
                    .unwrap_or_default();
                session.steer_active_turn(&row.text, &turn_id).await
            }
            None => Ok(false),
        };
        if !matches!(steered, Ok(true)) {
            // Row stays queued: pre-dispatch cleanup covers
            // the unmark/persist/transition-back awaits.
            cleanup.mark_pre_dispatch();
        }
        match steered {
            Ok(true) => {
                if let Some(q) = self.inner.queues.lock().await.get_mut(id) {
                    q.withdraw(message_id);
                }
                self.persist_queue_logged(id).await;
                if row.has_receipt {
                    let _ = self
                        .transition_prompt_receipt(
                            id,
                            message_id,
                            ReceiptFrom::Dispatching,
                            ReceiptTo::Completed,
                            Some((SendMessageStatus::Dispatched, ActiveTurnBehavior::Steer)),
                        )
                        .await;
                }
                self.publish_queue_changed(id);
                cleanup.disarm();
                Ok(QueuePromoteReceipt {
                    message_id: message_id.to_string(),
                    behavior: ActiveTurnBehavior::Steer,
                    queued: false,
                    status: SendMessageStatus::Dispatched,
                    result: None,
                })
            }
            Ok(false) => {
                if let Some(q) = self.inner.queues.lock().await.get_mut(id) {
                    q.set_dispatching(message_id, false);
                }
                self.persist_queue_logged(id).await;
                if row.has_receipt {
                    let _ = self
                        .transition_prompt_receipt(
                            id,
                            message_id,
                            ReceiptFrom::Dispatching,
                            ReceiptTo::Admitted,
                            Some((SendMessageStatus::Queued, ActiveTurnBehavior::Steer)),
                        )
                        .await;
                }
                self.publish_queue_changed(id);
                cleanup.disarm();
                Ok(QueuePromoteReceipt {
                    message_id: message_id.to_string(),
                    behavior: ActiveTurnBehavior::Steer,
                    queued: true,
                    status: SendMessageStatus::Queued,
                    result: None,
                })
            }
            Err(e) => {
                if let Some(q) = self.inner.queues.lock().await.get_mut(id) {
                    q.set_dispatching(message_id, false);
                }
                self.persist_queue_logged(id).await;
                if row.has_receipt {
                    let _ = self
                        .transition_prompt_receipt(
                            id,
                            message_id,
                            ReceiptFrom::Dispatching,
                            ReceiptTo::Admitted,
                            Some((SendMessageStatus::Queued, ActiveTurnBehavior::Steer)),
                        )
                        .await;
                }
                self.publish_queue_changed(id);
                cleanup.disarm();
                Err(e)
            }
        }
    }

    /// Admit a provider switch for an agent. `Queue` appends behind
    /// everything already queued; `Direct` inserts right behind
    /// the items queued for the current provider. The switch
    /// message divides the queue: items ahead go to the current
    /// provider, the switch prompt and what follows go to the
    /// target. Mid-turn the switch stays queued (whatever the
    /// behaviour) and dispatches when the running turn settles and
    /// drains; on an idle agent this call drains synchronously and
    /// returns the last drain result. A switch that fails before
    /// the swap keeps its message in the held queue and the error
    /// surfaces here (and in the daemon log when it fails during a
    /// background drain). This is the core admission API behind
    /// `agent.provider.switch.request`, `agents switch`, and the
    /// `switch_provider` MCP tool.
    pub async fn queue_provider_switch(
        &self,
        id: &str,
        target_provider: &str,
        settings: ProviderSwitchSettings,
        prompt: &str,
        behavior: ProviderSwitchBehavior,
    ) -> Result<ProviderSwitchReceipt> {
        validate_prompt(prompt)?;
        let generation = self.require_started_generation()?;
        self.require_writable("queue_provider_switch")?;
        if target_provider.trim().is_empty() {
            return Err(AgentsError::ProviderUnavailable(
                "provider switch target is empty".into(),
            ));
        }
        {
            let owned_id = id.to_string();
            let archived = self
                .registry_read(move |registry| {
                    registry.get(&owned_id).map(|record| record.is_archived())
                })
                .await
                .ok_or_else(|| AgentsError::AgentNotFound(id.to_string()))?;
            if archived {
                return Err(AgentsError::AgentArchived(id.to_string()));
            }
        }
        // Blank switch settings reject before admission: a
        // queued `model: ""` would otherwise be stored on the
        // record at dispatch (same-provider) or handed to the
        // target session (cross-provider). Absent drops the
        // current value; blank is never a value.
        validate_optional_setting(settings.model.as_deref(), "model")?;
        validate_optional_setting(settings.mode_id.as_deref(), "modeId")?;
        validate_optional_setting(settings.thinking_option_id.as_deref(), "thinkingOptionId")?;
        let message_id = format!("switch-{id}-{}", uuid::Uuid::new_v4().simple());
        let message = QueuedMessage {
            message_id: message_id.clone(),
            text: prompt.into(),
            sender: MessageSenderKind::Human,
            behavior: ActiveTurnBehavior::Queue,
            seq: 0,
            provider_switch: Some(settings.into_switch(target_provider)),
            dispatching: false,
            has_receipt: false,
        };
        {
            let mut queues = self.inner.queues.lock().await;
            let queue = queues
                .entry(id.to_string())
                .or_insert_with(MessageQueue::new);
            match behavior {
                ProviderSwitchBehavior::Queue => queue.admit(message)?,
                ProviderSwitchBehavior::Direct => queue.admit_direct_switch(message)?,
            }
        }
        // Abort guard before the persist await: an abort
        // withdraws the switch row again, like the Err arm,
        // instead of leaving it queued to execute later.
        let mut rollback = QueueMutationGuard::new(
            self,
            id,
            QueueRollback::Admitted {
                message_id: message_id.clone(),
                inserted: true,
                has_receipt: false,
            },
        );
        if let Err(e) = self.persist_queue(id).await {
            if let Some(q) = self.inner.queues.lock().await.get_mut(id) {
                q.withdraw(&message_id);
            }
            rollback.disarm();
            return Err(e);
        }
        self.publish_queue_changed(id);
        rollback.disarm();
        // Dispatch now if no turn/dispatch holds the agent; the
        // holder's drain normally picks a mid-turn switch up when
        // the turn settles, and the spawned waiter covers the race
        // where the switch was admitted after that drain's final
        // queue check but before the lock was released.
        let lock = self.agent_op_lock(id).await;
        match lock.clone().try_lock_owned() {
            Ok(_guard) => {
                let result = self.drain_queue_locked(id, generation).await?;
                let queued = self
                    .queued_messages(id)
                    .await
                    .iter()
                    .any(|m| m.message_id == message_id);
                Ok(ProviderSwitchReceipt {
                    message_id,
                    queued,
                    result,
                })
            }
            Err(_) => {
                let core = self.clone();
                let agent_id = id.to_string();
                tokio::spawn(async move {
                    let _guard = lock.lock().await;
                    if !core.is_current_generation(generation) {
                        return;
                    }
                    if let Err(e) = core.drain_queue_locked(&agent_id, generation).await {
                        eprintln!(
                            "warning: queued provider switch dispatch for agent {agent_id} failed: {e}"
                        );
                    }
                });
                Ok(ProviderSwitchReceipt {
                    message_id,
                    queued: true,
                    result: None,
                })
            }
        }
    }

    /// Promote a queued provider switch ("send now"): preflight
    /// the target (exists + available) before cutting anything,
    /// then interrupt the running turn, reopen the queue, and
    /// dispatch in queue order — current-provider items ahead of
    /// the switch still go to the current provider first. A failed
    /// preflight leaves the running turn and the queue untouched.
    pub async fn promote_provider_switch(
        &self,
        id: &str,
        message_id: &str,
    ) -> Result<ProviderSwitchReceipt> {
        let generation = self.require_started_generation()?;
        self.require_writable("promote_provider_switch")?;
        let switch = self
            .queued_messages(id)
            .await
            .into_iter()
            .find(|m| m.message_id == message_id)
            .and_then(|m| m.provider_switch)
            .ok_or_else(|| {
                AgentsError::Other(format!(
                    "no queued provider switch {message_id} for agent {id}"
                ))
            })?;
        let current_provider = {
            let owned_id = id.to_string();
            self.registry_read(move |registry| registry.get(&owned_id).map(|r| r.provider.clone()))
                .await
                .ok_or_else(|| AgentsError::AgentNotFound(id.to_string()))?
        };
        if switch.target_provider != current_provider {
            self.preflight_provider_switch(&switch.target_provider)
                .await?;
        }
        // The switch may have dispatched while preflight ran; do
        // not interrupt a turn that is no longer ahead of it.
        if !self
            .queued_messages(id)
            .await
            .iter()
            .any(|m| m.message_id == message_id)
        {
            return Err(AgentsError::Other(format!(
                "queued provider switch {message_id} for agent {id} already dispatched"
            )));
        }
        self.interrupt_agent(id).await?;
        let lock = self.agent_op_lock(id).await;
        let _guard = lock.lock().await;
        if let Some(q) = self.inner.queues.lock().await.get_mut(id) {
            q.reopen();
        }
        // Abort guard before the persist/drain awaits: an
        // abort re-holds the queue instead of leaving it
        // reopened with no drain owning it.
        let mut rollback = QueueMutationGuard::new(
            self,
            id,
            QueueRollback::Promote {
                message_id: None,
                previous_behavior: None,
            },
        );
        self.persist_queue_logged(id).await;
        self.publish_queue_changed(id);
        let result = match self.drain_queue_locked(id, generation).await {
            Ok(result) => result,
            Err(e) => {
                rollback.disarm();
                return Err(e);
            }
        };
        let queued = self
            .queued_messages(id)
            .await
            .iter()
            .any(|m| m.message_id == message_id);
        rollback.disarm();
        Ok(ProviderSwitchReceipt {
            message_id: message_id.to_string(),
            queued,
            result,
        })
    }

    /// Target preflight for a cross-provider switch: the client
    /// must be registered and report available. Runs before the
    /// current session is closed or cut, so a refusal leaves the
    /// current provider untouched.
    async fn preflight_provider_switch(
        &self,
        target_provider: &str,
    ) -> Result<Arc<dyn AgentClient>> {
        let client = self
            .inner
            .providers
            .read()
            .await
            .get(target_provider)
            .ok_or_else(|| {
                AgentsError::ProviderUnavailable(format!(
                    "no provider client registered for '{target_provider}'"
                ))
            })?;
        if !client.is_available().await {
            return Err(AgentsError::ProviderUnavailable(format!(
                "provider '{target_provider}' is not available"
            )));
        }
        Ok(client)
    }

    /// Execute one staged provider switch. Caller holds the
    /// operation lock; `message` is the switch batch alone.
    ///
    /// Same provider: apply the supplied settings and run the
    /// prompt as a plain prompt (no marker, no handoff).
    /// Cross-provider: preflight the target, build the handoff
    /// from the timeline, create the target session, swap the
    /// record (provider/config, persistence cleared), close the
    /// old session, append the `provider_switch` marker, then run
    /// the prompt with the handoff prepended. Any failure before
    /// the swap returns the batch to the held queue with the old
    /// provider untouched; a failure after the swap surfaces with
    /// the batch consumed — the old provider is not resurrected.
    async fn execute_provider_switch_locked(
        &self,
        id: &str,
        message: &QueuedMessage,
        generation: u64,
    ) -> std::result::Result<AgentRunResult, DispatchFailure> {
        let switch = message
            .provider_switch
            .clone()
            .expect("switch batch carries a switch");
        let record = {
            let owned_id = id.to_string();
            match self
                .registry_read(move |registry| registry.get(&owned_id).cloned())
                .await
            {
                Some(record) => record,
                None => {
                    return Err(DispatchFailure::return_batch(AgentsError::AgentNotFound(
                        id.to_string(),
                    )))
                }
            }
        };
        if record.is_archived() {
            return Err(DispatchFailure::return_batch(AgentsError::AgentArchived(
                id.to_string(),
            )));
        }
        if switch.target_provider == record.provider {
            return self
                .execute_same_provider_switch_locked(id, message, &switch, &record, generation)
                .await;
        }
        match self
            .execute_cross_provider_switch_locked(id, message, &switch, &record, generation)
            .await
        {
            Ok(result) => Ok(result),
            Err(failure) => {
                if failure.return_batch {
                    eprintln!(
                        "warning: provider switch for agent {id} from {} to {} failed before the swap, queue held: {}",
                        record.provider, switch.target_provider, failure.error
                    );
                }
                Err(failure)
            }
        }
    }

    async fn execute_same_provider_switch_locked(
        &self,
        id: &str,
        message: &QueuedMessage,
        switch: &ProviderSwitch,
        record: &AgentRecord,
        generation: u64,
    ) -> std::result::Result<AgentRunResult, DispatchFailure> {
        // Apply supplied settings to the live session first; a
        // refusal here is pre-prompt, so the batch returns held.
        // Thinking has no live-session setter in the provider
        // contract: it lands in the record config and applies to
        // the next session creation.
        let session = self.inner.sessions.lock().await.get(id).cloned();
        if let Some(session) = &session {
            if let Some(mode_id) = &switch.mode_id {
                session
                    .set_mode(mode_id)
                    .await
                    .map_err(DispatchFailure::return_batch)?;
            }
            if let Some(model) = &switch.model {
                session
                    .set_model(Some(model))
                    .await
                    .map_err(DispatchFailure::return_batch)?;
            }
        }
        let mut prospective = record.clone();
        let mut config = prospective.config.clone().unwrap_or_default();
        if switch.model.is_some() {
            config.model = switch.model.clone();
        }
        if switch.mode_id.is_some() {
            config.mode_id = switch.mode_id.clone();
            prospective.last_mode_id = switch.mode_id.clone();
        }
        if switch.thinking_option_id.is_some() {
            config.thinking_option_id = switch.thinking_option_id.clone();
        }
        prospective.config = Some(config);
        prospective.touch();
        self.registry_blocking(move |registry| registry.save(&prospective))
            .await
            .map_err(DispatchFailure::return_batch)?;
        self.inner.bus.publish(CoreEvent::AgentState {
            agent_id: id.to_string(),
        });
        self.run_turn(id, &message.text, generation)
            .await
            .map_err(DispatchFailure::consumed)
    }

    async fn execute_cross_provider_switch_locked(
        &self,
        id: &str,
        message: &QueuedMessage,
        switch: &ProviderSwitch,
        record: &AgentRecord,
        generation: u64,
    ) -> std::result::Result<AgentRunResult, DispatchFailure> {
        let target = switch.target_provider.as_str();
        // Counted before the client lookup, like ensure_session:
        // a replace retiring the target client mid-switch must
        // not prune it under the session being created.
        let _creation = SessionCreationGuard::new(self.inner.session_creations.clone(), target);
        // Preflight before closing/cutting anything.
        let client = self
            .preflight_provider_switch(target)
            .await
            .map_err(DispatchFailure::return_batch)?;
        let from_model = record
            .config
            .as_ref()
            .and_then(|c| c.model.clone())
            .or_else(|| record.runtime_info.as_ref().and_then(|r| r.model.clone()));
        // Handoff from the timeline as it stands before the switch
        // prompt is recorded, flattened and prepended to the prompt
        // the target provider receives. The timeline user row keeps
        // the plain prompt text, so a later switch does not nest
        // this handoff inside the next one.
        let (provider_prompt, context_summary) = self
            .build_switch_handoff(record, target, &message.text)
            .await;
        // Prospective record: provider-specific settings (model,
        // mode, thinking, feature values) drop unless the switch
        // supplies them; persistence clears so the old handle can
        // never resume under the new provider.
        let mut prospective = record.clone();
        prospective.provider = target.to_string();
        let mut config = prospective.config.clone().unwrap_or_default();
        config.model = switch.model.clone();
        config.mode_id = switch.mode_id.clone();
        config.thinking_option_id = switch.thinking_option_id.clone();
        config.feature_values = None;
        prospective.config = Some(config);
        prospective.last_mode_id = switch.mode_id.clone();
        prospective.persistence = None;
        prospective.runtime_info = None;
        prospective.features = None;
        prospective.session_metrics = None;
        prospective.touch();
        // Session config overrides from the prospective record, so
        // MCP injection/policy resolve for the target provider.
        let session_config = self.session_config_for_async(&prospective).await;
        // No new provider session after stop, and none
        // registered if stop lands during creation.
        self.require_generation(generation)
            .map_err(DispatchFailure::return_batch)?;
        let new_session = client
            .create_session(&session_config)
            .await
            .map_err(DispatchFailure::return_batch)?;
        if let Err(e) = self.require_generation(generation) {
            let _ = new_session.close().await;
            return Err(DispatchFailure::return_batch(e));
        }
        prospective.runtime_info = Some(RuntimeInfo {
            provider: target.to_string(),
            session_id: new_session.id(),
            model: switch.model.clone(),
            thinking_option_id: switch.thinking_option_id.clone(),
            mode_id: switch.mode_id.clone(),
            extra: None,
        });
        // Swap the record (durable + in-memory in one save). A
        // failure here is still pre-swap: close the new session
        // and leave the old provider untouched.
        let save_result = self
            .registry_blocking(move |registry| registry.save(&prospective))
            .await;
        if let Err(e) = save_result {
            let _ = new_session.close().await;
            return Err(DispatchFailure::return_batch(e));
        }
        // --- point of no return: failures below are post-swap ---
        let old_session = self
            .inner
            .sessions
            .lock()
            .await
            .insert(id.to_string(), new_session.clone());
        self.inner
            .session_clients
            .lock()
            .await
            .insert(id.to_string(), client);
        let fingerprint = self
            .inner
            .providers
            .read()
            .await
            .fingerprint(target)
            .map(str::to_string);
        self.inner
            .session_fingerprints
            .lock()
            .await
            .insert(id.to_string(), fingerprint);
        let from_session_id = old_session
            .as_ref()
            .and_then(|s| s.id())
            .or_else(|| record.persistence.as_ref().map(|p| p.session_id.clone()));
        self.clear_pending_permissions(id, None, "provider switched")
            .await;
        if let Some(old_session) = old_session {
            if let Err(e) = old_session.close().await {
                eprintln!(
                    "warning: closing previous {} session for agent {id} after provider switch failed: {e}",
                    record.provider
                );
            }
        }
        let marker = TimelineItem::new(
            None,
            TimelineKind::ProviderSwitch {
                from_provider: record.provider.clone(),
                to_provider: target.to_string(),
                from_model,
                to_model: switch.model.clone(),
                from_session_id,
                to_session_id: new_session.id(),
                context: Some(context_summary),
            },
        );
        self.append_provider_switch_marker(id, marker)
            .await
            .map_err(DispatchFailure::consumed)?;
        self.inner.bus.publish(CoreEvent::AgentState {
            agent_id: id.to_string(),
        });
        self.run_turn_recorded(id, &provider_prompt, &message.text, None, generation)
            .await
            .map_err(DispatchFailure::consumed)
    }

    /// Build the handoff prompt for a cross-provider switch: the
    /// contract-tested handoff builder over the flattened timeline
    /// rows, its attachment prepended to the switch prompt and
    /// flattened back to provider prompt text. Returns the prompt
    /// text and the builder's context summary for the marker.
    async fn build_switch_handoff(
        &self,
        record: &AgentRecord,
        target_provider: &str,
        prompt: &str,
    ) -> (String, serde_json::Value) {
        use agents_activity::provider_switch_handoff_context::{
            build_provider_switch_handoff, prepend_handoff_attachment, render_provider_prompt_text,
        };
        let rows: Vec<serde_json::Value> = self
            .handoff_timeline_rows(&record.id)
            .await
            .iter()
            .map(|item| {
                let mut flat = serde_json::to_value(item).unwrap_or(serde_json::Value::Null);
                if let Some(object) = flat.as_object_mut() {
                    object.remove("seq");
                    object.remove("timestamp");
                    object.remove("turnId");
                    // Kernel aliases the curator/handoff shape reads.
                    if let Some(message_id) = object.get("message_id").cloned() {
                        object.insert("messageId".into(), message_id);
                    }
                    if let Some(call_id) = object.get("call_id").cloned() {
                        object.insert("callId".into(), call_id);
                    }
                }
                serde_json::json!({
                    "seq": item.seq,
                    "seqStart": item.seq,
                    "seqEnd": item.seq,
                    "timestamp": item.timestamp.to_rfc3339(),
                    "item": flat,
                })
            })
            .collect();
        let built = build_provider_switch_handoff(&serde_json::json!({
            "rows": rows,
            "hasOlder": false,
            "fromProvider": record.provider,
            "toProvider": target_provider,
            "agentTitle": record.title,
            "cwd": record.cwd,
        }));
        let summary = built
            .get("summary")
            .cloned()
            .unwrap_or(serde_json::Value::Null);
        let attachment = built
            .get("attachment")
            .cloned()
            .unwrap_or(serde_json::Value::Null);
        let combined =
            prepend_handoff_attachment(&serde_json::Value::String(prompt.to_string()), &attachment);
        let text = render_provider_prompt_text(&combined);
        if text.is_empty() {
            (prompt.to_string(), summary)
        } else {
            (text, summary)
        }
    }

    /// Timeline rows for the handoff: the tail window the builder
    /// consumes (its tail limit plus one, so truncation is
    /// reported), authoritative from SQLite when present, else the
    /// JSONL rows merged with the live mirror.
    async fn handoff_timeline_rows(&self, id: &str) -> Vec<TimelineItem> {
        let limit = agents_activity::provider_switch_handoff_context::HANDOFF_TAIL_LIMIT + 1;
        #[cfg(feature = "sqlite")]
        {
            let has_sqlite = self.sqlite_blocking(|_| ()).await.is_some();
            if has_sqlite {
                // `fetch_timeline` with `after_seq` 0 is the tail page.
                return self.fetch_timeline(id, 0, limit).await;
            }
        }
        self.merged_jsonl_window(id, crate::timeline::TimelineWindow::Tail(limit))
            .await
            .0
    }

    /// Execute a single turn (no queue draining).
    async fn run_turn(&self, id: &str, prompt: &str, generation: u64) -> Result<AgentRunResult> {
        self.run_turn_recorded(id, prompt, prompt, None, generation)
            .await
    }

    /// Settle a failed session open as a turn failure: machine
    /// and record move to `error` (never stranded `initializing`),
    /// `last_error`/`last_error_code` record the failure with the
    /// same `turn_failed` code a turn-stage failure carries, so
    /// `wait`/`ls` and routed callers report the settled outcome.
    /// Best-effort persistence, like the turn-failure path: the
    /// original error propagates either way.
    async fn settle_session_open_failure(&self, id: &str, error: &AgentsError) {
        // No session opened, so nothing pending can be answered
        // through one; drain any stale entry with the settle.
        self.clear_pending_permissions(id, None, "session failed to open")
            .await;
        {
            let mut machines = self.inner.machines.lock().await;
            let machine = machines
                .entry(id.to_string())
                .or_insert_with(|| ManagedAgent::new(id.to_string()));
            // `closed -> error` is not a direct transition; a
            // closed agent was reopening when the open failed.
            if machine.status == AgentStatus::Closed {
                let _ = machine.transition_to(AgentStatus::Initializing);
            }
            let _ = machine.transition_to(AgentStatus::Error);
        }
        let owned_id = id.to_string();
        let owned_error = error.to_string();
        let bus = self.inner.bus.clone();
        self.registry_blocking(move |registry| {
            let _ = registry_set_status(
                registry,
                &bus,
                &owned_id,
                AgentStatus::Error,
                Some(AttentionReason::Error),
            );
            if let Some(record) = registry.get_mut(&owned_id) {
                record.last_error = Some(owned_error);
                record.last_error_code = Some("turn_failed".into());
                let snapshot = record.clone();
                let _ = registry.save(&snapshot);
            }
        })
        .await;
    }

    /// Execute a single turn where the provider receives `prompt`
    /// but the timeline user row records `record_text` (provider
    /// switch: the provider gets the handoff-prepended prompt, the
    /// timeline keeps the plain switch prompt).
    async fn run_turn_recorded(
        &self,
        id: &str,
        prompt: &str,
        record_text: &str,
        user_message_id: Option<&str>,
        generation: u64,
    ) -> Result<AgentRunResult> {
        self.require_generation(generation)?;
        // Every turn path (direct run, queue drain, schedule,
        // provider switch) funnels here: an archived agent takes
        // no turn, whatever admitted the prompt before archive.
        self.require_agent_not_archived(id).await?;
        // A failed session open lands the agent in `error` with the
        // failure recorded, mirroring the TS manager. The error
        // still propagates (queue batches return to a held queue,
        // schedules record a failed run), but the agent must not
        // sit in `initializing` forever: a bad model / missing
        // provider binary otherwise left `wait` polling a status
        // that never settles (dogfood loop 33, routed run).
        // `NotStarted` (stop landed mid-open) and `AgentNotFound`
        // (record deleted under us) settle nothing.
        let session = match self.ensure_session(id, generation).await {
            Ok(session) => session,
            Err(e @ (AgentsError::NotStarted | AgentsError::AgentNotFound(_))) => return Err(e),
            Err(e) => {
                self.settle_session_open_failure(id, &e).await;
                return Err(e);
            }
        };
        self.require_generation(generation)?;
        // Open the turn in the state machine.
        let turn_generation = {
            let mut machines = self.inner.machines.lock().await;
            let machine = machines
                .entry(id.to_string())
                .or_insert_with(|| ManagedAgent::new(id.to_string()));
            // A closed agent resumes through ensureAgentLoaded first.
            if machine.status == AgentStatus::Closed {
                machine.transition_to(AgentStatus::Initializing)?;
            }
            if machine.status == AgentStatus::Initializing {
                machine.transition_to(AgentStatus::Idle)?;
            }
            machine.start_turn().map(|_| machine.run_generation)?
        };
        // From here the turn is open: any drop/abort/panic (or an
        // early `?` below) must abort the provider task and
        // settle the agent instead of stranding it in `running`.
        let mut turn_guard =
            TurnAbortGuard::new(self, id, turn_generation, generation, session.clone());
        self.set_status(id, AgentStatus::Running, None).await?;
        self.record_user_message(id, record_text, user_message_id)
            .await;

        // Bounded turn-event sink: a provider producing events
        // faster than the core records them (or single huge
        // events) hits the capacity/byte budget, the sink refuses
        // further events, and the loop below aborts the provider
        // task with a budget error instead of buffering a turn
        // without bound in daemon memory.
        let (tx, mut rx) = crate::provider::agent_event_channel();
        let sink = tx.clone();
        let run_session = session.clone();
        let prompt_owned = prompt.to_string();
        let mut run_handle = tokio::spawn(async move { run_session.run(&prompt_owned, &tx).await });
        turn_guard.set_provider_abort(run_handle.abort_handle());

        let mut final_text = String::new();
        let mut final_message_id: Option<String> = None;
        let mut usage = None;
        let mut failed: Option<String> = None;
        let mut failed_code: Option<String> = None;
        let mut canceled = false;
        // Kernel stream coalescer, wired into the live path: bursts of
        // assistant/reasoning/tool-call chunks collapse inside the
        // trailing window, everything else flushes first so order is
        // preserved (see `crate::stream_coalescer`).
        let mut coalescer = StreamCoalescerHost::new();
        // Drain the event stream until the provider task finishes. Either
        // side may become ready first, so the run result is collected
        // separately from the channel close: breaking on channel close
        // alone would discard the run's final text.
        let mut run_outcome: Option<Result<AgentRunResult>> = None;
        let mut budget_aborted = false;
        loop {
            if sink.overflowed() {
                budget_aborted = true;
                break;
            }
            // Timer host for the coalescer trailing window: sleep until
            // the pending deadline (if any), then tick. The deadline is
            // absolute in host time, so recreating the sleep each loop
            // iteration does not extend the window.
            let deadline = coalescer.next_deadline_ms();
            let now_ms = coalescer.now_ms();
            tokio::select! {
                ev = rx.recv() => {
                    match ev {
                        Some(event) => {
                            let outputs = coalescer.handle(id, event);
                            self.process_stream_outputs(
                                id,
                                turn_generation,
                                outputs,
                                &mut final_text,
                                &mut final_message_id,
                                &mut usage,
                                &mut failed,
                                &mut failed_code,
                                &mut canceled,
                            )
                            .await;
                        }
                        None => break,
                    }
                }
                _ = async {
                    match deadline {
                        Some(deadline) => {
                            let wait_ms = (deadline - now_ms).max(0) as u64;
                            tokio::time::sleep(std::time::Duration::from_millis(wait_ms)).await;
                        }
                        None => std::future::pending::<()>().await,
                    }
                } => {
                    let outputs = coalescer.tick();
                    self.process_stream_outputs(
                        id,
                        turn_generation,
                        outputs,
                        &mut final_text,
                        &mut final_message_id,
                        &mut usage,
                        &mut failed,
                        &mut failed_code,
                        &mut canceled,
                    )
                    .await;
                }
                done = &mut run_handle => {
                    run_outcome = Some(match done {
                        Ok(r) => r,
                        Err(e) => Err(AgentsError::Other(format!(
                            "provider task failed: {e}"
                        ))),
                    });
                    break;
                }
            }
        }
        if budget_aborted {
            // Stop the provider task: its event stream is already
            // truncated by the sink, so letting it run to a
            // "successful" completion would settle the turn on
            // partial data. The session is evicted and closed
            // below — aborting the run future drops whatever
            // transport receiver it held, so the session cannot
            // be reused; the next turn resumes/creates fresh.
            turn_guard.mark_session_unusable();
            run_handle.abort();
            let _ = (&mut run_handle).await;
            run_outcome = Some(Err(AgentsError::Other(format!(
                "turn event budget exceeded ({} queued events / {} queued bytes); provider turn aborted",
                crate::provider::TURN_EVENT_CHANNEL_CAPACITY,
                crate::provider::TURN_EVENT_QUEUED_BYTES_BUDGET,
            ))));
        }
        // Drain events the provider emitted just before returning, then
        // flush the coalescer: no buffered chunk outlives the turn, and
        // the flush lands before the turn settles / status changes.
        // On a budget abort the queued remainder is discarded
        // instead of recorded: it is exactly the flood the budget
        // refused to keep buffering.
        if !budget_aborted {
            while let Ok(event) = rx.try_recv() {
                let outputs = coalescer.handle(id, event);
                self.process_stream_outputs(
                    id,
                    turn_generation,
                    outputs,
                    &mut final_text,
                    &mut final_message_id,
                    &mut usage,
                    &mut failed,
                    &mut failed_code,
                    &mut canceled,
                )
                .await;
            }
        }
        let outputs = coalescer.flush(id);
        self.process_stream_outputs(
            id,
            turn_generation,
            outputs,
            &mut final_text,
            &mut final_message_id,
            &mut usage,
            &mut failed,
            &mut failed_code,
            &mut canceled,
        )
        .await;
        // If the loop ended on channel close, the run task has finished;
        // collect its result now.
        if run_outcome.is_none() {
            run_outcome = Some(match run_handle.await {
                Ok(r) => r,
                Err(e) => Err(AgentsError::Other(format!("provider task failed: {e}"))),
            });
        }
        turn_guard.mark_provider_finished();
        if !budget_aborted && sink.overflowed() {
            // The provider finished, but the sink refused events
            // on the way: the recorded stream is truncated, so
            // the turn fails with the budget error rather than
            // settling as a clean completion. The session itself
            // finished its turn and stays reusable.
            failed_code = Some("turn_event_budget_exceeded".into());
            failed = Some(format!(
                "turn event budget exceeded ({} queued events / {} queued bytes); event stream truncated",
                crate::provider::TURN_EVENT_CHANNEL_CAPACITY,
                crate::provider::TURN_EVENT_QUEUED_BYTES_BUDGET,
            ));
        }
        match run_outcome {
            Some(Ok(r)) => {
                if !r.final_text.is_empty() {
                    final_text = crate::provider::bounded_final_text(r.final_text);
                }
                if r.usage.is_some() {
                    usage = r.usage;
                }
                canceled = canceled || r.canceled;
                if failed.is_none() && r.error.is_some() {
                    failed = r.error;
                    failed_code = r.code;
                }
            }
            Some(Err(e)) if failed.is_none() => {
                failed = Some(e.to_string());
            }
            Some(Err(_)) => {}
            None => {}
        }

        // The outcome is final from here: a drop during the
        // settle sequence below finishes this outcome instead
        // of rewriting it as an abort.
        turn_guard.set_outcome(
            failed.is_none() && !canceled,
            failed.clone(),
            failed_code.clone(),
        );
        if budget_aborted {
            // Surface the failure on the bus (the provider's own
            // terminal event may be among the refused events),
            // then evict + close the session so the next turn
            // starts from a fresh/resumed session. The core and
            // daemon stay up; only this turn fails.
            let error = failed
                .clone()
                .unwrap_or_else(|| "turn event budget exceeded".into());
            self.process_stream_outputs(
                id,
                turn_generation,
                vec![AgentStreamEvent::TurnFailed {
                    provider: session.provider().to_string(),
                    error,
                    code: Some("turn_event_budget_exceeded".into()),
                    turn_id: None,
                }],
                &mut final_text,
                &mut final_message_id,
                &mut usage,
                &mut failed,
                &mut failed_code,
                &mut canceled,
            )
            .await;
            self.inner.sessions.lock().await.remove(id);
            let _ = session.close().await;
        }
        // The turn is over (completed, failed, canceled, or the
        // provider died): any permission it raised unanswered
        // can never be answered now — the provider already
        // dropped its side. Drain it before the settled status
        // publishes so idle/error never coexists with a stale
        // pending count or idle-collection veto. Scoped to this
        // turn's generation so a next turn's requests survive.
        self.clear_pending_permissions(
            id,
            Some(turn_generation),
            "turn ended without a permission response",
        )
        .await;
        let success = failed.is_none() && !canceled;
        {
            let mut machines = self.inner.machines.lock().await;
            if let Some(machine) = machines.get_mut(id) {
                machine.settle_turn(turn_generation, success);
            }
        }
        let status = if success {
            AgentStatus::Idle
        } else {
            AgentStatus::Error
        };
        let attention = if success {
            Some(AttentionReason::Finished)
        } else {
            Some(AttentionReason::Error)
        };
        // One blocking operation for the whole settle (status
        // save, error save, persistence save in the previous
        // order), so readers never observe the settled status
        // without its error fields at a yield between saves.
        {
            let owned_id = id.to_string();
            let owned_failed = failed.clone();
            let owned_code = failed_code.clone();
            let owned_session = session.clone();
            let bus = self.inner.bus.clone();
            self.registry_blocking(move |registry| -> Result<()> {
                registry_set_status(registry, &bus, &owned_id, status, attention)?;
                if let Some(err) = &owned_failed {
                    if let Some(record) = registry.get_mut(&owned_id) {
                        record.last_error = Some(err.clone());
                        record.last_error_code =
                            Some(owned_code.unwrap_or_else(|| "turn_failed".into()));
                        let snapshot = record.clone();
                        let _ = registry.save(&snapshot);
                    }
                }
                // Persist the provider's session handle for resume.
                if let Some(handle) = owned_session.describe_persistence() {
                    if let Some(record) = registry.get_mut(&owned_id) {
                        record.persistence = Some(handle);
                        let snapshot = record.clone();
                        let _ = registry.save(&snapshot);
                    }
                }
                Ok(())
            })
            .await?;
        }
        // Finish notification to the parent (at-least-once wakeup, see
        // docs/agent-lifecycle.md): the parent hears `finished`/`error`.
        let timeline = self.timeline_snapshot(id).await;
        self.notify_parent_finished(id, success, generation);
        turn_guard.disarm();

        Ok(AgentRunResult {
            session_id: session.id().unwrap_or_default(),
            final_text,
            usage,
            timeline,
            canceled,
            code: if failed.is_some() {
                Some(failed_code.unwrap_or_else(|| "turn_failed".into()))
            } else {
                None
            },
            error: failed,
        })
    }

    /// Record/publish coalescer outputs in order, tracking terminal
    /// outcomes from the flushed stream (a turn-terminal event only
    /// surfaces after the chunks buffered before it).
    #[allow(clippy::too_many_arguments)]
    async fn process_stream_outputs(
        &self,
        agent_id: &str,
        turn_generation: u64,
        outputs: Vec<AgentStreamEvent>,
        final_text: &mut String,
        final_message_id: &mut Option<String>,
        usage: &mut Option<crate::provider::AgentUsage>,
        failed: &mut Option<String>,
        failed_code: &mut Option<String>,
        canceled: &mut bool,
    ) {
        for event in &outputs {
            self.handle_stream_event(
                agent_id,
                turn_generation,
                event,
                final_text,
                final_message_id,
                usage,
            )
            .await;
            if let AgentStreamEvent::TurnFailed { error, code, .. } = event {
                if failed.is_none() {
                    *failed = Some(error.clone());
                    *failed_code = code.clone();
                }
            }
            if let AgentStreamEvent::TurnCanceled { .. } = event {
                *canceled = true;
            }
        }
    }

    /// Drain core-side pending permissions that can no longer
    /// be answered and publish a `PermissionResolved` deny for
    /// each, so subscribers drop them instead of showing an
    /// approval prompt for a turn/session that is gone.
    /// `up_to_turn_generation` scopes the drain to requests
    /// raised by that turn or an earlier one (turn settle: a
    /// next turn's requests, if any somehow already exist,
    /// stay answerable); `None` drains all (session teardown:
    /// delete/close/archive/switch/stop). Providers clear
    /// their own pending list at turn end without emitting
    /// `PermissionResolved`, so without this the core entry
    /// leaked forever: snapshot counts stayed wrong, idle
    /// collection was vetoed for good, and `respond` treated
    /// the stale id as known.
    async fn clear_pending_permissions(
        &self,
        id: &str,
        up_to_turn_generation: Option<u64>,
        reason: &str,
    ) {
        let stale: Vec<PendingPermission> = {
            let mut pending = self.inner.pending_permissions.lock().await;
            let Some(list) = pending.get_mut(id) else {
                return;
            };
            let mut stale = Vec::new();
            let mut kept = Vec::new();
            for entry in list.drain(..) {
                if up_to_turn_generation
                    .is_none_or(|generation| entry.turn_generation <= generation)
                {
                    stale.push(entry);
                } else {
                    kept.push(entry);
                }
            }
            if kept.is_empty() {
                pending.remove(id);
            } else {
                *list = kept;
            }
            stale
        };
        for entry in stale {
            self.inner.bus.publish(CoreEvent::AgentStream {
                agent_id: id.to_string(),
                event: AgentStreamEvent::PermissionResolved {
                    provider: entry.request.provider.clone(),
                    request_id: entry.request.id.clone(),
                    resolution: AgentPermissionResponse::Deny {
                        selected_action_id: None,
                        message: Some(reason.to_string()),
                        interrupt: None,
                    },
                    turn_id: entry.turn_id,
                },
            });
        }
    }

    async fn handle_stream_event(
        &self,
        agent_id: &str,
        turn_generation: u64,
        event: &AgentStreamEvent,
        final_text: &mut String,
        final_message_id: &mut Option<String>,
        usage: &mut Option<crate::provider::AgentUsage>,
    ) {
        match event {
            AgentStreamEvent::Timeline { item, .. } => {
                // Durable write through the kernel fold (exactly once);
                // the raw event item carries seq 0, the stored row
                // carries the assigned sequence.
                self.append_timeline_item(agent_id, item.clone()).await;
                if let TimelineKind::AssistantMessage { message_id, text } = &item.kind {
                    // Coalesced flushes of one message arrive as a leading
                    // chunk plus collapsed remainders: append same-message
                    // continuations so `final_text` is the whole message,
                    // not just its leading edge. A later distinct message
                    // does not replace the first, as before; the provider
                    // run result still wins when it carries final text.
                    if final_message_id.as_deref() == Some(message_id.as_str()) {
                        crate::provider::push_bounded_final_text(final_text, text);
                    } else if final_text.is_empty() {
                        *final_text = crate::provider::bounded_final_text(text.clone());
                        *final_message_id = Some(message_id.clone());
                    }
                }
            }
            AgentStreamEvent::TurnCompleted {
                usage: u, metrics, ..
            } => {
                if u.is_some() {
                    *usage = u.clone();
                }
                if let Some(metrics) = metrics {
                    let owned_id = agent_id.to_string();
                    let owned_metrics = metrics.clone();
                    self.registry_blocking(move |registry| {
                        if let Some(record) = registry.get_mut(&owned_id) {
                            record.session_metrics = Some(owned_metrics);
                            let snapshot = record.clone();
                            let _ = registry.save(&snapshot);
                        }
                    })
                    .await;
                }
            }
            AgentStreamEvent::UsageUpdated { usage: u, .. } => {
                *usage = Some(u.clone());
            }
            AgentStreamEvent::PermissionRequested {
                request, turn_id, ..
            } => {
                let mut bounded = request.clone();
                crate::provider::bound_permission_request(&mut bounded);
                let request = &bounded;
                let mut pending = self.inner.pending_permissions.lock().await;
                let list = pending.entry(agent_id.to_string()).or_default();
                if list.iter().any(|r| r.request.id == request.id) {
                    // Duplicate id: keep the first, still publish.
                } else if list.len() >= crate::provider::MAX_PENDING_PERMISSIONS {
                    // Cap: excess requests are not stored and not
                    // published — a published request nobody can
                    // answer is worse than a dropped one, and the
                    // provider side auto-denies past the same cap.
                    return;
                } else {
                    list.push(PendingPermission {
                        turn_generation,
                        turn_id: turn_id.clone(),
                        request: request.clone(),
                    });
                }
            }
            AgentStreamEvent::PermissionResolved { request_id, .. } => {
                if let Some(list) = self
                    .inner
                    .pending_permissions
                    .lock()
                    .await
                    .get_mut(agent_id)
                {
                    list.retain(|r| r.request.id != *request_id);
                }
            }
            AgentStreamEvent::AttentionRequired { reason, .. } => {
                let attention = match reason.as_str() {
                    "error" => Some(AttentionReason::Error),
                    "permission" => Some(AttentionReason::Permission),
                    _ => Some(AttentionReason::Finished),
                };
                let _ = self.set_attention(agent_id, attention).await;
            }
            AgentStreamEvent::ProviderSubagent { event, .. } => {
                self.inner.bus.publish(CoreEvent::ProviderSubagent {
                    agent_id: agent_id.to_string(),
                    event: event.clone(),
                });
                return;
            }
            AgentStreamEvent::BackgroundWork { items, .. } => {
                self.inner.bus.publish(CoreEvent::BackgroundWork {
                    agent_id: agent_id.to_string(),
                    items: items.clone(),
                });
                return;
            }
            _ => {}
        }
        // Live copy carries the same bounded item as the stored
        // row (docs/timeline-sync.md): an unbounded stream event
        // would pin the event ring and the daemon outbound budget.
        let mut event = event.clone();
        if let AgentStreamEvent::Timeline { item, .. } = &mut event {
            *item = crate::timeline::limit_timeline_item(item.clone());
        }
        if let AgentStreamEvent::PermissionRequested { request, .. } = &mut event {
            crate::provider::bound_permission_request(request);
        }
        self.inner.bus.publish(CoreEvent::AgentStream {
            agent_id: agent_id.to_string(),
            event,
        });
    }

    /// Finish notice to the parent, dispatched in a spawned
    /// task: an idle parent gets a turn at once, a running
    /// parent gets the notice queued behind its live turn.
    /// Sync + spawn keeps the child's completion from blocking
    /// on the parent (and breaks the run/notify future cycle).
    ///
    /// `generation` is the epoch the child's turn ran in,
    /// rechecked inside the spawn (and again at dispatch):
    /// a stop+restart landing between the child's settle and
    /// this task running must not wake a parent in the new
    /// epoch for a turn it never saw. The parent must still
    /// exist and not be archived — a missing parent used to
    /// read as "running" and mint a queue (and a durable
    /// queue row) for an agent that is gone, and an archived
    /// running parent queued a notice that could never
    /// dispatch.
    fn notify_parent_finished(&self, child_id: &str, success: bool, generation: u64) {
        let core = self.clone();
        let child_id = child_id.to_string();
        tokio::spawn(async move {
            if !core.is_current_generation(generation) {
                return;
            }
            let parent_id = {
                let owned_id = child_id.clone();
                core.registry_read(move |registry| {
                    registry.get(&owned_id).and_then(|r| {
                        if label_get(&r.labels, "notify-on-finish").map(String::as_str)
                            == Some("false")
                        {
                            None
                        } else {
                            r.parent_agent_id().map(str::to_string)
                        }
                    })
                })
                .await
            };
            let Some(parent_id) = parent_id else {
                return;
            };
            let text = if success {
                format!("Subagent {child_id} finished its work.")
            } else {
                format!("Subagent {child_id} failed its work.")
            };
            // Hold the registry read guard across the parent
            // check and, on the queued path, the admit +
            // persist: archive stamps `archived_at` and clears
            // the queue under the write guard, and delete
            // removes the record under it before clearing the
            // queue, so either teardown lands first (the check
            // below sees it and no notice queues) or it lands
            // after and clears the notice with the rest of the
            // queue — never a ghost row for a gone parent.
            let registry_guard = core.inner.registry_order.read().await;
            let parent_running = {
                let owned_id = parent_id.clone();
                AgentsCore::registry_read_on(core.inner.registry.clone(), move |registry| {
                    registry
                        .get(&owned_id)
                        .filter(|r| !r.is_archived())
                        .map(|r| r.last_status == AgentStatus::Running)
                })
                .await
            };
            let Some(parent_running) = parent_running else {
                return;
            };
            if !core.is_current_generation(generation) {
                return;
            }
            if parent_running {
                let admitted = {
                    let mut queues = core.inner.queues.lock().await;
                    // Recheck under the queues lock: a stop
                    // landing after the check above must not
                    // leave a notice queued in the next epoch.
                    if !core.is_current_generation(generation) {
                        return;
                    }
                    let queue = queues
                        .entry(parent_id.clone())
                        .or_insert_with(MessageQueue::new);
                    queue.admit(QueuedMessage {
                        message_id: finish_notice_message_id(&child_id),
                        text: text.into(),
                        sender: MessageSenderKind::Agent,
                        behavior: ActiveTurnBehavior::Queue,
                        seq: 0,
                        provider_switch: None,
                        dispatching: false,
                        has_receipt: false,
                    })
                };
                if let Err(e) = admitted {
                    // Queue full / byte cap: the notice is
                    // lost, but say so — silently swallowing
                    // it (and persisting/publishing as if it
                    // queued) hid a dropped parent wakeup.
                    eprintln!(
                        "warning: finish notice for parent {parent_id} \
                         (child {child_id}) could not be queued: {e}"
                    );
                    return;
                }
                core.persist_queue_logged(&parent_id).await;
                core.publish_queue_changed(&parent_id);
                drop(registry_guard);
            } else {
                drop(registry_guard);
                // Captured generation, not a fresh capture: a
                // stop+restart before the op lock is taken
                // refuses instead of running in the new epoch.
                let _ = core
                    .run_agent_in_generation(&parent_id, &text, None, generation)
                    .await;
            }
        });
    }

    async fn timeline_snapshot(&self, agent_id: &str) -> Vec<TimelineItem> {
        let projections = self.inner.projections.lock().await;
        projections
            .get(agent_id)
            .map(|p| p.rows().to_vec())
            .unwrap_or_default()
    }

    /// JSONL-fallback rows: the durable on-disk rows merged with
    /// the live projection mirror by seq (mirror wins a shared
    /// seq — it holds the folded version). A projection created
    /// by this process's first append holds only this process's
    /// rows, so serving the mirror alone would drop every
    /// pre-restart row from fetch/handoff/rewind. A JSONL load
    /// failure (corrupt middle line) is logged and the mirror
    /// rows still serve, instead of the whole fetch reading
    /// empty.
    /// Full merged load, kept as the tests' oracle: production
    /// paths page by window/cursor instead.
    #[cfg(test)]
    async fn merged_jsonl_rows(&self, agent_id: &str) -> Vec<TimelineItem> {
        self.merged_jsonl_window(agent_id, crate::timeline::TimelineWindow::All)
            .await
            .0
    }

    /// Windowed merged JSONL load: the on-disk scan
    /// streams on the blocking pool retaining only the window
    /// slice, the mirror (itself capped) merges over it, and
    /// the union is trimmed back to the window. Returns the
    /// rows plus the true min/max seq over disk + mirror, so
    /// gap/hasOlder/hasNewer stay honest without holding the
    /// full history. A load failure logs and serves the
    /// mirror window only.
    async fn merged_jsonl_window(
        &self,
        agent_id: &str,
        window: crate::timeline::TimelineWindow,
    ) -> (Vec<TimelineItem>, Option<u64>, Option<u64>) {
        let store = self.inner.timelines.clone();
        let agent_owned = agent_id.to_string();
        let loaded = tokio::task::spawn_blocking(move || store.load_window(&agent_owned, window))
            .await
            .expect("jsonl load task panicked");
        let mut by_seq: std::collections::BTreeMap<u64, TimelineItem> =
            std::collections::BTreeMap::new();
        let (mut min_seq, mut max_seq) = (None, None);
        match loaded {
            Ok(windowed) => {
                min_seq = windowed.min_seq;
                max_seq = windowed.max_seq;
                for item in windowed.rows {
                    by_seq.insert(item.seq, item);
                }
            }
            Err(e) => {
                eprintln!(
                    "warning: JSONL timeline for agent {agent_id} could not be loaded: {e}; \
                     serving the in-memory mirror only"
                );
            }
        }
        // Merge the mirror over the disk slice, cloning only
        // the mirror rows that can survive the window trim
        // below (the fork copy pages this per chunk; cloning
        // the whole capped mirror per chunk would dominate).
        // Bounds still cover every mirror row.
        let (mirror_rows, mirror_min, mirror_max) = {
            let projections = self.inner.projections.lock().await;
            match projections.get(agent_id) {
                None => (Vec::new(), None, None),
                Some(projection) => {
                    let rows = projection.rows();
                    let mirror_min = rows.iter().map(|r| r.seq).min();
                    let mirror_max = rows.iter().map(|r| r.seq).max();
                    use crate::timeline::TimelineWindow as Window;
                    let mut eligible: Vec<&TimelineItem> = rows
                        .iter()
                        .filter(|r| match window {
                            Window::All | Window::Tail(_) => true,
                            Window::After { seq, .. } => r.seq > seq,
                            Window::AtOrAfter { seq, .. } => r.seq >= seq,
                            Window::Before { seq, .. } => r.seq < seq,
                        })
                        .collect();
                    eligible.sort_by_key(|r| r.seq);
                    // Duplicate seqs: the last row wins, as
                    // the by-seq union merge below resolved
                    // them; dedup before truncating so a
                    // duplicate cannot displace a distinct
                    // seq from the window.
                    let mut candidates: Vec<&TimelineItem> = Vec::new();
                    for row in eligible {
                        match candidates.last_mut() {
                            Some(last) if last.seq == row.seq => *last = row,
                            _ => candidates.push(row),
                        }
                    }
                    let candidates = match window {
                        Window::All => candidates,
                        Window::Tail(n) => candidates.split_off(candidates.len().saturating_sub(n)),
                        Window::After { limit, .. } | Window::AtOrAfter { limit, .. } => {
                            candidates.truncate(limit);
                            candidates
                        }
                        Window::Before { limit, .. } => {
                            candidates.split_off(candidates.len().saturating_sub(limit))
                        }
                    };
                    (
                        candidates.into_iter().cloned().collect(),
                        mirror_min,
                        mirror_max,
                    )
                }
            }
        };
        if let Some(mirror_min) = mirror_min {
            min_seq = Some(min_seq.map_or(mirror_min, |m: u64| m.min(mirror_min)));
        }
        if let Some(mirror_max) = mirror_max {
            max_seq = Some(max_seq.map_or(mirror_max, |m: u64| m.max(mirror_max)));
        }
        for item in mirror_rows {
            by_seq.insert(item.seq, item);
        }
        // Trim the union back to the window (the mirror may
        // hold rows outside the disk slice).
        let rows: Vec<TimelineItem> = match window {
            crate::timeline::TimelineWindow::All => by_seq.into_values().collect(),
            crate::timeline::TimelineWindow::Tail(n) => {
                let skip = by_seq.len().saturating_sub(n);
                by_seq.into_values().skip(skip).collect()
            }
            crate::timeline::TimelineWindow::After { seq, limit } => by_seq
                .into_values()
                .filter(|item| item.seq > seq)
                .take(limit)
                .collect(),
            crate::timeline::TimelineWindow::AtOrAfter { seq, limit } => by_seq
                .into_values()
                .filter(|item| item.seq >= seq)
                .take(limit)
                .collect(),
            crate::timeline::TimelineWindow::Before { seq, limit } => {
                let kept: Vec<TimelineItem> =
                    by_seq.into_values().filter(|item| item.seq < seq).collect();
                let skip = kept.len().saturating_sub(limit);
                kept.into_iter().skip(skip).collect()
            }
        };
        (rows, min_seq, max_seq)
    }

    /// Append one raw timeline entry to the agent's durable store, and
    /// mirror it in the in-memory projection.
    ///
    /// SQLite path (default): the raw entry goes through the kernel fold
    /// exactly once (`SqliteTimeline::append_item`) — never a folded
    /// projection row, which would double-fold assistant text — and the
    /// mirror is fed the same raw entry with the SQLite-assigned source
    /// sequence (`TimelineProjection::append_stored`), so mirror and
    /// durable rows agree on `seq`.
    ///
    /// JSONL fallback (only while `paseo.db` could not be opened for this
    /// process): the projection folds in memory and the folded row is
    /// appended to `$HOME/timeline/{agent_id}.jsonl`, as before. Rows
    /// written here are not auto-migrated later — migration runs only
    /// when `paseo.db` is first created — so import them explicitly with
    /// `crate::store::migrate_home_to_sqlite`.
    ///
    /// A failed SQLite write is not retried into JSONL: splitting one
    /// timeline across both stores would corrupt the sequence. The
    /// mirror does NOT advance past the durable timeline (that was
    /// silent loss with a diverging sequence); the failure is
    /// logged here and returned by the inner append for callers
    /// that can surface it.
    async fn append_timeline_item(&self, agent_id: &str, item: TimelineItem) {
        if let Err(e) = self
            .append_timeline_item_inner(agent_id, item, false, false)
            .await
        {
            eprintln!("warning: timeline append for agent {agent_id} failed: {e}");
        }
    }

    /// Best-effort removal of an unpublished agent's timeline
    /// (failed fork copy): durable scope, JSONL file, mirror.
    async fn discard_timeline(&self, agent_id: &str) {
        let timeline_lock = self.timeline_lock(agent_id).await;
        let _timeline_guard = timeline_lock.lock().await;
        #[cfg(feature = "sqlite")]
        {
            let agent_owned = agent_id.to_string();
            let _ = self
                .sqlite_blocking(move |sqlite| sqlite.delete_timeline(&agent_owned))
                .await;
        }
        let _ = self.inner.timelines.clear(agent_id);
        self.inner.projections.lock().await.remove(agent_id);
    }

    /// Append a `provider_switch` marker. On SQLite this commits
    /// through the store's `commit_provider_switch` (marker row +
    /// staged-intent clear in one transaction) and a failure
    /// surfaces without advancing the mirror; on the JSONL
    /// fallback it appends like any row and surfaces write errors.
    /// Unlike ordinary stream rows, a lost marker would leave the
    /// timeline without its provider divider, so the caller treats
    /// failure as a post-swap switch failure.
    async fn append_provider_switch_marker(
        &self,
        agent_id: &str,
        item: TimelineItem,
    ) -> Result<()> {
        self.append_timeline_item_inner(agent_id, item, true, true)
            .await
    }

    async fn append_timeline_item_inner(
        &self,
        agent_id: &str,
        item: TimelineItem,
        commit_switch: bool,
        // Strict appends (switch marker) surface
        // durable-write failures instead of advancing only
        // the mirror.
        strict: bool,
    ) -> Result<()> {
        let _ = commit_switch;
        // Every stored row is content-bounded (256 KiB, tool
        // calls 64 KiB; docs/timeline-sync.md) so a timeline page
        // stays one bounded WebSocket message. The live publish
        // path applies the same limiter to the stream copy.
        let item = crate::timeline::limit_timeline_item(item);
        // One agent's appends serialize here (seq order =
        // durable order = mirror fold order); other agents
        // proceed in parallel, and the global projections
        // mutex is only ever held for in-memory mirror access.
        let timeline_lock = self.timeline_lock(agent_id).await;
        let _timeline_guard = timeline_lock.lock().await;
        #[cfg(feature = "sqlite")]
        {
            let (agent_owned, item_owned) = (agent_id.to_string(), item.clone());
            let sqlite_result = self
                .sqlite_blocking(move |sqlite| {
                    if commit_switch {
                        sqlite.commit_provider_switch_marker(&agent_owned, &item_owned)
                    } else {
                        sqlite.append_item(&agent_owned, &item_owned)
                    }
                })
                .await;
            if let Some(result) = sqlite_result {
                let mut projections = self.inner.projections.lock().await;
                let projection = projections
                    .entry(agent_id.to_string())
                    .or_insert_with(TimelineProjection::new);
                return match result {
                    Ok(stored) => {
                        projection.append_stored(item, stored.seq);
                        Ok(())
                    }
                    // A failed commit must not advance the mirror
                    // past the durable timeline — strict or not.
                    // The row is lost loudly (error surfaced/logged
                    // by the caller), never silently mirror-only
                    // with a sequence the durable store never saw.
                    Err(e) => {
                        let _ = strict;
                        Err(e)
                    }
                };
            }
            // No SQLite handle for this process: JSONL fallback below.
        }
        {
            // Fold on a clone of the mirror and install it only
            // after the durable append lands: readers keep
            // seeing the pre-append mirror during the write
            // (never a ghost row a failed write rolls back),
            // and a failed append leaves mirror and seq
            // untouched — the same outcome the old
            // snapshot-and-restore under the global lock had,
            // without holding that lock (or the executor)
            // across the seed scan and write+sync.
            let existing = {
                let projections = self.inner.projections.lock().await;
                projections.get(agent_id).cloned()
            };
            let mut projection = match existing {
                Some(projection) => projection,
                None => {
                    // Seed the sequence from the durable JSONL
                    // rows so a restart does not re-assign seqs
                    // 1.. over existing rows. A corrupt seq (out
                    // of range, or no successor left) fails the
                    // append loudly: seeding from 0 on error
                    // would re-assign seqs over durable rows.
                    // The full-file scan runs on the blocking
                    // pool; the per-agent lock makes concurrent
                    // first appends seed exactly once.
                    let store = self.inner.timelines.clone();
                    let agent_owned = agent_id.to_string();
                    let seed = tokio::task::spawn_blocking(move || store.max_seq(&agent_owned))
                        .await
                        .expect("jsonl seed task panicked")?;
                    if seed >= crate::timeline::MAX_TIMELINE_SEQ {
                        return Err(AgentsError::storage(format!(
                            "JSONL timeline for agent {agent_id} has seq {seed} with no successor; refusing to append"
                        )));
                    }
                    TimelineProjection::with_next_seq(seed)
                }
            };
            let stored = projection.append(item).clone();
            let store = self.inner.timelines.clone();
            let agent_owned = agent_id.to_string();
            tokio::task::spawn_blocking(move || store.append(&agent_owned, &stored))
                .await
                .expect("jsonl append task panicked")
                .map_err(AgentsError::from)?;
            self.inner
                .projections
                .lock()
                .await
                .insert(agent_id.to_string(), projection);
            Ok(())
        }
    }

    /// Append one chunk of raw timeline entries strictly
    /// (the fork copy): durable-write failures surface and
    /// the mirror never advances past the durable timeline.
    /// The per-agent timeline lock is taken once for the
    /// chunk, not per row.
    ///
    /// SQLite: one `sqlite_blocking` hop appends the chunk
    /// in one backend transaction (folding sequentially
    /// inside it, exactly as per-row appends would), then
    /// the mirror folds the chunk under one projections-lock
    /// hold with the assigned source seqs. A failed
    /// transaction commits nothing and folds nothing.
    ///
    /// JSONL fallback: the mirror projection is taken out of
    /// the map (readers keep serving the durable pre-chunk
    /// rows, never ghost rows), folded in place with a
    /// rollback checkpoint — no per-row mirror clone — and
    /// the folded rows land in one batch write+sync. A
    /// failed write truncates the file back
    /// (`TimelineStore::append_batch`) and the checkpoint
    /// rolls the mirror back before it is reinstalled.
    async fn append_timeline_items_inner(
        &self,
        agent_id: &str,
        items: Vec<TimelineItem>,
    ) -> Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        let items: Vec<TimelineItem> = items
            .into_iter()
            .map(crate::timeline::limit_timeline_item)
            .collect();
        let timeline_lock = self.timeline_lock(agent_id).await;
        let _timeline_guard = timeline_lock.lock().await;
        #[cfg(feature = "sqlite")]
        {
            // Share the chunk with the blocking closure
            // through an `Arc` instead of cloning it: the
            // closure is dropped when the blocking task (or
            // the no-store early return) completes, so the
            // chunk is uniquely owned again for the mirror
            // fold below.
            let shared = Arc::new(items);
            let agent_owned = agent_id.to_string();
            let shared_owned = shared.clone();
            let sqlite_result = self
                .sqlite_blocking(move |sqlite| sqlite.append_items(&agent_owned, &shared_owned))
                .await;
            let items = Arc::try_unwrap(shared).unwrap_or_else(|shared| (*shared).clone());
            if let Some(result) = sqlite_result {
                let seqs = result?;
                if seqs.len() != items.len() {
                    return Err(AgentsError::storage(format!(
                        "sqlite chunk append returned {} seqs for {} entries",
                        seqs.len(),
                        items.len()
                    )));
                }
                let mut projections = self.inner.projections.lock().await;
                let projection = projections
                    .entry(agent_id.to_string())
                    .or_insert_with(TimelineProjection::new);
                for (item, seq) in items.into_iter().zip(seqs) {
                    projection.append_stored(item, seq);
                }
                return Ok(());
            }
            // No SQLite handle for this process: JSONL
            // fallback below, with the chunk recovered above.
            return self.append_timeline_chunk_jsonl(agent_id, items).await;
        }
        #[cfg(not(feature = "sqlite"))]
        self.append_timeline_chunk_jsonl(agent_id, items).await
    }

    /// JSONL-fallback leg of
    /// [`Self::append_timeline_items_inner`]; the caller
    /// holds the per-agent timeline lock.
    async fn append_timeline_chunk_jsonl(
        &self,
        agent_id: &str,
        items: Vec<TimelineItem>,
    ) -> Result<()> {
        let existing = self.inner.projections.lock().await.remove(agent_id);
        let was_existing = existing.is_some();
        let mut projection = match existing {
            Some(projection) => projection,
            None => {
                // Seed the sequence from the durable JSONL
                // rows, as the single append does: a corrupt
                // seq with no successor fails loudly instead
                // of re-assigning seqs over durable rows.
                let store = self.inner.timelines.clone();
                let agent_owned = agent_id.to_string();
                let seed = tokio::task::spawn_blocking(move || store.max_seq(&agent_owned))
                    .await
                    .expect("jsonl seed task panicked")?;
                if seed >= crate::timeline::MAX_TIMELINE_SEQ {
                    return Err(AgentsError::storage(format!(
                        "JSONL timeline for agent {agent_id} has seq {seed} with no successor; refusing to append"
                    )));
                }
                TimelineProjection::with_next_seq(seed)
            }
        };
        let (folded, checkpoint) = projection.append_batch(items);
        let store = self.inner.timelines.clone();
        let agent_owned = agent_id.to_string();
        let written =
            tokio::task::spawn_blocking(move || store.append_batch(&agent_owned, &folded))
                .await
                .expect("jsonl append task panicked");
        match written {
            Ok(()) => {
                self.inner
                    .projections
                    .lock()
                    .await
                    .insert(agent_id.to_string(), projection);
                Ok(())
            }
            Err(e) => {
                // Roll the mirror back to the pre-chunk state
                // (the file was truncated back by the batch
                // write). A projection seeded for this chunk
                // is dropped instead of installed, so the
                // next append re-seeds from disk exactly as
                // the single-append path leaves it.
                if was_existing {
                    projection.rollback(checkpoint);
                    self.inner
                        .projections
                        .lock()
                        .await
                        .insert(agent_id.to_string(), projection);
                }
                Err(AgentsError::from(e))
            }
        }
    }

    /// Timeline head for a freshness compare, reusing
    /// `SqliteTimeline::head`. `None` when SQLite is unavailable in
    /// this process or the agent has no stored timeline yet — the
    /// caller must answer `behind`, never guess a cursor. This
    /// never loads a provider session.
    pub async fn timeline_head(&self, agent_id: &str) -> Option<TimelineHeadInfo> {
        #[cfg(feature = "sqlite")]
        {
            let agent_owned = agent_id.to_string();
            let head = self
                .sqlite_blocking(move |sqlite| sqlite.head(&agent_owned).ok().flatten())
                .await
                .flatten()?;
            let live_session_loaded = self.inner.sessions.lock().await.contains_key(agent_id);
            Some(TimelineHeadInfo {
                epoch: head.epoch,
                seq: head.seq,
                min_seq: head.min_seq,
                next_seq: head.next_seq,
                retirement_count: head.retirement_count,
                active_count: head.size,
                live_session_loaded,
            })
        }
        #[cfg(not(feature = "sqlite"))]
        {
            let _ = agent_id;
            None
        }
    }

    /// Active timeline row count for `agent_id`, from the
    /// durable head's `active_count` — no rows fetched, so the
    /// count stays exact past any page limit (the daemon's
    /// `agent.run` error path used to fetch 10,000 rows and
    /// report their capped length). No stored scope counts 0,
    /// matching an empty authoritative fetch; with no SQLite
    /// store in this process the JSONL/mirror merge is counted
    /// in full, like the fetch fallback.
    pub async fn timeline_count(&self, agent_id: &str) -> i64 {
        #[cfg(feature = "sqlite")]
        {
            let agent_owned = agent_id.to_string();
            match self
                .sqlite_blocking(move |sqlite| sqlite.head(&agent_owned))
                .await
            {
                Some(Ok(Some(head))) => return head.size,
                // Store open, no scope (or unreadable head):
                // the authoritative fetch answers empty too.
                Some(_) => return 0,
                // No store open: fall through to the JSONL count.
                None => {}
            }
        }
        self.merged_jsonl_window(agent_id, crate::timeline::TimelineWindow::All)
            .await
            .0
            .len() as i64
    }

    /// Fetch a timeline page (authoritative catch-up). `after_seq` is a
    /// *source*-sequence cursor: a folded row spanning the cursor is
    /// still returned (its `seqEnd` is past the cursor), so callers
    /// advance past the last row's end, not its start
    /// (`docs/timeline-sync.md`).
    pub async fn fetch_timeline(
        &self,
        agent_id: &str,
        after_seq: u64,
        limit: usize,
    ) -> Vec<TimelineItem> {
        self.fetch_timeline_page(agent_id, after_seq, limit).await.0
    }

    /// [`AgentsCore::fetch_timeline`] plus retirements inside
    /// the page span (`{seq, retireFromSeq}` values; empty on
    /// the JSONL fallback, which records no retirements).
    pub async fn fetch_timeline_page(
        &self,
        agent_id: &str,
        after_seq: u64,
        limit: usize,
    ) -> (Vec<TimelineItem>, Vec<serde_json::Value>) {
        #[cfg(feature = "sqlite")]
        {
            // Authoritative read: SQLite holds the whole history,
            // including rows from before this process started; the
            // in-memory mirror only has this process's rows. `after_seq`
            // 0 reads the tail page, like the TS `agent.logs` fetch.
            let agent_owned = agent_id.to_string();
            if let Some(fetched) = self
                .sqlite_blocking(move |sqlite| {
                    sqlite.fetch_page_with_retirements(&agent_owned, after_seq, limit)
                })
                .await
            {
                return match fetched {
                    Ok(page) => page,
                    Err(e) => {
                        eprintln!("warning: timeline fetch for agent {agent_id} failed: {e}");
                        (Vec::new(), Vec::new())
                    }
                };
            }
        }
        // JSONL fallback (SQLite unavailable for this process):
        // durable rows merged with the live mirror — after this
        // process's first append the mirror alone would hide
        // every pre-restart row.
        // `after_seq` 0 is the tail page (same as SQLite);
        // the fallback previously returned the FIRST page.
        let window = if after_seq == 0 {
            crate::timeline::TimelineWindow::Tail(limit)
        } else {
            crate::timeline::TimelineWindow::After {
                seq: after_seq,
                limit,
            }
        };
        let items = self.merged_jsonl_window(agent_id, window).await.0;
        (items, Vec::new())
    }

    /// Wire page for `agent.logs` (docs/timeline-sync.md): the
    /// store backend fetch when SQLite holds the scope, else a
    /// page synthesized from the JSONL/mirror rows with the same
    /// fields minus `epoch`/`retirementCount` (the fallback has
    /// neither). `options` is the validated fetch object
    /// (`direction`, `cursor`, `limit`, `wholeTurns`); the page
    /// carries `items` (legacy) alongside `rows`.
    pub async fn fetch_timeline_wire(
        &self,
        agent_id: &str,
        options: serde_json::Value,
    ) -> serde_json::Value {
        #[cfg(feature = "sqlite")]
        {
            let (agent_owned, options_owned) = (agent_id.to_string(), options.clone());
            if let Some(Ok(Some(page))) = self
                .sqlite_blocking(move |sqlite| sqlite.fetch_wire(&agent_owned, options_owned))
                .await
            {
                return page;
            }
        }
        self.fetch_timeline_wire_fallback(agent_id, &options).await
    }

    async fn fetch_timeline_wire_fallback(
        &self,
        agent_id: &str,
        options: &serde_json::Value,
    ) -> serde_json::Value {
        let direction = options
            .get("direction")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("tail")
            .to_string();
        let cursor_seq = options
            .get("cursor")
            .and_then(|c| c.get("seq"))
            .and_then(serde_json::Value::as_i64);
        let limit = options
            .get("limit")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(crate::timeline::DEFAULT_FETCH_PAGE as u64)
            .max(1) as usize;
        let whole_turns = options
            .get("wholeTurns")
            .and_then(serde_json::Value::as_bool)
            == Some(true);
        // Bounded retention: only the requested page slice is
        // held, however long the JSONL history is. wholeTurns
        // has no per-turn cap by documented contract
        // (docs/timeline-sync.md), so it alone loads all rows
        // (still streamed off the async worker).
        let window = if whole_turns {
            crate::timeline::TimelineWindow::All
        } else {
            match direction.as_str() {
                "after" => crate::timeline::TimelineWindow::After {
                    seq: cursor_seq.unwrap_or(0).max(0) as u64,
                    limit,
                },
                "before" => crate::timeline::TimelineWindow::Before {
                    seq: cursor_seq.map_or(u64::MAX, |seq| seq.max(0) as u64),
                    limit,
                },
                _ => crate::timeline::TimelineWindow::Tail(limit),
            }
        };
        let (mut all, min_bound, max_bound) = self.merged_jsonl_window(agent_id, window).await;
        let min_seq = min_bound.map(|seq| seq as i64).unwrap_or(0);
        let max_seq = max_bound.map(|seq| seq as i64).unwrap_or(0);
        let gap = direction == "after"
            && cursor_seq
                .is_some_and(|seq| (max_bound.is_some() && seq < min_seq - 1) || seq > max_seq);
        if gap && !whole_turns {
            // A gap resets to the tail page, which the After
            // window did not retain; reload that slice.
            all = self
                .merged_jsonl_window(agent_id, crate::timeline::TimelineWindow::Tail(limit))
                .await
                .0;
        }
        let (mut start, mut end) = if gap || !whole_turns {
            (0, all.len())
        } else {
            match direction.as_str() {
                "after" => {
                    let seq = cursor_seq.unwrap_or(0);
                    let start = all
                        .iter()
                        .position(|i| i.seq as i64 > seq)
                        .unwrap_or(all.len());
                    (start, (start + limit).min(all.len()))
                }
                "before" => {
                    let seq = cursor_seq.unwrap_or(max_seq + 1);
                    let end = all
                        .iter()
                        .position(|i| i.seq as i64 >= seq)
                        .unwrap_or(all.len());
                    (end.saturating_sub(limit), end)
                }
                _ => (all.len().saturating_sub(limit), all.len()),
            }
        };
        if whole_turns && start < end {
            // Extend back to the start of the first selected turn.
            if let Some(turn) = all[start].turn_id.clone() {
                while start > 0 && all[start - 1].turn_id.as_deref() == Some(turn.as_str()) {
                    start -= 1;
                }
            }
            if direction == "before" {
                if let Some(turn) = all[end - 1].turn_id.clone() {
                    while end < all.len() && all[end].turn_id.as_deref() == Some(turn.as_str()) {
                        end += 1;
                    }
                }
            }
        }
        let selected = &all[start..end];
        let rows: Vec<serde_json::Value> = selected
            .iter()
            .map(|item| {
                serde_json::json!({
                    "seq": item.seq,
                    "seqStart": item.seq,
                    "seqEnd": item.seq,
                    "timestamp": item.timestamp,
                    "turnId": item.turn_id,
                    "item": serde_json::to_value(item).unwrap_or(serde_json::Value::Null),
                })
            })
            .collect();
        serde_json::json!({
            "direction": direction,
            "reset": gap,
            "staleCursor": false,
            "gap": gap,
            "window": { "minSeq": min_seq, "maxSeq": max_seq, "nextSeq": max_seq + 1 },
            "hasOlder": selected
                .first()
                .is_some_and(|first| min_bound.is_some_and(|min| min < first.seq)),
            "hasNewer": selected
                .last()
                .is_some_and(|last| max_bound.is_some_and(|max| max > last.seq)),
            "startSeq": selected.first().map(|i| i.seq),
            "endSeq": selected.last().map(|i| i.seq),
            "rows": rows,
            "items": selected,
            "retirements": [],
        })
    }

    async fn record_user_message(&self, agent_id: &str, text: &str, message_id: Option<&str>) {
        let item = TimelineItem::new(
            None,
            TimelineKind::UserMessage {
                // The client `messageId` when this prompt carried
                // one (the receipt key doubles as the canonical
                // row id); otherwise unique per row — the id is
                // the rewind address, so a millisecond timestamp
                // (colliding on fast successive turns) is not enough.
                message_id: message_id
                    .map(str::to_string)
                    .unwrap_or_else(|| format!("user-{}", uuid::Uuid::new_v4().simple())),
                text: text.to_string(),
            },
        );
        self.append_timeline_item(agent_id, item).await;
    }

    async fn set_status(
        &self,
        id: &str,
        status: AgentStatus,
        attention: Option<AttentionReason>,
    ) -> Result<()> {
        let owned_id = id.to_string();
        let bus = self.inner.bus.clone();
        self.registry_blocking(move |registry| {
            registry_set_status(registry, &bus, &owned_id, status, attention)
        })
        .await
    }

    async fn set_attention(&self, id: &str, attention: Option<AttentionReason>) -> Result<()> {
        let owned_id = id.to_string();
        let bus = self.inner.bus.clone();
        self.registry_blocking(move |registry| {
            let record = registry
                .get_mut(&owned_id)
                .ok_or_else(|| AgentsError::AgentNotFound(owned_id.clone()))?;
            match attention {
                Some(reason) => {
                    record.requires_attention = Some(true);
                    record.attention_reason = Some(reason);
                    record.attention_timestamp = Some(Utc::now());
                }
                None => {
                    record.requires_attention = Some(false);
                    record.attention_reason = None;
                }
            }
            record.touch();
            let snapshot = record.clone();
            registry.save(&snapshot)?;
            bus.publish(CoreEvent::Attention {
                agent_id: owned_id,
                reason: attention.map(|r| format!("{r:?}")).unwrap_or_default(),
            });
            Ok(())
        })
        .await
    }

    /// Acknowledge attention (deliberate focus / interaction with the chat).
    pub async fn acknowledge_attention(&self, id: &str) -> Result<()> {
        self.require_writable("acknowledge_attention")?;
        self.set_attention(id, None).await
    }

    /// Interrupt the running turn. Idempotent.
    pub async fn interrupt_agent(&self, id: &str) -> Result<bool> {
        self.require_started()?;
        self.require_writable("interrupt_agent")?;
        // Unknown agent is an error, not a silent "not running":
        // stop/cancel callers must distinguish a typo'd id from a
        // known idle agent (real-dogfood loop 25).
        if self.snapshot_async(id).await.is_none() {
            return Err(AgentsError::AgentNotFound(id.to_string()));
        }
        let session = self.inner.sessions.lock().await.get(id).cloned();
        let session_active = session
            .as_ref()
            .map(|s| s.is_turn_active())
            .unwrap_or(false);
        if let Some(session) = session {
            session.interrupt().await?;
        }
        // Hold the queue: messages admitted before the Stop wait until a
        // direct prompt reopens it.
        let held_queue = match self.inner.queues.lock().await.get_mut(id) {
            Some(q) => {
                q.hold();
                true
            }
            None => false,
        };
        // Abort guard before the persist await: an abort
        // re-persists the hold instead of leaving it
        // in-memory only (a restart would reopen the queue
        // the Stop held).
        let mut rollback = held_queue.then(|| {
            QueueMutationGuard::new(
                self,
                id,
                QueueRollback::Promote {
                    message_id: None,
                    previous_behavior: None,
                },
            )
        });
        self.persist_queue_logged(id).await;
        if held_queue {
            self.publish_queue_changed(id);
        }
        if let Some(rollback) = &mut rollback {
            rollback.disarm();
        }
        let mut machines = self.inner.machines.lock().await;
        let machine_interrupted = machines.get_mut(id).map(|m| m.interrupt()).unwrap_or(false);
        drop(machines);
        // The provider session is ground truth for a live turn:
        // a machine settled early (prior interrupt) or a turn
        // the machine never saw must not report false.
        let interrupted = machine_interrupted || session_active;
        if interrupted {
            self.set_status(id, AgentStatus::Idle, None).await?;
        }
        Ok(interrupted)
    }

    /// Stored receipt result JSON: identity, admission status, and
    /// behaviour only — never the prompt text.
    #[cfg(feature = "sqlite")]
    fn receipt_result_json(
        agent_id: &str,
        message_id: &str,
        status: SendMessageStatus,
        behavior: ActiveTurnBehavior,
    ) -> String {
        serde_json::json!({
            "agentId": agent_id,
            "messageId": message_id,
            "status": status.as_str(),
            "behavior": behavior.as_str(),
        })
        .to_string()
    }

    /// Claim the durable receipt for a client `messageId` before
    /// any dispatch. `Ok(None)` means this caller claimed it and
    /// owns dispatch; `Ok(Some(receipt))` is a duplicate retry
    /// (same key, same request hash, already admitted/dispatching
    /// in this process/completed) that must not submit again.
    /// A reused key with a different hash conflicts; a
    /// `dispatching` row left by a previous process is
    /// outcome-unknown. Pre-handoff rejections (unknown agent,
    /// empty text) are validated by the caller before this runs,
    /// so they leave no receipt.
    async fn claim_prompt_receipt(
        &self,
        agent_id: &str,
        message_id: &str,
        text: &str,
        sender: MessageSenderKind,
        behavior: ActiveTurnBehavior,
        dispatching: bool,
    ) -> Result<Option<SendMessageReceipt>> {
        #[cfg(feature = "sqlite")]
        {
            use agents_store::{ReceiptClaim, ReceiptState};
            let hash = prompt_request_hash(agent_id, text, sender, behavior);
            let result_json = Self::receipt_result_json(
                agent_id,
                message_id,
                if dispatching {
                    SendMessageStatus::Dispatched
                } else {
                    SendMessageStatus::Queued
                },
                behavior,
            );
            let now = Utc::now().to_rfc3339();
            let state = if dispatching {
                ReceiptState::Dispatching
            } else {
                ReceiptState::Admitted
            };
            let (agent_owned, message_owned, hash_owned) =
                (agent_id.to_string(), message_id.to_string(), hash.clone());
            let claims = self.inner.receipt_claims.clone();
            let test_gate = self.queue_persist_test_gate();
            let Some(claim) = self
                .sqlite_blocking(move |sqlite| {
                    if let Some(gate) = &test_gate {
                        gate.block_once();
                    }
                    let claim = sqlite.claim_receipt_in_state(
                        PROMPT_RECEIPT_NAMESPACE,
                        &agent_owned,
                        &message_owned,
                        &hash_owned,
                        Some(&result_json),
                        &now,
                        state,
                    );
                    // Record the in-process claim inside the
                    // closure: aborting the await after the
                    // commit used to leave a `dispatching`
                    // receipt with no claim, so a retry read
                    // outcome-unknown for a live dispatch.
                    if matches!(claim, Ok(ReceiptClaim::Claimed(_))) {
                        claims
                            .lock()
                            .expect("receipt claims lock poisoned")
                            .insert((
                                PROMPT_RECEIPT_NAMESPACE.to_string(),
                                agent_owned.clone(),
                                message_owned.clone(),
                            ));
                    }
                    claim
                })
                .await
            else {
                return Err(AgentsError::storage(
                    "idempotency receipt journal unavailable (paseo.db is not open); prompt not submitted",
                ));
            };
            let claim = claim?;
            match claim {
                ReceiptClaim::Claimed(_) => Ok(None),
                ReceiptClaim::Existing(record) => self
                    .existing_receipt_outcome(&record, &hash, agent_id, message_id, behavior)
                    .await
                    .map(Some),
            }
        }
        #[cfg(not(feature = "sqlite"))]
        {
            let _ = (agent_id, message_id, text, sender, behavior, dispatching);
            Err(AgentsError::storage(
                "idempotency receipt journal unavailable (core built without sqlite); prompt not submitted",
            ))
        }
    }

    /// Answer for a receipt row that already existed at claim
    /// time: hash mismatch conflicts, a previous process's
    /// `dispatching` row is outcome-unknown, anything else is a
    /// duplicate acknowledgement that submits nothing.
    #[cfg(feature = "sqlite")]
    async fn existing_receipt_outcome(
        &self,
        record: &agents_store::ReceiptRecord,
        hash: &str,
        agent_id: &str,
        message_id: &str,
        behavior: ActiveTurnBehavior,
    ) -> Result<SendMessageReceipt> {
        use agents_store::ReceiptState;
        if record.request_hash != hash {
            return Err(AgentsError::MessageIdConflict {
                message_id: message_id.to_string(),
            });
        }
        if record.state == ReceiptState::Dispatching
            && !self
                .inner
                .receipt_claims
                .lock()
                .expect("receipt claims lock poisoned")
                .contains(&(
                    PROMPT_RECEIPT_NAMESPACE.to_string(),
                    agent_id.to_string(),
                    message_id.to_string(),
                ))
        {
            return Err(AgentsError::RequestOutcomeUnknown {
                message_id: message_id.to_string(),
            });
        }
        let stored_behavior = record
            .result_json
            .as_deref()
            .and_then(|json| serde_json::from_str::<serde_json::Value>(json).ok())
            .and_then(|value| {
                value
                    .get("behavior")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string)
            })
            .and_then(|name| match name.as_str() {
                "queue" => Some(ActiveTurnBehavior::Queue),
                "steer" => Some(ActiveTurnBehavior::Steer),
                "interrupt" => Some(ActiveTurnBehavior::Interrupt),
                _ => None,
            })
            .unwrap_or(behavior);
        Ok(SendMessageReceipt {
            message_id: message_id.to_string(),
            status: SendMessageStatus::Duplicate,
            behavior: stored_behavior,
        })
    }

    /// Persist the queue (caller holds `queue_persist_lock`, and
    /// the new row is already admitted in memory) claiming the
    /// prompt receipt in the SAME transaction, so receipt and
    /// queue row land or roll back together. `Ok(None)` = this
    /// caller claimed and owns dispatch; `Ok(Some(receipt))` =
    /// duplicate retry, queue mirror untouched. Without a
    /// `message_id` this is a plain queue persist.
    ///
    /// Secondary/read-only cores keep the old split on purpose:
    /// their queue is volatile in-process state that must never
    /// mirror over the daemon's rows, so only the receipt claim
    /// is durable there.
    async fn persist_queue_claiming_receipt(
        &self,
        agent_id: &str,
        held_override: Option<bool>,
        claim: Option<(&str, &str, MessageSenderKind, ActiveTurnBehavior)>,
    ) -> Result<Option<SendMessageReceipt>> {
        let Some((message_id, text, sender, behavior)) = claim else {
            self.persist_queue_locked(agent_id, held_override).await?;
            return Ok(None);
        };
        if matches!(
            self.start_mode(),
            Some(StartMode::Secondary) | Some(StartMode::ReadOnly)
        ) {
            return self
                .claim_prompt_receipt(agent_id, message_id, text, sender, behavior, false)
                .await;
        }
        #[cfg(feature = "sqlite")]
        {
            use agents_store::ReceiptClaim;
            if let Some(error) = self.inner.queue_store_error.lock().await.clone() {
                return Err(AgentsError::storage(format!(
                    "{error}; queued message not acknowledged as durable"
                )));
            }
            // Sync-gate permit before the snapshot, moved into
            // the closure (see `Inner::queue_sync_gate`): the
            // claim+sync lands in gate order even if this
            // future is aborted at the await, and an abort
            // rollback waiting on the gate observes the claim.
            let permit = self
                .inner
                .queue_sync_gate
                .clone()
                .acquire_owned()
                .await
                .expect("queue sync gate closed");
            // Light snapshot + descriptor fingerprint under one
            // lock acquisition (see `persist_queue_locked_with_permit`).
            let (items, held, fingerprint) = {
                let queues = self.inner.queues.lock().await;
                match queues.get(agent_id) {
                    Some(q) => {
                        let held = held_override.unwrap_or_else(|| q.is_held());
                        (q.persist_rows(), held, q.persist_fingerprint(held))
                    }
                    None => {
                        let held = held_override.unwrap_or(false);
                        (
                            Vec::new(),
                            held,
                            crate::tasks::queue_persist_fingerprint(&[], held),
                        )
                    }
                }
            };
            // This path syncs the queue inside the claim
            // transaction, bypassing `persist_queue_locked`:
            // record the same fingerprint on success, or a
            // later revert to the previously persisted queue
            // would wrongly skip against these newer rows.
            let hash = prompt_request_hash(agent_id, text, sender, behavior);
            let result_json = Self::receipt_result_json(
                agent_id,
                message_id,
                SendMessageStatus::Queued,
                behavior,
            );
            let now = Utc::now().to_rfc3339();
            let (agent_owned, message_owned, hash_owned) =
                (agent_id.to_string(), message_id.to_string(), hash.clone());
            let fingerprints = self.inner.queue_persisted_fingerprints.clone();
            let claims = self.inner.receipt_claims.clone();
            let test_gate = self.queue_persist_test_gate();
            let Some(claim) = self
                .sqlite_blocking(move |sqlite| {
                    let _permit = permit;
                    if let Some(gate) = &test_gate {
                        gate.block_once();
                    }
                    let claim = sqlite.claim_receipt_and_sync_queue_rows(
                        PROMPT_RECEIPT_NAMESPACE,
                        &agent_owned,
                        &message_owned,
                        &hash_owned,
                        Some(&result_json),
                        &now,
                        &agent_owned,
                        &items,
                        held,
                    );
                    // Fingerprint + in-process claim recorded
                    // inside the closure (see
                    // `persist_queue_locked_with_permit` /
                    // `claim_prompt_receipt`): an abort after
                    // the commit must not leave either stale.
                    if matches!(claim, Ok(ReceiptClaim::Claimed(_))) {
                        fingerprints
                            .lock()
                            .unwrap()
                            .insert(agent_owned.clone(), fingerprint);
                        claims
                            .lock()
                            .expect("receipt claims lock poisoned")
                            .insert((
                                PROMPT_RECEIPT_NAMESPACE.to_string(),
                                agent_owned.clone(),
                                message_owned.clone(),
                            ));
                    }
                    claim
                })
                .await
            else {
                return Err(AgentsError::storage(
                    "idempotency receipt journal unavailable (paseo.db is not open); prompt not submitted",
                ));
            };
            let claim = claim?;
            match claim {
                ReceiptClaim::Claimed(_) => Ok(None),
                ReceiptClaim::Existing(record) => self
                    .existing_receipt_outcome(&record, &hash, agent_id, message_id, behavior)
                    .await
                    .map(Some),
            }
        }
        #[cfg(not(feature = "sqlite"))]
        {
            let _ = (agent_id, held_override, message_id, text, sender, behavior);
            Err(AgentsError::storage(
                "idempotency receipt journal unavailable (core built without sqlite); prompt not submitted",
            ))
        }
    }

    /// Receipt state transition, returning whether a row moved.
    /// Pre-dispatch callers (`admitted` -> `dispatching`) treat
    /// `Err`/`false` as fail-closed and do not hand the prompt to
    /// the provider; post-dispatch callers ignore the result (a
    /// failed settle only leaves a more conservative state:
    /// `dispatching` reports outcome-unknown after a restart).
    async fn transition_prompt_receipt(
        &self,
        agent_id: &str,
        message_id: &str,
        from: ReceiptFrom,
        to: ReceiptTo,
        result: Option<(SendMessageStatus, ActiveTurnBehavior)>,
    ) -> Result<bool> {
        #[cfg(feature = "sqlite")]
        {
            use agents_store::ReceiptState;
            let from_states: &[ReceiptState] = match from {
                ReceiptFrom::Admitted => &[ReceiptState::Admitted],
                ReceiptFrom::Dispatching => &[ReceiptState::Dispatching],
            };
            let to_state = match to {
                ReceiptTo::Admitted => ReceiptState::Admitted,
                ReceiptTo::Dispatching => ReceiptState::Dispatching,
                ReceiptTo::Completed => ReceiptState::Completed,
            };
            let result_json = result.map(|(status, behavior)| {
                Self::receipt_result_json(agent_id, message_id, status, behavior)
            });
            let now = Utc::now().to_rfc3339();
            let from_states: Vec<ReceiptState> = from_states.to_vec();
            let (agent_owned, message_owned) = (agent_id.to_string(), message_id.to_string());
            let claims = self.inner.receipt_claims.clone();
            let outcome = match self
                .sqlite_blocking(move |sqlite| {
                    let outcome = sqlite.transition_receipt(
                        PROMPT_RECEIPT_NAMESPACE,
                        &agent_owned,
                        &message_owned,
                        &from_states,
                        to_state,
                        result_json.as_deref(),
                        &now,
                    );
                    // Forget the claim inside the closure, so
                    // an abort after the commit cannot strand
                    // it (see `claim_prompt_receipt`).
                    if matches!(outcome, Ok(true)) && to_state == ReceiptState::Completed {
                        claims
                            .lock()
                            .expect("receipt claims lock poisoned")
                            .remove(&(
                                PROMPT_RECEIPT_NAMESPACE.to_string(),
                                agent_owned.clone(),
                                message_owned.clone(),
                            ));
                    }
                    outcome
                })
                .await
            {
                Some(outcome) => outcome,
                None => Err(AgentsError::storage("paseo.db is not open")),
            };
            match outcome {
                Ok(moved) => Ok(moved),
                Err(e) => {
                    eprintln!(
                        "warning: prompt receipt {message_id} for agent {agent_id} transition failed: {e}"
                    );
                    Err(e)
                }
            }
        }
        #[cfg(not(feature = "sqlite"))]
        {
            let _ = (agent_id, message_id, from, to, result);
            Ok(false)
        }
    }

    /// Batch form of [`Self::transition_prompt_receipt`] for a
    /// dispatch batch: one all-or-none transaction, per-item
    /// result JSON (each item keeps its own behaviour). Returns
    /// whether every receipt moved; `Ok(false)` moved none.
    async fn transition_prompt_receipts(
        &self,
        agent_id: &str,
        receipted: &[(String, ActiveTurnBehavior)],
        from: ReceiptFrom,
        to: ReceiptTo,
        status: SendMessageStatus,
    ) -> Result<bool> {
        if receipted.is_empty() {
            return Ok(true);
        }
        #[cfg(feature = "sqlite")]
        {
            use agents_store::{ReceiptState, ReceiptTransition};
            let from_state = match from {
                ReceiptFrom::Admitted => ReceiptState::Admitted,
                ReceiptFrom::Dispatching => ReceiptState::Dispatching,
            };
            let to_state = match to {
                ReceiptTo::Admitted => ReceiptState::Admitted,
                ReceiptTo::Dispatching => ReceiptState::Dispatching,
                ReceiptTo::Completed => ReceiptState::Completed,
            };
            let transitions: Vec<ReceiptTransition> = receipted
                .iter()
                .map(|(key, behavior)| ReceiptTransition {
                    scope_id: agent_id.to_string(),
                    key: key.clone(),
                    from: vec![from_state],
                    to: to_state,
                    result_json: Some(Self::receipt_result_json(agent_id, key, status, *behavior)),
                })
                .collect();
            let now = Utc::now().to_rfc3339();
            let claims = self.inner.receipt_claims.clone();
            let claim_keys: Vec<String> = receipted.iter().map(|(key, _)| key.clone()).collect();
            let agent_owned = agent_id.to_string();
            let outcome = match self
                .sqlite_blocking(move |sqlite| {
                    let outcome =
                        sqlite.transition_receipts(PROMPT_RECEIPT_NAMESPACE, &transitions, &now);
                    // Forget claims inside the closure (see
                    // `transition_prompt_receipt`).
                    if matches!(outcome, Ok(true)) && to_state == ReceiptState::Completed {
                        let mut claims = claims.lock().expect("receipt claims lock poisoned");
                        for key in claim_keys {
                            claims.remove(&(
                                PROMPT_RECEIPT_NAMESPACE.to_string(),
                                agent_owned.clone(),
                                key,
                            ));
                        }
                    }
                    outcome
                })
                .await
            {
                Some(outcome) => outcome,
                None => Err(AgentsError::storage("paseo.db is not open")),
            };
            match outcome {
                Ok(moved) => Ok(moved),
                Err(e) => {
                    eprintln!(
                        "warning: prompt receipts for agent {agent_id} batch transition failed: {e}"
                    );
                    Err(e)
                }
            }
        }
        #[cfg(not(feature = "sqlite"))]
        {
            let _ = (agent_id, from, to, status);
            Ok(false)
        }
    }

    /// Admit a message to an agent, honouring the delivery
    /// behaviour, without waiting for the turn it starts.
    ///
    /// With a client `message_id` (1..=256 bytes) the prompt is
    /// idempotent: the durable receipt is claimed atomically
    /// before dispatch, a retry with the same id and request is
    /// acknowledged as `duplicate` without submitting again (in
    /// this process and after a restart), the same id with a
    /// different request is [`AgentsError::MessageIdConflict`],
    /// and an id left `dispatching` by a previous process is
    /// [`AgentsError::RequestOutcomeUnknown`]. Unknown agent and
    /// empty text are rejected before the claim, so they leave no
    /// receipt and the id stays retryable. Without an id, a queue
    /// id is generated and no receipt is written.
    ///
    /// A direct human prompt runs immediately by itself and does
    /// not sweep the queue; agent messages default to `steer`.
    /// Spawn the queue drain for `id` under the agent op lock.
    fn spawn_queue_drain(&self, id: &str, generation: u64) -> tokio::task::JoinHandle<Result<()>> {
        let core = self.clone();
        let agent_id = id.to_string();
        // Capture the admission epoch: a drain spawned before
        // stop must not dispatch after stop (or in a later
        // epoch after restart — restored-queue dispatch owns
        // that), even if it waits on the op lock meanwhile.
        tokio::spawn(async move {
            let lock = core.agent_op_lock(&agent_id).await;
            let _guard = lock.lock().await;
            core.drain_queue_locked(&agent_id, generation)
                .await
                .map(|_| ())
        })
    }

    async fn agent_is_running(&self, id: &str) -> bool {
        let owned_id = id.to_string();
        self.registry_read(move |registry| {
            registry
                .get(&owned_id)
                .is_some_and(|r| r.last_status == AgentStatus::Running)
        })
        .await
    }

    async fn queue_is_held(&self, id: &str) -> bool {
        self.inner
            .queues
            .lock()
            .await
            .get(id)
            .is_some_and(|q| q.is_held())
    }

    pub async fn admit_message(
        &self,
        id: &str,
        text: &str,
        sender: MessageSenderKind,
        behavior: Option<ActiveTurnBehavior>,
        message_id: Option<&str>,
    ) -> Result<MessageAdmission> {
        validate_prompt(text)?;
        let generation = self.require_started_generation()?;
        self.require_writable("admit_message")?;
        if let Some(message_id) = message_id {
            if message_id.is_empty() || message_id.len() > 256 {
                return Err(AgentsError::InvalidConfig(
                    "messageId must be 1..=256 bytes".into(),
                ));
            }
        }
        let behavior = behavior.unwrap_or_else(|| sender.default_behavior());
        let mut status = {
            let owned_id = id.to_string();
            let found = self
                .registry_read(move |registry| {
                    registry
                        .get(&owned_id)
                        .map(|record| (record.is_archived(), record.last_status))
                })
                .await
                .ok_or_else(|| AgentsError::AgentNotFound(id.to_string()))?;
            // Before any receipt claim or queue admission: an
            // archived agent accepts no prompt (the receipt must
            // not be claimed for a prompt that can never run).
            if found.0 {
                return Err(AgentsError::AgentArchived(id.to_string()));
            }
            found.1
        };
        if status == AgentStatus::Running {
            // Stale `running` with no live turn (persisted
            // record after restart, machine settled by an
            // interrupt the registry save missed): admitting
            // as running queues/steers into a turn that will
            // never settle, so the prompt never dispatches.
            // The machine + session activity are ground truth.
            let machine_running = self
                .inner
                .machines
                .lock()
                .await
                .get(id)
                .is_some_and(|m| m.status == AgentStatus::Running);
            let session_active = self
                .inner
                .sessions
                .lock()
                .await
                .get(id)
                .is_some_and(|s| s.is_turn_active());
            if !machine_running && !session_active {
                status = AgentStatus::Idle;
            }
        }
        // Queued paths claim the receipt atomically WITH the
        // queue row (see `persist_queue_claiming_receipt`), so a
        // crash cannot leave an admitted receipt whose prompt
        // never queued. The direct interrupt path has no queue
        // row: it claims `dispatching` up front, so a crash
        // before the handoff reads outcome-unknown, never a
        // duplicate ack for a prompt that never ran.
        let direct = status == AgentStatus::Running && behavior == ActiveTurnBehavior::Interrupt;
        if direct {
            self.require_generation(generation)?;
            if let Some(message_id) = message_id {
                if let Some(receipt) = self
                    .claim_prompt_receipt(id, message_id, text, sender, behavior, true)
                    .await?
                {
                    return Ok(MessageAdmission {
                        receipt,
                        dispatch: None,
                    });
                }
            }
        }
        self.require_generation(generation)?;
        self.admit_claimed_message(id, text, sender, behavior, status, message_id, generation)
            .await
    }

    /// Admission after the receipt claim (see
    /// [`AgentsCore::admit_message`]). Errors here are pre-handoff
    /// rejections the caller rolls the receipt back for — except
    /// a failed steer attempt, whose message stays queued with
    /// its receipt `admitted`; that error is deferred to
    /// [`MessageAdmission::wait`] instead of returning `Err`.
    #[allow(clippy::too_many_arguments)]
    async fn admit_claimed_message(
        &self,
        id: &str,
        text: &str,
        sender: MessageSenderKind,
        behavior: ActiveTurnBehavior,
        status: AgentStatus,
        message_id: Option<&str>,
        generation: u64,
    ) -> Result<MessageAdmission> {
        self.require_generation(generation)?;
        let effective_id = message_id
            .map(str::to_string)
            .unwrap_or_else(|| format!("msg-{id}-{}", uuid::Uuid::new_v4().simple()));
        let message = QueuedMessage {
            message_id: effective_id.clone(),
            text: text.into(),
            sender,
            behavior,
            seq: 0,
            provider_switch: None,
            dispatching: false,
            has_receipt: message_id.is_some(),
        };
        let receipt = |status: SendMessageStatus| SendMessageReceipt {
            message_id: effective_id.clone(),
            status,
            behavior,
        };
        if status != AgentStatus::Running {
            // Idle: admit and dispatch at once (a queued human
            // message skips the quiet window and starts a turn).
            // Dispatch goes through the queue drain so a staged
            // provider switch ahead of this message executes alone
            // on its target instead of being text-joined into this
            // turn. The drain runs in a spawned task so admission
            // (and the transport's acknowledgement) does not wait
            // for the turn; `send_message` waits on it.
            // Hold the persist lock across admit + claim+persist
            // (see `persist_queue_locked`).
            let _persist_guard = self.inner.queue_persist_lock.lock().await;
            let (held, reopen, inserted) = {
                let mut queues = self.inner.queues.lock().await;
                let queue = queues
                    .entry(id.to_string())
                    .or_insert_with(MessageQueue::new);
                // A direct human prompt (steer/interrupt) reopens
                // a held queue (docs/agent-lifecycle.md: Stop
                // holds until a direct prompt reopens); a queued
                // message leaves the hold in place. The reopen
                // lands only once the claim commits — a duplicate
                // retry must not reopen a held queue.
                let reopen = queue.is_held()
                    && sender == MessageSenderKind::Human
                    && behavior != ActiveTurnBehavior::Queue;
                let held = queue.is_held() && !reopen;
                let inserted = !queue
                    .peek_all()
                    .iter()
                    .any(|m| m.message_id == effective_id);
                queue.admit(message)?;
                (held, reopen, inserted)
            };
            // Abort guard before the claim+persist await: an
            // abort withdraws the row, or holds it when the
            // detached claim landed (see `QueueRollback`).
            let mut rollback = QueueMutationGuard::new(
                self,
                id,
                QueueRollback::Admitted {
                    message_id: effective_id.clone(),
                    inserted,
                    has_receipt: message_id.is_some(),
                },
            );
            let duplicate = match self
                .persist_queue_claiming_receipt(
                    id,
                    Some(held),
                    message_id.map(|mid| (mid, text, sender, behavior)),
                )
                .await
            {
                Ok(duplicate) => duplicate,
                Err(e) => {
                    if inserted {
                        if let Some(q) = self.inner.queues.lock().await.get_mut(id) {
                            q.withdraw(&effective_id);
                        }
                    }
                    rollback.disarm();
                    return Err(e);
                }
            };
            if let Some(receipt) = duplicate {
                if inserted {
                    if let Some(q) = self.inner.queues.lock().await.get_mut(id) {
                        q.withdraw(&effective_id);
                    }
                }
                rollback.disarm();
                return Ok(MessageAdmission {
                    receipt,
                    dispatch: None,
                });
            }
            if reopen {
                if let Some(q) = self.inner.queues.lock().await.get_mut(id) {
                    q.reopen();
                }
            }
            drop(_persist_guard);
            self.publish_queue_changed(id);
            if held {
                rollback.disarm();
                return Ok(MessageAdmission {
                    receipt: receipt(SendMessageStatus::Queued),
                    dispatch: None,
                });
            }
            if message_id.is_some() {
                let _ = self
                    .transition_prompt_receipt(
                        id,
                        &effective_id,
                        ReceiptFrom::Admitted,
                        ReceiptTo::Admitted,
                        Some((SendMessageStatus::Dispatched, behavior)),
                    )
                    .await;
            }
            let dispatch = self.spawn_queue_drain(id, generation);
            rollback.disarm();
            return Ok(MessageAdmission {
                receipt: receipt(SendMessageStatus::Dispatched),
                dispatch: Some(dispatch),
            });
        }
        // Agent is running.
        match behavior {
            ActiveTurnBehavior::Interrupt => {
                // The receipt claimed `dispatching` in
                // `admit_message` before this spawn.
                let core = self.clone();
                let agent_id = id.to_string();
                let prompt = text.to_string();
                let receipt_key = message_id.map(|_| effective_id.clone());
                let dispatch = tokio::spawn(async move {
                    // Admission epoch guard: no interrupt/run
                    // after stop (receipt stays dispatching,
                    // matching crash outcome-unknown semantics).
                    core.require_generation(generation)?;
                    core.interrupt_agent(&agent_id).await?;
                    core.require_generation(generation)?;
                    // A direct human prompt reopens the held queue.
                    if let Some(q) = core.inner.queues.lock().await.get_mut(&agent_id) {
                        q.reopen();
                    }
                    core.persist_queue_logged(&agent_id).await;
                    core.publish_queue_changed(&agent_id);
                    let result = core
                        .run_agent_with_user_message_id(&agent_id, &prompt, receipt_key.as_deref())
                        .await;
                    if result.is_ok() {
                        if let Some(key) = &receipt_key {
                            let _ = core
                                .transition_prompt_receipt(
                                    &agent_id,
                                    key,
                                    ReceiptFrom::Dispatching,
                                    ReceiptTo::Completed,
                                    Some((SendMessageStatus::Dispatched, behavior)),
                                )
                                .await;
                        }
                    }
                    // On failure the receipt stays `dispatching`:
                    // the prompt may have reached the provider, so
                    // a restart reports outcome-unknown instead of
                    // resubmitting. In-process retries still
                    // acknowledge as duplicates.
                    result.map(|_| ())
                });
                Ok(MessageAdmission {
                    receipt: receipt(SendMessageStatus::Dispatched),
                    dispatch: Some(dispatch),
                })
            }
            ActiveTurnBehavior::Steer => {
                // Admit first so the message survives a failed steer.
                // Marked dispatching for the attempt: withdraw,
                // promote, and batch drain all refuse the row until
                // the steer settles.
                let _persist_guard = self.inner.queue_persist_lock.lock().await;
                let inserted = {
                    let mut queues = self.inner.queues.lock().await;
                    let queue = queues
                        .entry(id.to_string())
                        .or_insert_with(MessageQueue::new);
                    let inserted = !queue
                        .peek_all()
                        .iter()
                        .any(|m| m.message_id == effective_id);
                    queue.admit(message.clone())?;
                    if inserted {
                        queue.set_dispatching(&effective_id, true);
                    }
                    inserted
                };
                // Abort guard before the claim+persist await
                // (the row is already marked dispatching):
                // cleanup withdraws it, or unmarks+holds it
                // when the detached claim landed.
                let mut rollback = QueueMutationGuard::new(
                    self,
                    id,
                    QueueRollback::Admitted {
                        message_id: effective_id.clone(),
                        inserted,
                        has_receipt: message_id.is_some(),
                    },
                );
                let duplicate = match self
                    .persist_queue_claiming_receipt(
                        id,
                        None,
                        message_id.map(|mid| (mid, text, sender, behavior)),
                    )
                    .await
                {
                    Ok(duplicate) => duplicate,
                    Err(e) => {
                        if inserted {
                            if let Some(q) = self.inner.queues.lock().await.get_mut(id) {
                                q.withdraw(&effective_id);
                            }
                        }
                        rollback.disarm();
                        return Err(e);
                    }
                };
                if let Some(receipt) = duplicate {
                    if inserted {
                        if let Some(q) = self.inner.queues.lock().await.get_mut(id) {
                            q.withdraw(&effective_id);
                        }
                    }
                    rollback.disarm();
                    return Ok(MessageAdmission {
                        receipt,
                        dispatch: None,
                    });
                }
                drop(_persist_guard);
                self.publish_queue_changed(id);
                // Hand off from the admission rollback to the
                // dispatch guard with no await in between, and
                // flip to dispatching before the receipt
                // transition await.
                let mut cleanup = DispatchCleanupGuard::steer(
                    self,
                    id,
                    &effective_id,
                    message_id.is_some(),
                    None,
                );
                cleanup.mark_dispatching();
                rollback.disarm();
                if message_id.is_some() {
                    // Fail closed, mirroring `promote_queued_steer`:
                    // steer only once the receipt is durably
                    // `dispatching`. Steering on a failed/refused
                    // transition would hand the prompt to the
                    // provider while its receipt still reads
                    // `admitted` — a crash then resubmits it. The
                    // message stays queued instead and the
                    // admission honestly says so.
                    #[cfg(test)]
                    let injected_failure = self
                        .inner
                        .fail_next_steer_receipt_transition
                        .swap(false, Ordering::SeqCst);
                    #[cfg(not(test))]
                    let injected_failure = false;
                    let transitioned = if injected_failure {
                        Ok(false)
                    } else {
                        self.transition_prompt_receipt(
                            id,
                            &effective_id,
                            ReceiptFrom::Admitted,
                            ReceiptTo::Dispatching,
                            Some((SendMessageStatus::Dispatched, behavior)),
                        )
                        .await
                    };
                    if !matches!(transitioned, Ok(true)) {
                        cleanup.mark_pre_dispatch();
                        if let Some(q) = self.inner.queues.lock().await.get_mut(id) {
                            q.set_dispatching(&effective_id, false);
                        }
                        if let Err(e) = self.persist_queue(id).await {
                            // The durable row may still read
                            // dispatching: hold the queue so no
                            // drain dispatches around it, and log.
                            if let Some(q) = self.inner.queues.lock().await.get_mut(id) {
                                q.hold();
                            }
                            eprintln!(
                                "warning: steer receipt {effective_id} for agent {id} did not                                  transition and queue persist failed ({e}); queue held"
                            );
                        } else {
                            eprintln!(
                                "warning: steer receipt {effective_id} for agent {id} was not                                  in admitted state; message stays queued"
                            );
                        }
                        self.publish_queue_changed(id);
                        cleanup.disarm();
                        return Ok(MessageAdmission {
                            receipt: receipt(SendMessageStatus::Queued),
                            dispatch: None,
                        });
                    }
                }
                // Epoch may have rolled while persisting: never
                // steer a prior epoch's prompt into a new
                // epoch's session; it stays queued instead.
                let steered = if self.require_generation(generation).is_err() {
                    Ok(false)
                } else {
                    match self.inner.sessions.lock().await.get(id).cloned() {
                        Some(session) => {
                            let turn_id = self
                                .inner
                                .machines
                                .lock()
                                .await
                                .get(id)
                                .and_then(|m| m.active_turn_id.clone())
                                .unwrap_or_default();
                            session.steer_active_turn(text, &turn_id).await
                        }
                        None => Ok(false),
                    }
                };
                if !matches!(steered, Ok(true)) {
                    cleanup.mark_pre_dispatch();
                }
                match steered {
                    Ok(true) => {
                        // Delivered into the running turn: withdraw
                        // from the queue and complete the receipt.
                        // No canonical user row is recorded for a
                        // steered prompt (it joins the running
                        // turn), so the row-id rule does not apply.
                        if let Some(q) = self.inner.queues.lock().await.get_mut(id) {
                            q.withdraw(&message.message_id);
                        }
                        self.persist_queue_logged(id).await;
                        self.publish_queue_changed(id);
                        if message_id.is_some() {
                            let _ = self
                                .transition_prompt_receipt(
                                    id,
                                    &effective_id,
                                    ReceiptFrom::Dispatching,
                                    ReceiptTo::Completed,
                                    Some((SendMessageStatus::Dispatched, behavior)),
                                )
                                .await;
                        }
                        cleanup.disarm();
                        Ok(MessageAdmission {
                            receipt: receipt(SendMessageStatus::Dispatched),
                            dispatch: None,
                        })
                    }
                    Ok(false) => {
                        // Cannot steer: stays queued until the turn
                        // settles; receipt reverts to admitted.
                        if let Some(q) = self.inner.queues.lock().await.get_mut(id) {
                            q.set_dispatching(&effective_id, false);
                        }
                        self.persist_queue_logged(id).await;
                        self.publish_queue_changed(id);
                        if message_id.is_some() {
                            let _ = self
                                .transition_prompt_receipt(
                                    id,
                                    &effective_id,
                                    ReceiptFrom::Dispatching,
                                    ReceiptTo::Admitted,
                                    Some((SendMessageStatus::Queued, behavior)),
                                )
                                .await;
                        }
                        // Race: the turn may have settled while
                        // the steer was attempted, so no drain
                        // will ever be triggered for this row.
                        // Recheck and drain ourselves; the
                        // receipt then honestly says dispatched.
                        if !self.agent_is_running(id).await && !self.queue_is_held(id).await {
                            let dispatch = self.spawn_queue_drain(id, generation);
                            cleanup.disarm();
                            return Ok(MessageAdmission {
                                receipt: receipt(SendMessageStatus::Dispatched),
                                dispatch: Some(dispatch),
                            });
                        }
                        cleanup.disarm();
                        Ok(MessageAdmission {
                            receipt: receipt(SendMessageStatus::Queued),
                            dispatch: None,
                        })
                    }
                    Err(e) => {
                        // Steer attempt failed; the message stays
                        // queued and its receipt stays admitted, so
                        // a retry acknowledges as duplicate while
                        // the queued copy dispatches at drain. The
                        // error is deferred to `wait` so admission
                        // does not roll the receipt back.
                        if let Some(q) = self.inner.queues.lock().await.get_mut(id) {
                            q.set_dispatching(&effective_id, false);
                        }
                        self.persist_queue_logged(id).await;
                        self.publish_queue_changed(id);
                        if message_id.is_some() {
                            let _ = self
                                .transition_prompt_receipt(
                                    id,
                                    &effective_id,
                                    ReceiptFrom::Dispatching,
                                    ReceiptTo::Admitted,
                                    Some((SendMessageStatus::Queued, behavior)),
                                )
                                .await;
                        }
                        let dispatch = tokio::spawn(async move { Err(e) });
                        cleanup.disarm();
                        Ok(MessageAdmission {
                            receipt: receipt(SendMessageStatus::Queued),
                            dispatch: Some(dispatch),
                        })
                    }
                }
            }
            ActiveTurnBehavior::Queue => {
                let _persist_guard = self.inner.queue_persist_lock.lock().await;
                let inserted = {
                    let mut queues = self.inner.queues.lock().await;
                    let queue = queues
                        .entry(id.to_string())
                        .or_insert_with(MessageQueue::new);
                    let inserted = !queue
                        .peek_all()
                        .iter()
                        .any(|m| m.message_id == effective_id);
                    queue.admit(message)?;
                    inserted
                };
                // Abort guard before the claim+persist await.
                let mut rollback = QueueMutationGuard::new(
                    self,
                    id,
                    QueueRollback::Admitted {
                        message_id: effective_id.clone(),
                        inserted,
                        has_receipt: message_id.is_some(),
                    },
                );
                let duplicate = match self
                    .persist_queue_claiming_receipt(
                        id,
                        None,
                        message_id.map(|mid| (mid, text, sender, behavior)),
                    )
                    .await
                {
                    Ok(duplicate) => duplicate,
                    Err(e) => {
                        if inserted {
                            if let Some(q) = self.inner.queues.lock().await.get_mut(id) {
                                q.withdraw(&effective_id);
                            }
                        }
                        rollback.disarm();
                        return Err(e);
                    }
                };
                if let Some(receipt) = duplicate {
                    if inserted {
                        if let Some(q) = self.inner.queues.lock().await.get_mut(id) {
                            q.withdraw(&effective_id);
                        }
                    }
                    rollback.disarm();
                    return Ok(MessageAdmission {
                        receipt,
                        dispatch: None,
                    });
                }
                drop(_persist_guard);
                self.publish_queue_changed(id);
                // Race: status was Running at snapshot, but the
                // turn may have settled before this admit, after
                // its settle-drain already passed — the row
                // would sit queued forever. Recheck and drain.
                if !self.agent_is_running(id).await && !self.queue_is_held(id).await {
                    let dispatch = self.spawn_queue_drain(id, generation);
                    rollback.disarm();
                    return Ok(MessageAdmission {
                        receipt: receipt(SendMessageStatus::Dispatched),
                        dispatch: Some(dispatch),
                    });
                }
                rollback.disarm();
                Ok(MessageAdmission {
                    receipt: receipt(SendMessageStatus::Queued),
                    dispatch: None,
                })
            }
        }
    }

    /// Send a message to an agent and wait for the dispatch this
    /// admission started (the pre-receipt `send_message`
    /// semantics): an idle/interrupt prompt returns after its
    /// turn, a queued/steered one returns at admission. See
    /// [`AgentsCore::admit_message`] for the idempotency contract.
    pub async fn send_message(
        &self,
        id: &str,
        text: &str,
        sender: MessageSenderKind,
        behavior: Option<ActiveTurnBehavior>,
        message_id: Option<&str>,
    ) -> Result<SendMessageReceipt> {
        let admission = self
            .admit_message(id, text, sender, behavior, message_id)
            .await?;
        let receipt = admission.receipt.clone();
        admission.wait().await?;
        Ok(receipt)
    }

    /// Respond to a pending permission request.
    pub async fn respond_to_permission(
        &self,
        id: &str,
        request_id: &str,
        response: AgentPermissionResponse,
    ) -> Result<Option<String>> {
        self.require_started()?;
        self.require_writable("respond_to_permission")?;
        // No driver consumes updatedInput/interrupt yet:
        // reject meaningful values instead of acking a no-op.
        match &response {
            crate::provider::AgentPermissionResponse::Allow {
                updated_input: Some(input),
                ..
            } if !input.is_empty() => {
                return Err(AgentsError::InvalidConfig(
                    "updatedInput is not supported by any provider driver yet".into(),
                ));
            }
            crate::provider::AgentPermissionResponse::Deny {
                interrupt: Some(true),
                ..
            } => {
                return Err(AgentsError::InvalidConfig(
                    "interrupt is not supported by any provider driver yet".into(),
                ));
            }
            _ => {}
        }
        // A persisted agent with no live session (daemon
        // restarted, runtime collected) is not `agent_not_found`:
        // the agent exists, the permission request died with the
        // old process. Only a truly unknown agent is not-found.
        if self.snapshot_async(id).await.is_none() {
            return Err(AgentsError::AgentNotFound(id.to_string()));
        }
        let session = self
            .inner
            .sessions
            .lock()
            .await
            .get(id)
            .cloned()
            .ok_or_else(|| AgentsError::PermissionRequestNotFound(request_id.to_string()))?;
        let known = self
            .inner
            .pending_permissions
            .lock()
            .await
            .get(id)
            .is_some_and(|list| list.iter().any(|r| r.request.id == request_id))
            || session
                .get_pending_permissions()
                .iter()
                .any(|r| r.id == request_id);
        if !known {
            return Err(AgentsError::PermissionRequestNotFound(
                request_id.to_string(),
            ));
        }
        let follow_up = session
            .respond_to_permission(request_id, response.clone())
            .await?;
        if let Some(list) = self.inner.pending_permissions.lock().await.get_mut(id) {
            list.retain(|r| r.request.id != request_id);
        }
        self.inner.bus.publish(CoreEvent::AgentStream {
            agent_id: id.to_string(),
            event: AgentStreamEvent::PermissionResolved {
                provider: session.provider().to_string(),
                request_id: request_id.to_string(),
                resolution: response,
                turn_id: None,
            },
        });
        Ok(follow_up)
    }

    /// Interrupt a running turn so an operation-lock holder
    /// (archive/close/delete) is not stuck behind it: the turn
    /// settles, its drain sees the held queue and stops, and the
    /// lock frees. Best-effort: a failed interrupt still proceeds
    /// to the lock, which waits for the turn to settle on its own.
    async fn interrupt_if_running(&self, id: &str) {
        let running = {
            let owned_id = id.to_string();
            self.registry_read(move |registry| {
                registry
                    .get(&owned_id)
                    .map(|r| r.last_status == AgentStatus::Running)
                    .unwrap_or(false)
            })
            .await
        };
        if running {
            let _ = self.interrupt_agent(id).await;
        }
    }

    /// Whether `agents.idleRuntimeCleanup` currently allows
    /// collection. Re-read from `config.json` on every check so
    /// toggling it off mid-sweep stops further collection
    /// (docs/agent-lifecycle.md); a malformed config keeps the
    /// default (enabled), matching the launch behaviour.
    async fn idle_cleanup_enabled(&self) -> bool {
        self.load_daemon_config_async()
            .await
            .map(|c| c.agents.idle_runtime_cleanup.unwrap_or(true))
            .unwrap_or(true)
    }

    /// All managed descendants of `id` (children, grandchildren,
    /// …) via the parent label, with whether any of them is
    /// working (running/initializing). A working descendant at
    /// any depth vetoes collecting an ancestor: the ancestor's
    /// runtime owns the relationship the descendant reports
    /// through (docs/agent-lifecycle.md).
    async fn descendant_veto(&self, id: &str) -> (Vec<String>, bool) {
        let owned_id = id.to_string();
        self.registry_read(move |registry| Self::descendant_veto_in(registry, &owned_id))
            .await
    }

    fn descendant_veto_in(registry: &AgentRegistry, id: &str) -> (Vec<String>, bool) {
        let records = registry.list(true, true);
        // Children by parent label, in registry order per
        // parent, so the walk stays linear instead of
        // rescanning every record (with a linear `contains`)
        // per frontier node. The stack walk and descendant
        // order match the previous scan exactly.
        let mut children: HashMap<&str, Vec<&AgentRecord>> = HashMap::new();
        for record in &records {
            if let Some(parent) = record
                .labels
                .get(agents_tools::agent_labels::PARENT_AGENT_ID_LABEL)
            {
                children.entry(parent.as_str()).or_default().push(record);
            }
        }
        let mut descendants: Vec<String> = Vec::new();
        let mut seen: HashSet<&str> = HashSet::new();
        let mut frontier: Vec<&str> = vec![id];
        while let Some(parent) = frontier.pop() {
            for record in children.get(parent).into_iter().flatten() {
                if seen.insert(record.id.as_str()) {
                    descendants.push(record.id.clone());
                    frontier.push(record.id.as_str());
                }
            }
        }
        let working = records.iter().any(|record| {
            seen.contains(record.id.as_str())
                && record.archived_at.is_none()
                && matches!(
                    record.last_status,
                    AgentStatus::Running | AgentStatus::Initializing
                )
        });
        (descendants, working)
    }

    /// Protected work for `id` or any descendant: queued or
    /// dispatching deliveries, pending permissions (core-side
    /// or session-side), or a pending provider wakeup.
    async fn has_idle_protected_work(&self, id: &str, descendants: &[String]) -> bool {
        let mut ids: Vec<&str> = vec![id];
        ids.extend(descendants.iter().map(String::as_str));
        {
            let queues = self.inner.queues.lock().await;
            if ids
                .iter()
                .any(|agent| queues.get(*agent).is_some_and(|queue| !queue.is_empty()))
            {
                return true;
            }
        }
        {
            let dispatching = self.inner.dispatching.lock().await;
            if ids.iter().any(|agent| {
                dispatching
                    .get(*agent)
                    .is_some_and(|batch| !batch.is_empty())
            }) {
                return true;
            }
        }
        {
            let pending = self.inner.pending_permissions.lock().await;
            if ids
                .iter()
                .any(|agent| pending.get(*agent).is_some_and(|list| !list.is_empty()))
            {
                return true;
            }
        }
        let sessions: Vec<Arc<dyn AgentSession>> = {
            let sessions = self.inner.sessions.lock().await;
            ids.iter()
                .filter_map(|agent| sessions.get(*agent).cloned())
                .collect()
        };
        sessions.iter().any(|session| {
            session.has_pending_wakeup() || !session.get_pending_permissions().is_empty()
        })
    }

    /// One idle-eligibility evaluation for `id` at `now`.
    /// `Blocked` means the agent is idle past the policy timeout
    /// but protected work or a provider veto (false, error, or
    /// timeout from `can_stop_runtime`) retains it — the caller
    /// starts a fresh idle hour. `Waiting` is that fresh hour
    /// still running with nothing currently blocking.
    async fn idle_eligibility(
        &self,
        id: &str,
        session: &Arc<dyn AgentSession>,
        now: DateTime<Utc>,
        can_stop_timeout: std::time::Duration,
    ) -> IdleEligibility {
        let policy = IdleCollectionPolicy::default();
        let (status, idle_secs) = {
            let owned_id = id.to_string();
            let found = self
                .registry_read(move |registry| {
                    registry.get(&owned_id).and_then(|record| {
                        if record.archived_at.is_some() {
                            None
                        } else {
                            let last = record.last_activity_at.unwrap_or(record.updated_at);
                            let idle_secs = (now - last).num_seconds().max(0) as u64;
                            Some((record.last_status, idle_secs))
                        }
                    })
                })
                .await;
            let Some(found) = found else {
                return IdleEligibility::Gone;
            };
            found
        };
        if status != AgentStatus::Idle || idle_secs < policy.idle_timeout_secs {
            return IdleEligibility::NotYet;
        }
        let (descendants, descendant_working) = self.descendant_veto(id).await;
        if descendant_working || self.has_idle_protected_work(id, &descendants).await {
            return IdleEligibility::Blocked;
        }
        // Provider veto: false, an error, and a timeout all
        // retain the runtime; there is no deadline that
        // overrides a veto (docs/agent-lifecycle.md).
        match tokio::time::timeout(can_stop_timeout, session.can_stop_runtime()).await {
            Ok(Ok(true)) => {}
            _ => return IdleEligibility::Blocked,
        }
        if self
            .inner
            .idle_collect_not_before
            .lock()
            .await
            .get(id)
            .is_some_and(|not_before| now < *not_before)
        {
            return IdleEligibility::Waiting;
        }
        IdleEligibility::Ready
    }

    /// Start the fresh idle hour after a blocked sweep.
    async fn defer_idle_collection(&self, id: &str, now: DateTime<Utc>) {
        let policy = IdleCollectionPolicy::default();
        self.inner.idle_collect_not_before.lock().await.insert(
            id.to_string(),
            now + chrono::Duration::seconds(policy.idle_timeout_secs as i64),
        );
    }

    /// Collect idle runtimes (docs/agent-lifecycle.md): release the
    /// provider process of agents idle for at least the policy
    /// timeout, preserving record/conversation/session for resume.
    /// Protected work — queued or dispatching messages, pending
    /// permissions (core or session), a working managed
    /// descendant at any depth, a pending wakeup, or a provider
    /// `can_stop_runtime` veto/error/timeout — always wins, and
    /// a blocked agent starts a fresh idle hour. Eligibility is
    /// revalidated inside the per-agent operation lock (taken
    /// without interrupting anything) before the session closes,
    /// so a prompt admitted after the first probe prevents
    /// collection instead of being interrupted by it. The
    /// `agents.idleRuntimeCleanup` toggle is re-read per agent
    /// and again inside the lock. Returns the collected ids.
    pub async fn collect_idle_runtimes(&self, now: DateTime<Utc>) -> Vec<String> {
        self.collect_idle_runtimes_with_can_stop_timeout(now, std::time::Duration::from_secs(5))
            .await
    }

    async fn collect_idle_runtimes_with_can_stop_timeout(
        &self,
        now: DateTime<Utc>,
        can_stop_timeout: std::time::Duration,
    ) -> Vec<String> {
        // Idle collection is primary-daemon work; a secondary or
        // read-only core never sweeps runtimes.
        if !self.is_started()
            || matches!(
                self.start_mode(),
                Some(StartMode::Secondary) | Some(StartMode::ReadOnly)
            )
        {
            return Vec::new();
        }
        let live: Vec<String> = self.inner.sessions.lock().await.keys().cloned().collect();
        let mut collected = Vec::new();
        for id in live {
            if !self.is_started() {
                break;
            }
            // Toggle re-read per agent: disabling mid-sweep
            // stops the sweep and keeps existing idle
            // timestamps/clocks (no fresh hour is started).
            if !self.idle_cleanup_enabled().await {
                break;
            }
            let Some(session) = self.inner.sessions.lock().await.get(&id).cloned() else {
                continue;
            };
            match self
                .idle_eligibility(&id, &session, now, can_stop_timeout)
                .await
            {
                IdleEligibility::Blocked => {
                    self.defer_idle_collection(&id, now).await;
                    continue;
                }
                IdleEligibility::Ready => {}
                IdleEligibility::Waiting | IdleEligibility::NotYet => continue,
                IdleEligibility::Gone => {
                    self.inner.idle_collect_not_before.lock().await.remove(&id);
                    continue;
                }
            }
            // Revalidate inside the operation lock without
            // interrupting: a contended lock means a turn,
            // dispatch, switch, or lifecycle operation is in
            // flight, which is itself protected work.
            let lock = self.agent_op_lock(&id).await;
            let Ok(_guard) = lock.try_lock() else {
                self.defer_idle_collection(&id, now).await;
                continue;
            };
            if !self.idle_cleanup_enabled().await {
                break;
            }
            // The session may have been swapped since the probe.
            let current = self.inner.sessions.lock().await.get(&id).cloned();
            let Some(current) = current.filter(|current| Arc::ptr_eq(current, &session)) else {
                continue;
            };
            match self
                .idle_eligibility(&id, &current, now, can_stop_timeout)
                .await
            {
                IdleEligibility::Ready => {}
                IdleEligibility::Blocked => {
                    self.defer_idle_collection(&id, now).await;
                    continue;
                }
                _ => continue,
            }
            // Close without interrupt: eligibility was just
            // revalidated under the lock, so nothing is running
            // to interrupt. A close failure retains the runtime
            // for a later sweep.
            let removed = {
                let mut sessions = self.inner.sessions.lock().await;
                match sessions.get(&id) {
                    Some(existing) if Arc::ptr_eq(existing, &current) => sessions.remove(&id),
                    _ => None,
                }
            };
            let Some(session) = removed else { continue };
            // Bounded close: a wedged provider close must not
            // serialize the sweep (and the op lock) behind it.
            // Past the deadline the close future is abandoned
            // (child kill-on-drop) and the agent still counts
            // collected — retaining it would repeat the same
            // wedge every sweep.
            let close_result = tokio::time::timeout(STOP_TASK_DEADLINE, session.close()).await;
            if close_result.is_err() {
                eprintln!("warning: idle session close timed out for agent {id}; abandoning");
            }
            if matches!(close_result, Ok(Err(_))) {
                self.inner
                    .sessions
                    .lock()
                    .await
                    .entry(id.clone())
                    .or_insert(session);
                self.defer_idle_collection(&id, now).await;
                continue;
            }
            {
                let mut machines = self.inner.machines.lock().await;
                if let Some(machine) = machines.get_mut(&id) {
                    let _ = machine.transition_to(AgentStatus::Closed);
                }
            }
            let _ = self.set_status(&id, AgentStatus::Closed, None).await;
            self.inner.idle_collect_not_before.lock().await.remove(&id);
            collected.push(id);
        }
        collected
    }

    /// Close the live runtime, keeping the durable record (resumable).
    pub async fn close_agent(&self, id: &str) -> Result<()> {
        self.require_started()?;
        self.require_writable("close_agent")?;
        self.interrupt_if_running(id).await;
        let lock = self.agent_op_lock(id).await;
        let _guard = lock.lock().await;
        self.clear_pending_permissions(id, None, "agent closed")
            .await;
        if let Some(session) = self.inner.sessions.lock().await.remove(id) {
            match tokio::time::timeout(STOP_TASK_DEADLINE, session.close()).await {
                Ok(result) => result?,
                Err(_) => {
                    eprintln!("warning: session close timed out for agent {id}; abandoning");
                }
            }
        }
        self.prune_retired_clients().await;
        {
            let mut machines = self.inner.machines.lock().await;
            if let Some(m) = machines.get_mut(id) {
                let _ = m.transition_to(AgentStatus::Closed);
            }
        }
        self.set_status(id, AgentStatus::Closed, None).await
    }

    /// autoArchive hook: when the record opted in and is not yet
    /// archived, archive it after its first terminal turn. An
    /// isolated (worktree / agents-owned) workspace is archived too
    /// once no other active agent references it. Returns whether
    /// the agent was archived.
    async fn maybe_auto_archive(&self, id: &str) -> AutoArchive {
        let (opted_in, workspace_id) = {
            let owned_id = id.to_string();
            self.registry_read(move |registry| match registry.get(&owned_id) {
                Some(r) => (
                    r.auto_archive == Some(true) && r.archived_at.is_none(),
                    r.workspace_id.clone(),
                ),
                None => (false, None),
            })
            .await
        };
        // Caller (`run_agent`) already holds the operation lock;
        // the workspace archive itself is deferred to the caller
        // after that lock drops (see `AutoArchive`).
        if !opted_in {
            return AutoArchive::NotArchived;
        }
        let cascade = self.archive_cascade_snapshot().await;
        if self
            .archive_agent_locked(id, &mut [id.to_string()].into_iter().collect(), &cascade)
            .await
            .is_err()
        {
            return AutoArchive::NotArchived;
        }
        if let Some(workspace_id) = workspace_id {
            let still_referenced = {
                let owned_id = id.to_string();
                let owned_workspace = workspace_id.clone();
                self.registry_read(move |registry| {
                    registry.list(true, true).iter().any(|r| {
                        r.id != owned_id
                            && r.archived_at.is_none()
                            && r.workspace_id.as_deref() == Some(owned_workspace.as_str())
                    })
                })
                .await
            };
            if !still_referenced {
                let isolated = self
                    .list_workspaces(true)
                    .await
                    .into_iter()
                    .find(|w| w.workspace_id == workspace_id)
                    .map(|w| {
                        w.is_agents_owned_worktree
                            || matches!(w.kind, crate::workspace::WorkspaceKind::Worktree)
                    })
                    .unwrap_or(false);
                if isolated {
                    return AutoArchive::Archived(Some(workspace_id));
                }
            }
        }
        AutoArchive::Archived(None)
    }

    /// Archive (soft delete) an agent, cascading to managed children.
    /// Cross-workspace / open-tab children detach instead of archiving.
    /// Serialized against turn/switch dispatch for the same agent
    /// by the operation lock (a running turn is interrupted first).
    pub async fn archive_agent(&self, id: &str) -> Result<AgentRecord> {
        let cascade = self.archive_cascade_snapshot().await;
        let mut visiting = std::collections::HashSet::new();
        self.archive_agent_visiting(id, &mut visiting, &cascade)
            .await
    }

    /// Build the cascade snapshot in one registry read.
    async fn archive_cascade_snapshot(&self) -> ArchiveCascade {
        self.registry_read(move |registry| ArchiveCascade {
            children: registry
                .children_map()
                .into_iter()
                .map(|(parent, children)| {
                    (
                        parent,
                        children
                            .iter()
                            .map(|c| {
                                (
                                    c.id.clone(),
                                    c.workspace_id.clone(),
                                    agents_tools::agent_labels::has_open_agent_tab_label_map(
                                        &c.labels,
                                    ),
                                )
                            })
                            .collect(),
                    )
                })
                .collect(),
            workspaces: registry
                .list(true, true)
                .iter()
                .map(|r| (r.id.clone(), r.workspace_id.clone()))
                .collect(),
        })
        .await
    }

    async fn archive_agent_visiting(
        &self,
        id: &str,
        visiting: &mut std::collections::HashSet<String>,
        cascade: &ArchiveCascade,
    ) -> Result<AgentRecord> {
        self.require_started()?;
        self.require_writable("archive_agent")?;
        // Parent-label cycle (corrupt/foreign labels): refuse
        // re-entry instead of deadlocking on our own op lock.
        if !visiting.insert(id.to_string()) {
            return Err(AgentsError::InvalidConfig(format!(
                "agent parent cycle detected at '{id}'"
            )));
        }
        self.interrupt_if_running(id).await;
        let lock = self.agent_op_lock(id).await;
        let _guard = lock.lock().await;
        self.archive_agent_locked(id, visiting, cascade).await
    }

    /// Archive body; caller holds the agent's operation lock.
    /// Children archive through the public path (their own locks).
    async fn archive_agent_locked(
        &self,
        id: &str,
        visiting: &mut std::collections::HashSet<String>,
        cascade: &ArchiveCascade,
    ) -> Result<AgentRecord> {
        self.require_started()?;
        let workspace_id = cascade
            .workspaces
            .get(id)
            .cloned()
            .ok_or_else(|| AgentsError::AgentNotFound(id.to_string()))?;
        let children = cascade.children.get(id).cloned().unwrap_or_default();
        for (child_id, child_ws, open_tab) in children {
            if open_tab || child_ws != workspace_id {
                self.detach_agent(&child_id).await?;
            } else {
                let _ = Box::pin(self.archive_agent_visiting(&child_id, visiting, cascade)).await;
            }
        }
        if let Some(session) = self.inner.sessions.lock().await.remove(id) {
            let _ = session.close().await;
        }
        self.clear_pending_permissions(id, None, "agent archived")
            .await;
        {
            let mut machines = self.inner.machines.lock().await;
            if let Some(m) = machines.get_mut(id) {
                m.normalize_for_archive();
                m.status = AgentStatus::Closed;
            }
        }
        // The tokio write guard stays held across the queue
        // clear below, as before; the mutate + save (and the
        // AgentState publish, previously under the guard) run
        // on the blocking pool.
        let guard = self.inner.registry_order.write().await;
        let owned_id = id.to_string();
        let bus = self.inner.bus.clone();
        let snapshot = Self::registry_blocking_on(
            self.inner.registry.clone(),
            move |registry| -> Result<AgentRecord> {
                let record = registry
                    .get_mut(&owned_id)
                    .ok_or_else(|| AgentsError::AgentNotFound(owned_id.clone()))?;
                record.archived_at = Some(Utc::now());
                record.last_status = AgentStatus::Closed;
                record.touch();
                let snapshot = record.clone();
                registry.save(&snapshot)?;
                bus.publish(CoreEvent::AgentState { agent_id: owned_id });
                Ok(snapshot)
            },
        )
        .await?;
        // Archiving clears the agent's message queue.
        self.inner.queues.lock().await.remove(id);
        self.persist_queue_logged(id).await;
        self.publish_queue_changed(id);
        drop(guard);
        // Native archive hook, best-effort and after the record
        // is durably archived: only when the record carries a
        // persistence handle and its provider client is still
        // registered. A hook failure is logged, never fatal —
        // the core record is the authoritative archive state,
        // and re-archiving retries the (idempotent) hook. This
        // mirrors the workspace-restore unarchive hook.
        if let Some(handle) = &snapshot.persistence {
            if let Some(client) = self.inner.providers.read().await.get(&snapshot.provider) {
                if let Err(e) = client.archive_native_session(handle).await {
                    eprintln!("archive: native archive hook for {id} failed: {e}");
                }
            }
        }
        Ok(snapshot)
    }

    /// Detach a subagent: remove the parent and open-tab labels. The agent
    /// keeps its cwd/workspace and behaves like a root agent.
    pub async fn detach_agent(&self, id: &str) -> Result<()> {
        self.require_writable("detach_agent")?;
        let owned_id = id.to_string();
        let bus = self.inner.bus.clone();
        self.registry_blocking(move |registry| {
            let record = registry
                .get_mut(&owned_id)
                .ok_or_else(|| AgentsError::AgentNotFound(owned_id.clone()))?;
            label_remove_both(&mut record.labels, "parent-agent-id");
            record
                .labels
                .remove(agents_tools::agent_labels::LEGACY_PARENT_AGENT_ID_LABEL);
            record
                .labels
                .retain(|k, _| !agents_tools::agent_labels::is_open_agent_tab_label(k));
            record.touch();
            let snapshot = record.clone();
            registry.save(&snapshot)?;
            bus.publish(CoreEvent::AgentState { agent_id: owned_id });
            Ok(())
        })
        .await
    }

    /// Delete an agent entirely (record + timeline + queue +
    /// per-agent residue: prompt receipts, rewind intent,
    /// session-client and idle-collection entries).
    ///
    /// Order: the registry record goes first, under the op
    /// lock. If removal refuses (another process changed the
    /// record, IO error), nothing else has been destroyed and
    /// the agent is intact. Only then are session, queue, and
    /// timeline torn down; a failure or crash there leaves
    /// orphaned timeline/queue rows for a gone agent, never a
    /// hollow record whose history was deleted under it.
    pub async fn delete_agent(&self, id: &str) -> Result<AgentRecord> {
        self.require_started()?;
        self.require_writable("delete_agent")?;
        self.interrupt_if_running(id).await;
        let lock = self.agent_op_lock(id).await;
        let _guard = lock.lock().await;
        let record = {
            let owned_id = id.to_string();
            self.registry_blocking(move |registry| registry.remove(&owned_id))
                .await?
        };
        if let Some(session) = self.inner.sessions.lock().await.remove(id) {
            let _ = session.close().await;
        }
        // Per-agent residue goes with the agent (ids are never
        // reused): the session's client instance (else it keeps
        // a retired client alive), the idle-collection deferral,
        // any journaled rewind intent, and the agent-scoped
        // prompt receipts + their in-process claims. Daemon-wide
        // creation receipts stay: deleting the agent must not
        // make its creation key reusable.
        self.inner.session_clients.lock().await.remove(id);
        self.inner.session_fingerprints.lock().await.remove(id);
        self.inner.idle_collect_not_before.lock().await.remove(id);
        self.clear_rewind_intent_async(id).await;
        self.inner
            .receipt_claims
            .lock()
            .expect("receipt claims lock poisoned")
            .retain(|(_, scope_id, _)| scope_id != id);
        #[cfg(feature = "sqlite")]
        {
            let id_owned = id.to_string();
            if let Some(Err(e)) = self
                .sqlite_blocking(move |sqlite| {
                    sqlite.delete_receipt_scope(PROMPT_RECEIPT_NAMESPACE, &id_owned)?;
                    // A leftover fork journal scoped to this id
                    // (its post-insert delete failed) is residue
                    // too; without this it waits for a primary
                    // restart to notice the record is gone.
                    sqlite.delete_receipt_scope(FORK_JOURNAL_NAMESPACE, &id_owned)
                })
                .await
            {
                eprintln!("warning: prompt receipt cleanup for agent {id} failed: {e}");
            }
        }
        // Before `AgentRemoved`: subscribers drop the pending
        // prompts, and the entry does not leak for a gone id.
        self.clear_pending_permissions(id, None, "agent deleted")
            .await;
        self.inner.machines.lock().await.remove(id);
        self.inner.queues.lock().await.remove(id);
        self.persist_queue_logged(id).await;
        self.inner
            .queue_persisted_fingerprints
            .lock()
            .unwrap()
            .remove(id);
        self.publish_queue_changed(id);
        // Timeline teardown under the per-agent timeline lock:
        // an append in flight either lands before the remove
        // (and is cleared with the rest) or waits and appends
        // to the gone agent afterwards, exactly as a fresh
        // append after delete always could.
        let timeline_lock = self.timeline_lock(id).await;
        let timeline_guard = timeline_lock.lock().await;
        self.inner.projections.lock().await.remove(id);
        #[cfg(feature = "sqlite")]
        {
            let id_owned = id.to_string();
            let _ = self
                .sqlite_blocking(move |sqlite| sqlite.delete_timeline(&id_owned))
                .await;
        }
        let _ = self.inner.timelines.clear(id);
        drop(timeline_guard);
        self.inner.bus.publish(CoreEvent::AgentRemoved {
            agent_id: id.to_string(),
        });
        // The id is gone for good (uuid ids are never reused):
        // prune its queue-version entry instead of leaking one
        // per deleted agent. The global version counter keeps a
        // stray later publish from re-issuing its old cursor.
        self.inner.queue_versions.lock().unwrap().remove(id);
        Ok(record)
    }

    /// Set the agent's mode (live session when attached).
    /// Unknown agent is `AgentNotFound` before any provider call.
    /// When the mode catalog is known (live session modes, else a
    /// successfully fetched provider catalog with modes), a mode
    /// outside it is refused instead of persisted as fiction.
    pub async fn set_mode(&self, id: &str, mode_id: &str) -> Result<()> {
        self.require_writable("set_mode")?;
        if mode_id.trim().is_empty() {
            return Err(AgentsError::InvalidConfig(
                "modeId must not be empty".into(),
            ));
        }
        let provider = {
            let owned_id = id.to_string();
            self.registry_read(move |registry| registry.get(&owned_id).map(|r| r.provider.clone()))
                .await
                .ok_or_else(|| AgentsError::AgentNotFound(id.to_string()))?
        };
        let session = self.inner.sessions.lock().await.get(id).cloned();
        let known_modes: Vec<String> = match &session {
            Some(session) => session
                .get_available_modes()
                .await
                .map(|modes| modes.into_iter().map(|m| m.id).collect())
                .unwrap_or_default(),
            None => {
                let client = self.inner.providers.read().await.get(&provider);
                match client {
                    Some(client) => client
                        .fetch_catalog()
                        .await
                        .map(|c| c.modes.into_iter().map(|m| m.id).collect())
                        .unwrap_or_default(),
                    None => Vec::new(),
                }
            }
        };
        if !known_modes.is_empty() && !known_modes.iter().any(|m| m == mode_id) {
            return Err(AgentsError::InvalidConfig(format!(
                "unknown mode '{mode_id}' for provider '{provider}' (known: {})",
                known_modes.join(", ")
            )));
        }
        if let Some(session) = session {
            session.set_mode(mode_id).await?;
        }
        let owned_id = id.to_string();
        let owned_mode = mode_id.to_string();
        self.registry_blocking(move |registry| {
            let record = registry
                .get_mut(&owned_id)
                .ok_or_else(|| AgentsError::AgentNotFound(owned_id.clone()))?;
            record.last_mode_id = Some(owned_mode.clone());
            record.config.get_or_insert_with(Default::default).mode_id = Some(owned_mode.clone());
            if let Some(info) = &mut record.runtime_info {
                info.mode_id = Some(owned_mode);
            }
            record.touch();
            let snapshot = record.clone();
            registry.save(&snapshot)
        })
        .await
    }

    /// Set the agent's model (live session when attached) and
    /// persist it in `record.config.model` so a restart resumes
    /// with the chosen model. Unknown agent is `AgentNotFound`
    /// (never a silent success); `None` clears the override.
    pub async fn set_model(&self, id: &str, model_id: Option<&str>) -> Result<()> {
        self.require_writable("set_model")?;
        if let Some(model) = model_id {
            if model.trim().is_empty() {
                return Err(AgentsError::InvalidConfig(
                    "modelId must not be empty".into(),
                ));
            }
        }
        {
            let owned_id = id.to_string();
            if self
                .registry_read(move |registry| registry.get(&owned_id).is_none())
                .await
            {
                return Err(AgentsError::AgentNotFound(id.to_string()));
            }
        }
        if let Some(session) = self.inner.sessions.lock().await.get(id).cloned() {
            session.set_model(model_id).await?;
        }
        let owned_id = id.to_string();
        let owned_model = model_id.map(str::to_string);
        self.registry_blocking(move |registry| {
            let record = registry
                .get_mut(&owned_id)
                .ok_or_else(|| AgentsError::AgentNotFound(owned_id.clone()))?;
            record.config.get_or_insert_with(Default::default).model = owned_model.clone();
            if let Some(info) = &mut record.runtime_info {
                info.model = owned_model;
            }
            record.touch();
            let snapshot = record.clone();
            registry.save(&snapshot)
        })
        .await
    }

    /// Mint the forked agent's id and journal the fork intent
    /// under it ([`FORK_JOURNAL_NAMESPACE`], scope = forked id,
    /// key = source id) before the provider fork and the
    /// timeline copy. The copy publishes rows under an id no
    /// record owns yet; without the journal a crash mid-copy
    /// orphans those rows where nothing can find them. A claim
    /// error aborts the fork before anything is copied — the
    /// strict copy appends would hit the same store — instead
    /// of proceeding unjournaled. Only the JSONL fallback (no
    /// store open in this process, so no journal exists to
    /// claim in) forks unjournaled, as it did before.
    async fn claim_fork_journal(&self, source_id: &str) -> Result<String> {
        #[cfg(feature = "sqlite")]
        {
            use agents_store::ReceiptClaim;
            // An `Existing` row means the minted id already has
            // a journal (id collision with a crashed fork):
            // mint another instead of adopting its journal,
            // whose cleanup would then delete this fork's
            // timeline at the next primary start.
            for _ in 0..8 {
                let forked_id = new_agent_id();
                let hash = creation_request_hash(&[FORK_JOURNAL_NAMESPACE, source_id]);
                let now = Utc::now().to_rfc3339();
                let (scope, key) = (forked_id.clone(), source_id.to_string());
                let Some(claim) = self
                    .sqlite_blocking(move |sqlite| {
                        sqlite.claim_receipt(
                            FORK_JOURNAL_NAMESPACE,
                            &scope,
                            &key,
                            &hash,
                            None,
                            &now,
                        )
                    })
                    .await
                else {
                    return Ok(forked_id);
                };
                match claim? {
                    ReceiptClaim::Claimed(_) => return Ok(forked_id),
                    ReceiptClaim::Existing(_) => continue,
                }
            }
            Err(AgentsError::storage(
                "could not mint a forked agent id without a fork journal collision",
            ))
        }
        #[cfg(not(feature = "sqlite"))]
        {
            let _ = source_id;
            Ok(new_agent_id())
        }
    }

    /// Delete a fork journal row, best-effort: a leftover is
    /// reconciled at the next primary start (record present:
    /// journal only; record absent: orphan timeline, then
    /// journal), so a failed delete never fails the fork.
    async fn clear_fork_journal(&self, forked_id: &str) {
        #[cfg(feature = "sqlite")]
        {
            let scope = forked_id.to_string();
            if let Some(Err(e)) = self
                .sqlite_blocking(move |sqlite| {
                    sqlite.delete_receipt_scope(FORK_JOURNAL_NAMESPACE, &scope)
                })
                .await
            {
                eprintln!(
                    "warning: fork journal cleanup for agent {forked_id} failed: {e}; \
                     journal kept for startup reconciliation"
                );
            }
        }
        #[cfg(not(feature = "sqlite"))]
        let _ = forked_id;
    }

    /// Startup reconciliation of journaled fork intents
    /// (primary only, before queue restore/resume — the same
    /// placement as `reconcile_rewind_intents`). A journal
    /// whose forked record exists is a fork that published and
    /// crashed before clearing its journal: delete the journal
    /// only. A journal with no record is a copy that never
    /// published: delete the orphan timeline, then the
    /// journal (a crash between the two redoes the timeline
    /// delete, which is a no-op on a gone scope).
    ///
    /// Primary only is load-bearing: journal-without-record is
    /// also exactly what an in-flight fork looks like, so a
    /// secondary starting beside the daemon must never run
    /// this — it would delete the timeline out from under a
    /// fork the primary is still copying. The residual race
    /// (a secondary mid-fork while the primary restarts) is
    /// the same one the rewind journal accepts; the registry
    /// refresh below at least keeps a fork that already
    /// inserted its record from reading as unpublished.
    async fn reconcile_fork_journals(&self) {
        #[cfg(feature = "sqlite")]
        {
            let Some(journals) = self
                .sqlite_blocking(|sqlite| sqlite.list_receipt_namespace(FORK_JOURNAL_NAMESPACE))
                .await
            else {
                return;
            };
            let journals = match journals {
                Ok(journals) => journals,
                Err(e) => {
                    eprintln!(
                        "warning: fork journals could not be listed: {e}; \
                         kept for next start"
                    );
                    return;
                }
            };
            if journals.is_empty() {
                return;
            }
            // Another process may have inserted a forked record
            // after this start loaded the registry (only its
            // journal delete was left). Refresh before deciding
            // any journal is unpublished; if the refresh fails,
            // record existence is unproven and every journal
            // stays for the next start.
            if let Err(e) = self
                .registry_blocking(|registry| registry.merge_from_disk(&HashSet::new()))
                .await
            {
                eprintln!(
                    "warning: registry refresh before fork journal reconciliation \
                     failed: {e}; journals kept for next start"
                );
                return;
            }
            for journal in journals {
                let forked_id = journal.scope_id;
                let owned_id = forked_id.clone();
                let has_record = self
                    .registry_read(move |registry| registry.get(&owned_id).is_some())
                    .await;
                if has_record {
                    self.clear_fork_journal(&forked_id).await;
                    continue;
                }
                let owned_id = forked_id.clone();
                match self
                    .sqlite_blocking(move |sqlite| sqlite.delete_timeline(&owned_id))
                    .await
                {
                    Some(Ok(())) => {}
                    Some(Err(e)) => {
                        eprintln!(
                            "warning: orphan fork timeline for agent {forked_id} \
                             could not be deleted: {e}; journal kept for next start"
                        );
                        continue;
                    }
                    None => return,
                }
                let _ = self.inner.timelines.clear(&forked_id);
                self.inner.projections.lock().await.remove(&forked_id);
                self.clear_fork_journal(&forked_id).await;
            }
        }
    }

    /// Fork an agent at its current context (docs/glossary.md,
    /// docs/timeline-sync.md): native provider fork only. The new
    /// agent copies provider/cwd/workspace/config and the timeline
    /// rows, carries the fork's persistence handle, and is *not*
    /// stamped as a subagent of the source. Providers without a
    /// native fork refuse typed (`ForkUnsupported`); handoff-seed
    /// fork is an owner design decision. A running source refuses
    /// rather than interrupting the parent turn.
    pub async fn fork_agent(&self, id: &str, title: Option<String>) -> Result<AgentRecord> {
        let generation = self.require_started_generation()?;
        self.require_writable("fork_agent")?;
        let record = {
            let owned_id = id.to_string();
            self.registry_read(move |registry| registry.get(&owned_id).cloned())
                .await
        }
        .ok_or_else(|| AgentsError::AgentNotFound(id.to_string()))?;
        if record.last_status == AgentStatus::Running {
            return Err(AgentsError::Other(format!(
                "agent '{id}' is running; fork after the turn settles"
            )));
        }
        let live = self.inner.sessions.lock().await.get(id).cloned();
        let supported = match &live {
            Some(session) => session.capabilities().supports_fork_current,
            None => self
                .inner
                .providers
                .read()
                .await
                .get(&record.provider)
                .map(|client| client.capabilities_snapshot().supports_fork_current)
                .ok_or_else(|| AgentsError::ProviderUnavailable(record.provider.clone()))?,
        };
        if supported == Some(false) {
            return Err(AgentsError::ForkUnsupported {
                provider: record.provider.clone(),
            });
        }
        let lock = self.agent_op_lock(id).await;
        let _guard = lock.lock().await;
        let session = self.ensure_session(id, generation).await?;
        if session.capabilities().supports_fork_current != Some(true) {
            return Err(AgentsError::ForkUnsupported {
                provider: record.provider.clone(),
            });
        }
        // Page the first chunk before forking the provider
        // session: an unreadable timeline fails here instead
        // of orphaning a forked provider conversation. The
        // rest of the history streams by cursor during the
        // copy below (the source op lock held here keeps it
        // stable), so the whole history is never in memory.
        let (mut chunk, mut cursor) = self.fork_source_chunk(id, ForkSourceCursor::Start).await?;
        // Journal the forked id before the provider fork and
        // the timeline copy: a crash after this point leaves a
        // journal naming the unpublished timeline scope, which
        // primary startup reconciliation deletes instead of
        // orphaning the copied rows.
        let forked_id = self.claim_fork_journal(id).await?;
        let handle = match session.fork_current().await {
            Ok(handle) => handle,
            Err(e) => {
                self.clear_fork_journal(&forked_id).await;
                return Err(e);
            }
        };
        let mut forked = AgentRecord::new(
            forked_id.clone(),
            record.provider.clone(),
            record.cwd.clone(),
        );
        forked.workspace_id = record.workspace_id.clone();
        forked.title = title.or_else(|| record.title.clone());
        forked.last_mode_id = record.last_mode_id.clone();
        forked.background = record.background;
        forked.config = record.config.clone();
        forked.persistence = Some(handle);
        // Publish last: copy the timeline under the new id BEFORE
        // the record exists, chunk by chunk with strict
        // appends. A crash or a failed chunk (source page or
        // destination append) then leaves only journaled
        // orphan timeline rows for an unknown id (reconciled
        // at the next primary start, or discarded below),
        // never a visible forked agent whose history is
        // silently partial.
        let copy = async {
            loop {
                if !chunk.is_empty() {
                    self.append_timeline_items_inner(&forked.id, chunk).await?;
                }
                if matches!(cursor, ForkSourceCursor::Done) {
                    break;
                }
                (chunk, cursor) = self.fork_source_chunk(id, cursor).await?;
            }
            Ok::<(), AgentsError>(())
        }
        .await;
        if let Err(e) = copy {
            // Timeline first, journal second: a crash between
            // them leaves journal-without-record, which startup
            // reconciliation finishes.
            self.discard_timeline(&forked.id).await;
            self.clear_fork_journal(&forked.id).await;
            return Err(e);
        }
        let forked = match self
            .registry_blocking(move |registry| registry.insert(forked))
            .await
        {
            Ok(forked) => forked,
            Err(e) => {
                self.discard_timeline(&forked_id).await;
                self.clear_fork_journal(&forked_id).await;
                return Err(e);
            }
        };
        // Published: the journal has done its job. A crash
        // before this delete leaves journal-with-record, which
        // startup reconciliation clears without touching the
        // timeline.
        self.clear_fork_journal(&forked.id).await;
        self.inner.bus.publish(CoreEvent::AgentState {
            agent_id: forked.id.clone(),
        });
        Ok(forked)
    }

    /// Rewind the conversation to just before the user message
    /// `message_id`: that row and everything after it leave the
    /// timeline, and the provider conversation is cut at the same
    /// point. Returns the number of timeline rows retired.
    ///
    /// Order matters. The capability gate comes first
    /// (`supportsRewindConversation` must be `true` on the live
    /// session, else the client): providers without a wired
    /// rewind refuse with [`AgentsError::RewindUnsupported`]
    /// instead of retiring rows the provider still holds. An
    /// unknown (or non-user) `message_id` is
    /// [`AgentsError::RewindMessageNotFound`], never a silent
    /// zero. A running turn is interrupted before the cut and a
    /// rejected interrupt blocks the rewind (the provider may
    /// still own the turn). The provider rewind runs BEFORE the
    /// rows retire, so a provider failure leaves the timeline
    /// untouched; the returned persistence handle (Pi forks into
    /// a new session) replaces the record's before retiring.
    /// Children spawned at/after the cut retire with it when
    /// their ids are known. A rewind is not a Stop: the queue is
    /// left as it was found (the interrupt's hold is undone
    /// unless the queue was already held).
    pub async fn rewind_agent(&self, id: &str, message_id: &str) -> Result<usize> {
        let generation = self.require_started_generation()?;
        self.require_writable("rewind_agent")?;
        let record = {
            let owned_id = id.to_string();
            self.registry_read(move |registry| registry.get(&owned_id).cloned())
                .await
        }
        .ok_or_else(|| AgentsError::AgentNotFound(id.to_string()))?;
        // Capability gate, before touching the turn or the rows.
        let live = self.inner.sessions.lock().await.get(id).cloned();
        let supported = match &live {
            Some(session) => session.capabilities().supports_rewind_conversation,
            None => self
                .inner
                .providers
                .read()
                .await
                .get(&record.provider)
                .map(|client| client.capabilities_snapshot().supports_rewind_conversation)
                .ok_or_else(|| AgentsError::ProviderUnavailable(record.provider.clone()))?,
        };
        if supported != Some(true) {
            return Err(AgentsError::RewindUnsupported {
                provider: record.provider.clone(),
            });
        }
        // Unknown target fails before interrupting anything.
        // Targeted cut resolution only — no timeline load.
        self.resolve_rewind_cut(id, message_id, false).await?;
        let held_before = self
            .inner
            .queues
            .lock()
            .await
            .get(id)
            .map(|q| q.is_held())
            .unwrap_or(false);
        if record.last_status == AgentStatus::Running {
            // Rejected interrupt blocks: propagate, cut nothing.
            self.interrupt_agent(id).await?;
        }
        let result = self.rewind_agent_locked(id, message_id, generation).await;
        if !held_before {
            if let Some(q) = self.inner.queues.lock().await.get_mut(id) {
                q.reopen();
            }
            self.persist_queue_logged(id).await;
            self.publish_queue_changed(id);
        }
        result
    }

    /// The cut for `message_id` over an in-memory row slice:
    /// row position plus the provider target (exact user text
    /// and ordinal among user messages). Only user rows are
    /// rewind points — providers fork before a user message,
    /// so an assistant row cannot be cut at. Test oracle for
    /// the targeted resolution below.
    #[cfg(test)]
    fn rewind_cut(rows: &[TimelineItem], message_id: &str) -> Result<(usize, RewindTarget)> {
        let mut ordinal = 0usize;
        for (pos, row) in rows.iter().enumerate() {
            if let TimelineKind::UserMessage {
                message_id: m,
                text,
            } = &row.kind
            {
                if m == message_id {
                    return Ok((
                        pos,
                        RewindTarget {
                            message_id: message_id.to_string(),
                            text: text.clone(),
                            ordinal: Some(ordinal),
                        },
                    ));
                }
                ordinal += 1;
            }
        }
        Err(AgentsError::RewindMessageNotFound {
            message_id: message_id.to_string(),
        })
    }

    /// Resolve the rewind cut for `message_id` without
    /// loading the timeline. SQLite: one indexed candidate
    /// query plus ordinal/removed counts (see
    /// `SqliteTimeline::rewind_cut`). JSONL fallback: a
    /// streaming head scan merged with the mirror, plus —
    /// when `want_tail` — the bounded tail window before the
    /// cut the mirror rebuild needs. Unknown or non-user ids
    /// answer [`AgentsError::RewindMessageNotFound`]; the
    /// first duplicate wins on both paths.
    async fn resolve_rewind_cut(
        &self,
        id: &str,
        message_id: &str,
        want_tail: bool,
    ) -> Result<ResolvedRewindCut> {
        #[cfg(feature = "sqlite")]
        {
            let (id_owned, message_owned) = (id.to_string(), message_id.to_string());
            if let Some(cut) = self
                .sqlite_blocking(move |sqlite| sqlite.rewind_cut(&id_owned, &message_owned))
                .await
            {
                // A query failure is not an empty timeline:
                // swallowing it fabricated not-found cuts.
                let cut = cut?.ok_or_else(|| AgentsError::RewindMessageNotFound {
                    message_id: message_id.to_string(),
                })?;
                return Ok(ResolvedRewindCut {
                    cut_seq: cut.cut_seq,
                    cut_at: cut.cut_at,
                    target: RewindTarget {
                        message_id: message_id.to_string(),
                        text: cut.text,
                        ordinal: Some(cut.ordinal),
                    },
                    removed: cut.removed,
                    jsonl_tail: None,
                });
            }
        }
        let mirror = self.timeline_snapshot(id).await;
        let tail_cap = if want_tail {
            crate::timeline::MAX_MIRROR_ROWS
        } else {
            0
        };
        let store = self.inner.timelines.clone();
        let (id_owned, message_owned, mirror_scan) =
            (id.to_string(), message_id.to_string(), mirror.clone());
        let scan = tokio::task::spawn_blocking(move || {
            store.scan_rewind(&id_owned, &message_owned, &mirror_scan, tail_cap)
        })
        .await
        .expect("jsonl rewind scan task panicked");
        let scan = match scan {
            Ok(Some(scan)) => scan,
            Ok(None) => {
                return Err(AgentsError::RewindMessageNotFound {
                    message_id: message_id.to_string(),
                })
            }
            Err(e) => {
                // Same fallback as the merged JSONL loads: a
                // corrupt file serves the mirror alone instead
                // of failing the whole operation.
                eprintln!(
                    "warning: JSONL timeline for agent {id} could not be scanned: {e}; \
                     resolving the rewind cut from the in-memory mirror only"
                );
                return Self::resolve_cut_from_rows(&mirror, message_id, tail_cap);
            }
        };
        // Target row: the mirror wins a shared seq, else the
        // on-disk window's row at the cut.
        let target_row = mirror
            .iter()
            .find(|row| row.seq == scan.cut_seq)
            .cloned()
            .or_else(|| {
                scan.disk_rows
                    .iter()
                    .find(|row| row.seq == scan.cut_seq)
                    .cloned()
            })
            .ok_or_else(|| {
                AgentsError::storage(format!(
                    "rewind cut seq {} for agent {id} has no target row",
                    scan.cut_seq
                ))
            })?;
        let TimelineKind::UserMessage { text, .. } = &target_row.kind else {
            return Err(AgentsError::storage(format!(
                "rewind cut seq {} for agent {id} is not a user message",
                scan.cut_seq
            )));
        };
        // Mirror tail before the cut: disk window merged with
        // mirror rows (mirror wins), trimmed to the cap.
        let mut by_seq: std::collections::BTreeMap<u64, TimelineItem> =
            std::collections::BTreeMap::new();
        for row in scan.disk_rows {
            if row.seq < scan.cut_seq {
                by_seq.insert(row.seq, row);
            }
        }
        for row in mirror {
            if row.seq < scan.cut_seq {
                by_seq.insert(row.seq, row);
            }
        }
        let skip = by_seq.len().saturating_sub(tail_cap);
        let tail: Vec<TimelineItem> = by_seq.into_values().skip(skip).collect();
        Ok(ResolvedRewindCut {
            cut_seq: scan.cut_seq,
            cut_at: target_row.timestamp,
            target: RewindTarget {
                message_id: message_id.to_string(),
                text: text.clone(),
                ordinal: Some(scan.ordinal),
            },
            removed: scan.removed,
            jsonl_tail: Some(JsonlRetireTail {
                tail,
                floor: scan.max_seq.unwrap_or(scan.cut_seq),
            }),
        })
    }

    /// Cut resolution over an in-memory row slice (the mirror
    /// alone, when the JSONL file cannot be scanned): same
    /// first-duplicate / ordinal / removed semantics as the
    /// targeted paths.
    fn resolve_cut_from_rows(
        rows: &[TimelineItem],
        message_id: &str,
        tail_cap: usize,
    ) -> Result<ResolvedRewindCut> {
        let mut sorted: Vec<TimelineItem> = rows.to_vec();
        sorted.sort_by_key(|row| row.seq);
        let mut ordinal = 0usize;
        for (pos, row) in sorted.iter().enumerate() {
            if let TimelineKind::UserMessage {
                message_id: m,
                text,
            } = &row.kind
            {
                if m == message_id {
                    let kept = &sorted[..pos];
                    let skip = kept.len().saturating_sub(tail_cap);
                    return Ok(ResolvedRewindCut {
                        cut_seq: row.seq,
                        cut_at: row.timestamp,
                        target: RewindTarget {
                            message_id: message_id.to_string(),
                            text: text.clone(),
                            ordinal: Some(ordinal),
                        },
                        removed: sorted.len() - pos,
                        jsonl_tail: Some(JsonlRetireTail {
                            tail: kept[skip..].to_vec(),
                            floor: sorted.iter().map(|r| r.seq).max().unwrap_or(row.seq),
                        }),
                    });
                }
                ordinal += 1;
            }
        }
        Err(AgentsError::RewindMessageNotFound {
            message_id: message_id.to_string(),
        })
    }

    /// One chunk of authoritative active source rows for a
    /// fork copy, plus the cursor for the next chunk.
    /// SQLite when a store is open (it holds pre-restart
    /// history the mirror lacks), else the JSONL rows merged
    /// with the live mirror by seq, windowed by cursor. A
    /// SQLite load failure surfaces (swallowing it would
    /// fabricate a partial fork copy); the JSONL merged load
    /// keeps its logged mirror-only fallback, as the full
    /// load did.
    async fn fork_source_chunk(
        &self,
        id: &str,
        cursor: ForkSourceCursor,
    ) -> Result<(Vec<TimelineItem>, ForkSourceCursor)> {
        match cursor {
            ForkSourceCursor::Done => Ok((Vec::new(), ForkSourceCursor::Done)),
            ForkSourceCursor::Start => {
                #[cfg(feature = "sqlite")]
                {
                    let id_owned = id.to_string();
                    if let Some(page) = self
                        .sqlite_blocking(move |sqlite| {
                            sqlite.load_items_page_after(&id_owned, None, FORK_COPY_CHUNK_ROWS)
                        })
                        .await
                    {
                        let (rows, next) = page?;
                        let cursor = match next {
                            Some(seq_start) => ForkSourceCursor::Sqlite(seq_start),
                            None => ForkSourceCursor::Done,
                        };
                        return Ok((rows, cursor));
                    }
                }
                // No store open: JSONL fallback, first page
                // inclusive so no row the full load included
                // is skipped.
                let (rows, _, _) = self
                    .merged_jsonl_window(
                        id,
                        crate::timeline::TimelineWindow::AtOrAfter {
                            seq: 0,
                            limit: FORK_COPY_CHUNK_ROWS,
                        },
                    )
                    .await;
                Ok(Self::fork_jsonl_chunk(rows))
            }
            #[cfg(feature = "sqlite")]
            ForkSourceCursor::Sqlite(after_seq_start) => {
                let id_owned = id.to_string();
                let page = self
                    .sqlite_blocking(move |sqlite| {
                        sqlite.load_items_page_after(
                            &id_owned,
                            Some(after_seq_start),
                            FORK_COPY_CHUNK_ROWS,
                        )
                    })
                    .await
                    .ok_or_else(|| {
                        AgentsError::storage("sqlite timeline store unavailable during fork copy")
                    })?;
                let (rows, next) = page?;
                let cursor = match next {
                    Some(seq_start) => ForkSourceCursor::Sqlite(seq_start),
                    None => ForkSourceCursor::Done,
                };
                Ok((rows, cursor))
            }
            ForkSourceCursor::Jsonl(after_seq) => {
                let (rows, _, _) = self
                    .merged_jsonl_window(
                        id,
                        crate::timeline::TimelineWindow::After {
                            seq: after_seq,
                            limit: FORK_COPY_CHUNK_ROWS,
                        },
                    )
                    .await;
                Ok(Self::fork_jsonl_chunk(rows))
            }
        }
    }

    /// Next cursor after a JSONL fork chunk: a short page
    /// exhausts the merged history, a full page continues
    /// after its last seq.
    fn fork_jsonl_chunk(rows: Vec<TimelineItem>) -> (Vec<TimelineItem>, ForkSourceCursor) {
        let cursor = if rows.len() < FORK_COPY_CHUNK_ROWS {
            ForkSourceCursor::Done
        } else {
            ForkSourceCursor::Jsonl(rows.last().expect("full chunk is non-empty").seq)
        };
        (rows, cursor)
    }

    /// Authoritative active rows, full load: SQLite when
    /// present, else JSONL merged with the mirror. Kept as
    /// the tests' oracle; the fork copy pages by cursor
    /// ([`Self::fork_source_chunk`]) and rewind resolves its
    /// cut targeted (see [`Self::resolve_rewind_cut`]).
    #[cfg(test)]
    async fn fork_timeline_rows(&self, id: &str) -> Result<Vec<TimelineItem>> {
        #[cfg(feature = "sqlite")]
        {
            let id_owned = id.to_string();
            if let Some(loaded) = self
                .sqlite_blocking(move |sqlite| sqlite.load_items(&id_owned))
                .await
            {
                // A load failure is not an empty timeline:
                // swallowing it fabricated partial fork copies.
                return loaded;
            }
        }
        Ok(self.merged_jsonl_rows(id).await)
    }

    // -- rewind intent journal --------------------------------------
    //
    // Provider rewind and timeline retirement are two writes in
    // two systems. Without a journal, a crash after the new
    // persistence handle was saved but before rows retired left
    // resume on the cut conversation with the full timeline
    // still showing (and rewind ordinals off by the retired
    // rows). The intent is journaled before the provider call
    // (`prepared`) and again with the returned handle before the
    // record/rows move (`provider_done`); startup (and the next
    // rewind for the agent) reconciles: `prepared` is discarded
    // — rewind is fork-style, the old handle stays valid until
    // the new one is adopted (see `AgentSession::
    // rewind_conversation`) — and `provider_done` is completed
    // (adopt handle, retire rows) before anything resumes.

    fn rewind_intent_path(&self, agent_id: &str) -> Option<PathBuf> {
        // Agent ids are generated `[a-z0-9-]`; refuse anything
        // else rather than letting an id escape the directory.
        if agent_id.is_empty()
            || agent_id.len() > 128
            || !agent_id
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        {
            return None;
        }
        Some(
            self.home()
                .join("rewind-intents")
                .join(format!("{agent_id}.json")),
        )
    }

    fn rewind_intent_path_checked(&self, agent_id: &str) -> Result<PathBuf> {
        self.rewind_intent_path(agent_id).ok_or_else(|| {
            AgentsError::Other(format!("invalid agent id for rewind journal: {agent_id}"))
        })
    }

    /// Synchronous journal write (private-dir ensure + atomic
    /// write with fsync). Async callers use
    /// [`Self::write_rewind_intent_async`]; this stays for tests
    /// seeding a journaled intent.
    #[cfg(test)]
    fn write_rewind_intent(&self, intent: &RewindIntent) -> Result<()> {
        let path = self.rewind_intent_path_checked(&intent.agent_id)?;
        Self::write_rewind_intent_at(&path, intent)
    }

    fn write_rewind_intent_at(path: &Path, intent: &RewindIntent) -> Result<()> {
        if let Some(parent) = path.parent() {
            agents_fs::ensure_private_dir(parent)?;
        }
        write_json_atomic(path, intent)
    }

    /// Journal a rewind intent on the blocking pool: the
    /// private-dir ensure and the atomic write's fsyncs must
    /// not pin the async worker holding the per-agent op lock.
    /// Both call sites await this before the next step, so the
    /// ordering is unchanged: `prepared` is durable before the
    /// provider call, `provider_done` before the record/rows
    /// move.
    ///
    /// Cancellation caveat: dropping this future does not
    /// cancel the blocking write (`spawn_blocking` cannot be
    /// cancelled), so the write may still land after the
    /// caller has given up. Reconcile handles either phase
    /// landing that way: `prepared` is discarded and
    /// `provider_done` is completed before anything resumes.
    async fn write_rewind_intent_async(&self, intent: &RewindIntent) -> Result<()> {
        let path = self.rewind_intent_path_checked(&intent.agent_id)?;
        let intent = intent.clone();
        tokio::task::spawn_blocking(move || Self::write_rewind_intent_at(&path, &intent))
            .await
            .map_err(|e| AgentsError::Other(format!("rewind intent write task failed: {e}")))?
    }

    /// Clear a journaled rewind intent on the blocking pool
    /// (durable remove = unlink + directory fsync).
    async fn clear_rewind_intent_async(&self, agent_id: &str) {
        if let Some(path) = self.rewind_intent_path(agent_id) {
            let _ = tokio::task::spawn_blocking(move || {
                agents_fs::atomic_file::remove_file_durable(&path)
            })
            .await;
        }
    }

    /// Read a journaled rewind intent on the blocking pool
    /// (capped file read + parse).
    async fn read_rewind_intent_async(&self, agent_id: &str) -> Option<RewindIntent> {
        let path = self.rewind_intent_path(agent_id)?;
        tokio::task::spawn_blocking(move || Self::read_rewind_intent_at(&path))
            .await
            .ok()
            .flatten()
    }

    #[cfg(test)]
    fn read_rewind_intent(&self, agent_id: &str) -> Option<RewindIntent> {
        Self::read_rewind_intent_at(&self.rewind_intent_path(agent_id)?)
    }

    fn read_rewind_intent_at(path: &Path) -> Option<RewindIntent> {
        let text = crate::read_to_string_capped(path, crate::MAX_STATE_FILE_BYTES).ok()?;
        match serde_json::from_str(&text) {
            Ok(intent) => Some(intent),
            Err(e) => {
                eprintln!("warning: unreadable rewind intent {}: {e}", path.display());
                None
            }
        }
    }

    /// Complete or discard one agent's journaled rewind intent.
    /// `Ok(true)` when a `provider_done` intent was completed
    /// (rows retired); errors keep the journal for the next try.
    async fn reconcile_rewind_intent(&self, agent_id: &str) -> Result<bool> {
        let Some(intent) = self.read_rewind_intent_async(agent_id).await else {
            return Ok(false);
        };
        if intent.phase != "provider_done" {
            self.clear_rewind_intent_async(agent_id).await;
            return Ok(false);
        }
        if let Some(handle) = &intent.handle {
            let owned_id = agent_id.to_string();
            let owned_handle = handle.clone();
            self.registry_blocking(move |registry| -> Result<()> {
                if let Some(record) = registry.get_mut(&owned_id) {
                    if record.persistence.as_ref().map(|h| &h.session_id)
                        != Some(&owned_handle.session_id)
                    {
                        if let Some(info) = record.runtime_info.as_mut() {
                            info.session_id = Some(owned_handle.session_id.clone());
                        }
                        record.persistence = Some(owned_handle);
                        record.touch();
                        let snapshot = record.clone();
                        registry.save(&snapshot)?;
                    }
                }
                Ok(())
            })
            .await?;
        }
        // Anything left to retire? An EXISTS check on SQLite,
        // a one-row window on the JSONL fallback — never a
        // full timeline load.
        #[allow(unused_mut)] // assigned only on the sqlite path
        let mut anything_left: Option<bool> = None;
        #[cfg(feature = "sqlite")]
        {
            let owned_id = agent_id.to_string();
            let cut_seq = intent.cut_seq;
            if let Some(exists) = self
                .sqlite_blocking(move |sqlite| sqlite.has_active_from(&owned_id, cut_seq))
                .await
            {
                anything_left = Some(exists?);
            }
        }
        let anything_left = match anything_left {
            Some(exists) => exists,
            None => {
                let (rows, _, _) = self
                    .merged_jsonl_window(
                        agent_id,
                        crate::timeline::TimelineWindow::After {
                            seq: intent.cut_seq.saturating_sub(1),
                            limit: 1,
                        },
                    )
                    .await;
                !rows.is_empty()
            }
        };
        if anything_left {
            let retirement_seq = self
                .retire_rows_from(agent_id, intent.cut_seq, &intent.child_ids, None)
                .await?;
            self.inner.bus.publish(CoreEvent::TimelineRetirement {
                agent_id: agent_id.to_string(),
                retire_from_seq: intent.cut_seq,
                seq: retirement_seq,
            });
        }
        self.clear_rewind_intent_async(agent_id).await;
        Ok(true)
    }

    /// Startup reconciliation of every journaled rewind intent
    /// (primary only, before queue restore/resume).
    async fn reconcile_rewind_intents(&self) {
        // Directory scan on the blocking pool: startup must
        // not pin the worker holding the lifecycle lock on it.
        let dir = self.home().join("rewind-intents");
        let agent_ids = tokio::task::spawn_blocking(move || {
            let mut agent_ids = Vec::new();
            let Ok(entries) = std::fs::read_dir(&dir) else {
                return agent_ids;
            };
            for entry in entries.flatten() {
                // Exact UTF-8 name only: a lossy conversion
                // invents a replacement-char id, and `.json`
                // alone is the empty id — neither names an agent.
                let Ok(name) = entry.file_name().into_string() else {
                    continue;
                };
                if let Some(agent_id) = name.strip_suffix(".json").filter(|id| !id.is_empty()) {
                    agent_ids.push(agent_id.to_string());
                }
            }
            agent_ids
        })
        .await
        .unwrap_or_default();
        for agent_id in &agent_ids {
            if let Err(e) = self.reconcile_rewind_intent(agent_id).await {
                eprintln!(
                    "warning: rewind intent for agent {agent_id} could not be reconciled: {e}; \
                     journal kept for next start"
                );
            }
        }
    }

    /// Rewind under the per-agent operation lock (the interrupted
    /// turn has settled by the time the lock is ours): re-resolve
    /// the cut, rewind the provider, persist its new handle, then
    /// retire the rows and publish the retirement.
    async fn rewind_agent_locked(
        &self,
        id: &str,
        message_id: &str,
        generation: u64,
    ) -> Result<usize> {
        let lock = self.agent_op_lock(id).await;
        let _guard = lock.lock().await;
        // A journaled intent from a crashed/interrupted rewind
        // completes first; its rows are then already retired, so
        // a retry of the same cut answers not-found below.
        self.reconcile_rewind_intent(id).await?;
        let resolved = self.resolve_rewind_cut(id, message_id, true).await?;
        let (cut_seq, cut_at, removed) = (resolved.cut_seq, resolved.cut_at, resolved.removed);
        let target = resolved.target.clone();
        let session = self.ensure_session(id, generation).await?;
        if session.capabilities().supports_rewind_conversation != Some(true) {
            return Err(AgentsError::RewindUnsupported {
                provider: session.provider().to_string(),
            });
        }
        // Children spawned at/after the cut (and their
        // descendants) retire with the rows that spawned them,
        // when the registry knows them. Resolved before the
        // provider call so the journal carries them.
        let child_ids = {
            let owned_id = id.to_string();
            self.registry_read(move |registry| {
                // One parent->children map for the whole walk:
                // children_of per descendant rescanned+sorted the
                // registry each time. Same order and filters as
                // before — direct children gated on `cut_at`,
                // descendants ungated, archived excluded, cycle
                // cut by `seen`.
                let children_map = registry.children_map();
                let mut ids = Vec::new();
                let mut stack: Vec<String> = children_map
                    .get(&owned_id)
                    .map(|children| {
                        children
                            .iter()
                            .filter(|c| c.created_at >= cut_at)
                            .map(|c| c.id.clone())
                            .collect()
                    })
                    .unwrap_or_default();
                let mut seen = std::collections::HashSet::new();
                while let Some(child) = stack.pop() {
                    if !seen.insert(child.clone()) {
                        continue;
                    }
                    if let Some(grandchildren) = children_map.get(&child) {
                        stack.extend(grandchildren.iter().map(|c| c.id.clone()));
                    }
                    ids.push(child);
                }
                ids
            })
            .await
        };
        let mut intent = RewindIntent {
            agent_id: id.to_string(),
            message_id: message_id.to_string(),
            cut_seq,
            child_ids: child_ids.clone(),
            phase: "prepared".to_string(),
            handle: None,
        };
        self.write_rewind_intent_async(&intent).await?;
        // Provider first: a failure here leaves rows untouched.
        let handle = match session.rewind_conversation(&target).await {
            Ok(handle) => handle,
            Err(e) => {
                self.clear_rewind_intent_async(id).await;
                return Err(e);
            }
        };
        // Journal the provider outcome BEFORE moving the record
        // or the rows: from here a crash is reconciled by
        // completing the cut, never by resuming the cut
        // conversation against the full timeline.
        intent.phase = "provider_done".to_string();
        intent.handle = handle.clone();
        self.write_rewind_intent_async(&intent).await?;
        if let Some(handle) = handle {
            let owned_id = id.to_string();
            self.registry_blocking(move |registry| -> Result<()> {
                if let Some(record) = registry.get_mut(&owned_id) {
                    if let Some(info) = record.runtime_info.as_mut() {
                        info.session_id = Some(handle.session_id.clone());
                    }
                    record.persistence = Some(handle);
                    record.touch();
                    let snapshot = record.clone();
                    registry.save(&snapshot)?;
                }
                Ok(())
            })
            .await?;
        }
        let retirement_seq = self
            .retire_rows_from(id, cut_seq, &child_ids, resolved.jsonl_tail)
            .await?;
        self.clear_rewind_intent_async(id).await;
        // The interrupted turn settled under the lock; do not
        // leave a stale `running` status behind.
        let running = {
            let owned_id = id.to_string();
            self.registry_read(move |registry| {
                registry
                    .get(&owned_id)
                    .map(|r| r.last_status == AgentStatus::Running)
                    .unwrap_or(false)
            })
            .await
        };
        if running {
            self.set_status(id, AgentStatus::Idle, None).await?;
        }
        self.inner.bus.publish(CoreEvent::TimelineRetirement {
            agent_id: id.to_string(),
            retire_from_seq: cut_seq,
            seq: retirement_seq,
        });
        Ok(removed)
    }

    /// Retire rows from `cut_seq` on, durably when SQLite is
    /// present, then rebuild the mirror from the remaining
    /// tail page only (mirror-capped; a failed retire leaves
    /// the mirror untouched). The rebuilt projection's
    /// counter floors at the retirement seq so it never
    /// regresses below seqs already consumed. Without SQLite
    /// the mirror is truncated to `jsonl_tail` in memory only
    /// — the JSONL file is append-only, so retired rows
    /// reappear on a cold load, the pre-existing JSONL
    /// limitation; `None` fetches the tail window here
    /// (journal reconcile, which resolved no cut).
    async fn retire_rows_from(
        &self,
        id: &str,
        cut_seq: u64,
        child_ids: &[String],
        jsonl_tail: Option<JsonlRetireTail>,
    ) -> Result<Option<u64>> {
        // Serialize against in-flight appends for this agent:
        // the mirror rebuild below must not be overwritten by
        // an append that folded from the pre-retire mirror.
        let timeline_lock = self.timeline_lock(id).await;
        let _timeline_guard = timeline_lock.lock().await;
        #[cfg(feature = "sqlite")]
        {
            let (id_owned, child_owned) = (id.to_string(), child_ids.to_vec());
            if let Some(retired) = self
                .sqlite_blocking(move |sqlite| {
                    let head = sqlite.retire_from(&id_owned, cut_seq, &child_owned)?;
                    // Tail-load failure after the durable
                    // retire must not rebuild the mirror from
                    // empty (wiping it while DB rows remain):
                    // propagate before touching projections;
                    // the journal intent stays provider_done
                    // for reconcile/retry.
                    let remaining =
                        sqlite.load_tail_items(&id_owned, crate::timeline::MAX_MIRROR_ROWS)?;
                    Ok::<_, AgentsError>((head, remaining))
                })
                .await
            {
                let (head, remaining) = retired?;
                let floor = u64::try_from(head.seq).unwrap_or(0);
                let mut projections = self.inner.projections.lock().await;
                projections.insert(
                    id.to_string(),
                    TimelineProjection::from_stored_rows_with_floor(remaining, floor),
                );
                return Ok(u64::try_from(head.seq).ok());
            }
        }
        #[cfg(not(feature = "sqlite"))]
        let _ = child_ids;
        let JsonlRetireTail { tail, floor } = match jsonl_tail {
            Some(tail) => tail,
            None => {
                let (rows, _, max_seq) = self
                    .merged_jsonl_window(
                        id,
                        crate::timeline::TimelineWindow::Before {
                            seq: cut_seq,
                            limit: crate::timeline::MAX_MIRROR_ROWS,
                        },
                    )
                    .await;
                JsonlRetireTail {
                    tail: rows,
                    floor: max_seq.unwrap_or(cut_seq),
                }
            }
        };
        let mut projections = self.inner.projections.lock().await;
        projections.insert(
            id.to_string(),
            TimelineProjection::from_stored_rows_with_floor(tail, floor),
        );
        Ok(None)
    }

    // -- workspaces ----------------------------------------------------------

    pub async fn create_project(&self, root_path: &str) -> Result<Project> {
        self.require_writable("create_project")?;
        let root_path = root_path.to_string();
        self.workspace_blocking(move |workspaces| workspaces.find_or_create_project(&root_path))
            .await
    }

    pub async fn create_workspace(
        &self,
        project_id: &str,
        cwd: String,
        kind: WorkspaceKind,
    ) -> Result<Workspace> {
        self.require_writable("create_workspace")?;
        let project_id = project_id.to_string();
        let workspace = self
            .workspace_blocking(move |workspaces| {
                workspaces.create_workspace(&project_id, cwd, kind)
            })
            .await?;
        if self.is_started() {
            self.observe_workspace(&workspace).await;
        }
        Ok(workspace)
    }

    /// Start (or replace) file observation for one workspace.
    /// Primary only: secondary/read-only cores never observe (the
    /// daemon owns the watcher and its event fan-out). During
    /// primary start the mode is not stamped yet, hence `None`
    /// still observes.
    async fn observe_workspace(&self, workspace: &Workspace) {
        if matches!(
            self.start_mode(),
            Some(StartMode::Secondary) | Some(StartMode::ReadOnly)
        ) {
            return;
        }
        let observation = crate::file_observer::observe_workspace(
            workspace.workspace_id.clone(),
            workspace.cwd.clone(),
            self.inner.bus.clone(),
        );
        let previous = self
            .inner
            .observations
            .lock()
            .await
            .insert(workspace.workspace_id.clone(), observation);
        if let Some(previous) = previous {
            previous.unsubscribe().await;
        }
    }

    pub async fn create_workspace_detailed(
        &self,
        project_id: &str,
        cwd: String,
        kind: WorkspaceKind,
        worktree_root: Option<String>,
        metadata: std::collections::HashMap<String, serde_json::Value>,
    ) -> Result<Workspace> {
        self.require_writable("create_workspace")?;
        let project_id = project_id.to_string();
        let workspace = self
            .workspace_blocking(move |workspaces| {
                workspaces.create_workspace_detailed(
                    &project_id,
                    cwd,
                    kind,
                    worktree_root,
                    metadata,
                )
            })
            .await?;
        if self.is_started() {
            self.observe_workspace(&workspace).await;
        }
        Ok(workspace)
    }

    /// Idempotent workspace creation (`idempotencyKey`,
    /// docs/hub.md): same journal contract as
    /// [`AgentsCore::create_agent_idempotent`], separate
    /// namespace. Returns the workspace and whether this call
    /// was a duplicate retry.
    pub async fn create_workspace_idempotent(
        &self,
        project_id: &str,
        cwd: String,
        kind: WorkspaceKind,
        key: &str,
    ) -> Result<(Workspace, bool)> {
        self.create_workspace_detailed_idempotent(
            project_id,
            cwd,
            kind,
            None,
            std::collections::HashMap::new(),
            None,
            None,
            key,
        )
        .await
    }

    /// Detailed form of [`AgentsCore::create_workspace_idempotent`]
    /// (known worktree root + provenance metadata + creation-time
    /// background/parent, so a retry never re-applies them as a
    /// mutation and a changed value conflicts).
    #[allow(clippy::too_many_arguments)]
    pub async fn create_workspace_detailed_idempotent(
        &self,
        project_id: &str,
        cwd: String,
        kind: WorkspaceKind,
        worktree_root: Option<String>,
        metadata: std::collections::HashMap<String, serde_json::Value>,
        background: Option<bool>,
        parent_workspace_id: Option<String>,
        key: &str,
    ) -> Result<(Workspace, bool)> {
        self.require_writable("create_workspace")?;
        let _guard = self.inner.creation_lock.lock().await;
        let kind_name = format!("{kind:?}");
        // Canonical sorted metadata: HashMap iteration order
        // must not turn the same payload into a conflict.
        let metadata_json = canonical_map_json(&metadata);
        let cwd = crate::workspace::canonical_workspace_path(&cwd);
        let hash = creation_request_hash(&[
            "workspace-record",
            project_id,
            &cwd,
            &kind_name,
            if worktree_root.is_some() { "1" } else { "" },
            worktree_root.as_deref().unwrap_or(""),
            &metadata_json,
            tri_state(background),
            if parent_workspace_id.is_some() {
                "1"
            } else {
                ""
            },
            parent_workspace_id.as_deref().unwrap_or(""),
        ]);
        let (assigned_id, existing) = self
            .claim_creation(
                WORKSPACE_CREATE_RECEIPT_NAMESPACE,
                key,
                &hash,
                &crate::ids::new_workspace_id(),
                "workspaceId",
            )
            .await?;
        if existing {
            if let Some(workspace) = self.lookup_workspace_refreshed(&assigned_id).await {
                self.complete_creation(WORKSPACE_CREATE_RECEIPT_NAMESPACE, key)
                    .await;
                return Ok((workspace, true));
            }
            if self
                .creation_receipt_completed(WORKSPACE_CREATE_RECEIPT_NAMESPACE, key)
                .await
            {
                return Err(AgentsError::RequestOutcomeUnknown {
                    message_id: key.to_string(),
                });
            }
            // Admitted, no record: interrupted creation (restart
            // or another process still finishing). Fall through
            // and finish under the assigned id; the registry
            // dedupes on the id if the other process won.
        }
        let project_id = project_id.to_string();
        let created = self
            .workspace_blocking(move |registry| {
                registry.create_workspace_detailed_with_id(
                    assigned_id,
                    &project_id,
                    cwd,
                    kind,
                    worktree_root,
                    metadata,
                    background,
                    parent_workspace_id,
                )
            })
            .await;
        match created {
            Ok(workspace) => {
                if self.is_started() {
                    self.observe_workspace(&workspace).await;
                }
                self.complete_creation(WORKSPACE_CREATE_RECEIPT_NAMESPACE, key)
                    .await;
                Ok((workspace, existing))
            }
            Err(e) => {
                if !existing {
                    self.rollback_creation(WORKSPACE_CREATE_RECEIPT_NAMESPACE, key)
                        .await;
                }
                Err(e)
            }
        }
    }

    pub async fn list_workspaces(&self, include_archived: bool) -> Vec<Workspace> {
        self.workspace_read(move |workspaces| {
            workspaces
                .list_workspaces(include_archived)
                .into_iter()
                .cloned()
                .collect()
        })
        .await
    }

    pub async fn list_workspaces_filtered(
        &self,
        include_archived: bool,
        include_background: bool,
    ) -> Vec<Workspace> {
        self.workspace_read(move |workspaces| {
            workspaces
                .list_workspaces_filtered(include_archived, include_background)
                .into_iter()
                .cloned()
                .collect()
        })
        .await
    }

    /// Workspace descriptors for `workspace.list`: the persisted
    /// record plus the derived `forgeWeb` (docs/forge-providers.md),
    /// computed from each workspace's `origin` at read time and
    /// never written back to the registry. A pending
    /// reference-repository lookup republishes the workspace's
    /// git-status event once it settles.
    pub async fn list_workspace_descriptors_filtered(
        &self,
        include_archived: bool,
        include_background: bool,
    ) -> Vec<serde_json::Value> {
        let workspaces = self
            .list_workspaces_filtered(include_archived, include_background)
            .await;
        let bus = self.inner.bus.clone();
        let plain: Vec<serde_json::Value> = workspaces
            .iter()
            .map(crate::workspace::workspace_wire_json)
            .collect();
        let fallback = plain.clone();
        tokio::task::spawn_blocking(move || {
            // forgeWeb derivation shells out to git (and
            // possibly `ssh -G`) per workspace; sequential
            // derivation made workspace.list latency the sum
            // of every workspace's subprocesses. Derive in
            // parallel, bounded, preserving list order.
            let items: Vec<(Workspace, serde_json::Value)> =
                workspaces.into_iter().zip(plain).collect();
            parallel_map_ordered(items, 8, |(workspace, mut descriptor)| {
                let waiter = forge_web_republish_waiter(
                    bus.clone(),
                    workspace.workspace_id.clone(),
                    workspace.cwd.clone(),
                );
                if let Some(forge_web) = crate::forge_web::global()
                    .forge_web_for_cwd_waiter(&workspace.cwd, Some(waiter))
                {
                    if let Some(object) = descriptor.as_object_mut() {
                        object.insert(
                            "forgeWeb".to_string(),
                            serde_json::to_value(forge_web).unwrap_or(serde_json::Value::Null),
                        );
                    }
                }
                descriptor
            })
        })
        .await
        .unwrap_or(fallback)
    }

    pub async fn set_workspace_background(
        &self,
        workspace_id: &str,
        background: bool,
    ) -> Result<Workspace> {
        self.require_writable("set_workspace_background")?;
        let workspace_id = workspace_id.to_string();
        self.workspace_blocking(move |workspaces| {
            workspaces.set_workspace_background(&workspace_id, background)
        })
        .await
    }

    pub async fn set_workspace_parent(
        &self,
        workspace_id: &str,
        parent_workspace_id: &str,
    ) -> Result<Workspace> {
        self.require_writable("set_workspace_parent")?;
        let workspace_id = workspace_id.to_string();
        let parent_workspace_id = parent_workspace_id.to_string();
        self.workspace_blocking(move |workspaces| {
            workspaces.set_workspace_parent(&workspace_id, &parent_workspace_id)
        })
        .await
    }

    pub async fn set_workspace_title(
        &self,
        workspace_id: &str,
        title: Option<&str>,
    ) -> Result<Workspace> {
        self.require_writable("set_workspace_title")?;
        let workspace_id = workspace_id.to_string();
        let title = title.map(str::to_string);
        self.workspace_blocking(move |workspaces| {
            workspaces.set_workspace_title(&workspace_id, title.as_deref())
        })
        .await
    }

    pub async fn set_workspace_metadata(
        &self,
        workspace_id: &str,
        metadata: std::collections::HashMap<String, serde_json::Value>,
    ) -> Result<Workspace> {
        self.require_writable("set_workspace_metadata")?;
        let workspace_id = workspace_id.to_string();
        self.workspace_blocking(move |workspaces| {
            workspaces.set_workspace_metadata(&workspace_id, metadata)
        })
        .await
    }

    /// Pin/unpin a workspace (`workspace.pin.set.request`,
    /// `workspace.manage` at the daemon).
    pub async fn set_workspace_pinned(
        &self,
        workspace_id: &str,
        pinned: bool,
    ) -> Result<Workspace> {
        self.require_writable("set_workspace_pinned")?;
        let workspace_id = workspace_id.to_string();
        self.workspace_blocking(move |workspaces| {
            workspaces.set_workspace_pinned(&workspace_id, pinned)
        })
        .await
    }

    /// The shared host-local label catalog
    /// (`workspace.labels.list.request`).
    pub async fn list_workspace_labels(&self) -> Vec<WorkspaceLabel> {
        self.workspace_read(|workspaces| workspaces.list_labels())
            .await
    }

    pub async fn create_workspace_label(&self, name: &str, color: &str) -> Result<WorkspaceLabel> {
        self.require_writable("create_workspace_label")?;
        let name = name.to_string();
        let color = color.to_string();
        self.workspace_blocking(move |workspaces| workspaces.create_label(&name, &color))
            .await
    }

    /// Edit a label in one commit (rename rewrites assignments
    /// through the compound transaction; recolour is catalog-only).
    pub async fn update_workspace_label(
        &self,
        name: &str,
        new_name: Option<&str>,
        new_color: Option<&str>,
    ) -> Result<WorkspaceLabel> {
        self.require_writable("update_workspace_label")?;
        let name = name.to_string();
        let new_name = new_name.map(str::to_string);
        let new_color = new_color.map(str::to_string);
        self.workspace_blocking(move |workspaces| {
            workspaces.update_label(&name, new_name.as_deref(), new_color.as_deref())
        })
        .await
    }

    pub async fn delete_workspace_label(&self, name: &str) -> Result<WorkspaceLabel> {
        self.require_writable("delete_workspace_label")?;
        let name = name.to_string();
        self.workspace_blocking(move |workspaces| workspaces.delete_label(&name))
            .await
    }

    /// Replace one workspace's label assignment wholesale
    /// (`workspace.labels.set.request`); names must exist in the
    /// catalog and are stored as catalog display names.
    pub async fn set_workspace_labels(
        &self,
        workspace_id: &str,
        names: &[String],
    ) -> Result<Workspace> {
        self.require_writable("set_workspace_labels")?;
        let workspace_id = workspace_id.to_string();
        let names = names.to_vec();
        self.workspace_blocking(move |workspaces| {
            workspaces.set_workspace_labels(&workspace_id, &names)
        })
        .await
    }

    /// Replace an agent's plugin-owned metadata object wholesale
    /// (`agent.metadata.update.request`), persist, and publish the
    /// state change so subscribers re-read the snapshot.
    pub async fn set_agent_metadata(
        &self,
        id: &str,
        metadata: std::collections::HashMap<String, serde_json::Value>,
    ) -> Result<AgentRecord> {
        self.require_writable("set_agent_metadata")?;
        let owned_id = id.to_string();
        let snapshot = self
            .registry_blocking(move |registry| -> Result<AgentRecord> {
                let record = registry
                    .get_mut(&owned_id)
                    .ok_or_else(|| AgentsError::AgentNotFound(owned_id.clone()))?;
                record.metadata = metadata;
                record.touch();
                let snapshot = record.clone();
                registry.save(&snapshot)?;
                Ok(snapshot)
            })
            .await?;
        self.inner.bus.publish(CoreEvent::AgentState {
            agent_id: id.to_string(),
        });
        Ok(snapshot)
    }

    /// Set/clear the finish-notification opt-out label
    /// (`notifyOnFinish` on MCP create/send). Absent label means
    /// notify (the default); explicit true clears the opt-out.
    pub async fn set_notify_on_finish(&self, id: &str, notify: bool) -> Result<AgentRecord> {
        self.require_writable("set_notify_on_finish")?;
        let owned_id = id.to_string();
        self.registry_blocking(move |registry| {
            let record = registry
                .get_mut(&owned_id)
                .ok_or_else(|| AgentsError::AgentNotFound(owned_id.clone()))?;
            if notify {
                label_remove_both(&mut record.labels, "notify-on-finish");
            } else {
                label_insert_both(&mut record.labels, "notify-on-finish", "false".to_string());
            }
            record.touch();
            let snapshot = record.clone();
            registry.save(&snapshot)?;
            Ok(snapshot)
        })
        .await
    }

    fn validate_native_worktree(slug: &str, ref_name: Option<&str>, action: &str) -> Result<()> {
        if !crate::workspace::is_valid_branch_slug(slug) {
            return Err(AgentsError::InvalidConfig(format!(
                "invalid worktree slug '{slug}'"
            )));
        }
        if !matches!(action, "branch-off" | "checkout") {
            return Err(AgentsError::InvalidConfig(format!(
                "unknown worktree action '{action}' (branch-off|checkout)"
            )));
        }
        if action == "checkout" && ref_name.is_none_or(|r| r.trim().is_empty()) {
            return Err(AgentsError::InvalidConfig(
                "worktree checkout requires refName (existing branch)".into(),
            ));
        }
        Ok(())
    }

    async fn native_worktrees_root(&self) -> Result<PathBuf> {
        let config = self.load_daemon_config_async().await?;
        resolve_worktrees_root(
            self.home(),
            config.extra.get("worktrees").and_then(|w| w.get("root")),
        )
    }

    /// Native git worktree creation (no plugin manager):
    /// `action` is `branch-off` (new branch `slug` from
    /// `ref_name`, default HEAD) or `checkout` (existing branch
    /// `ref_name`, path named by `slug`). The checkout lands
    /// under config `worktrees.root` (default
    /// `<home>/worktrees/<slug>`, collision-suffixed) and the
    /// record persists recovery facts. Git failures map to the
    /// kernel wire codes where recognizable.
    pub async fn create_native_worktree_workspace(
        &self,
        project_id: &str,
        cwd: &str,
        slug: &str,
        ref_name: Option<&str>,
        action: &str,
    ) -> Result<Workspace> {
        self.require_writable("create_workspace")?;
        Self::validate_native_worktree(slug, ref_name, action)?;
        self.create_native_worktree_inner(
            crate::ids::new_workspace_id(),
            project_id,
            cwd,
            slug,
            ref_name,
            action,
            None,
            None,
            false,
        )
        .await
    }

    /// Idempotent native worktree creation: the receipt (with
    /// the assigned workspace id) is journaled before
    /// `git worktree add`, so a retry — same process, after
    /// restart, or from another core on the same home (CLI
    /// local vs daemon) — returns the same workspace without
    /// cutting a second worktree, and the same key with a
    /// different payload conflicts. An `admitted` receipt with
    /// no record is a creation interrupted after the claim
    /// (possibly after the git add): the retry finishes it,
    /// reusing the branch's existing worktree when one is
    /// already registered instead of adding another.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_native_worktree_workspace_idempotent(
        &self,
        project_id: &str,
        cwd: &str,
        slug: &str,
        ref_name: Option<&str>,
        action: &str,
        background: Option<bool>,
        parent_workspace_id: Option<String>,
        key: &str,
    ) -> Result<(Workspace, bool)> {
        self.require_writable("create_workspace")?;
        // Validate before claiming so a rejected creation
        // leaves no receipt and the key stays retryable.
        Self::validate_native_worktree(slug, ref_name, action)?;
        let _guard = self.inner.creation_lock.lock().await;
        let cwd_owned = crate::workspace::canonical_workspace_path(cwd);
        let cwd = cwd_owned.as_str();
        let hash = creation_request_hash(&[
            "workspace-native-worktree",
            project_id,
            cwd,
            slug,
            if ref_name.is_some() { "1" } else { "" },
            ref_name.unwrap_or(""),
            action,
            tri_state(background),
            if parent_workspace_id.is_some() {
                "1"
            } else {
                ""
            },
            parent_workspace_id.as_deref().unwrap_or(""),
        ]);
        let (assigned_id, existing) = self
            .claim_creation(
                WORKSPACE_CREATE_RECEIPT_NAMESPACE,
                key,
                &hash,
                &crate::ids::new_workspace_id(),
                "workspaceId",
            )
            .await?;
        if existing {
            if let Some(workspace) = self.lookup_workspace_refreshed(&assigned_id).await {
                self.complete_creation(WORKSPACE_CREATE_RECEIPT_NAMESPACE, key)
                    .await;
                return Ok((workspace, true));
            }
            if self
                .creation_receipt_completed(WORKSPACE_CREATE_RECEIPT_NAMESPACE, key)
                .await
            {
                return Err(AgentsError::RequestOutcomeUnknown {
                    message_id: key.to_string(),
                });
            }
        }
        match self
            .create_native_worktree_inner(
                assigned_id,
                project_id,
                cwd,
                slug,
                ref_name,
                action,
                background,
                parent_workspace_id,
                existing,
            )
            .await
        {
            Ok(workspace) => {
                self.complete_creation(WORKSPACE_CREATE_RECEIPT_NAMESPACE, key)
                    .await;
                Ok((workspace, existing))
            }
            Err(e) => {
                if !existing {
                    self.rollback_creation(WORKSPACE_CREATE_RECEIPT_NAMESPACE, key)
                        .await;
                }
                Err(e)
            }
        }
    }

    /// Shared native creation under a caller-assigned id.
    /// `reuse_existing` (admitted-receipt retry only) adopts the
    /// branch's already-registered worktree instead of adding a
    /// duplicate; a fresh creation never adopts.
    #[allow(clippy::too_many_arguments)]
    async fn create_native_worktree_inner(
        &self,
        workspace_id: String,
        project_id: &str,
        cwd: &str,
        slug: &str,
        ref_name: Option<&str>,
        action: &str,
        background: Option<bool>,
        parent_workspace_id: Option<String>,
        reuse_existing: bool,
    ) -> Result<Workspace> {
        let root = self.native_worktrees_root().await?;
        let (cwd_owned, slug_owned, ref_owned, action_owned) = (
            cwd.to_string(),
            slug.to_string(),
            ref_name.map(str::to_string),
            action.to_string(),
        );
        let (path, branch, base, main_root) = tokio::task::spawn_blocking(move || {
            native_worktree_add(
                &cwd_owned,
                &root,
                &slug_owned,
                ref_owned.as_deref(),
                &action_owned,
                reuse_existing,
            )
        })
        .await
        .map_err(|e| AgentsError::Other(format!("worktree task: {e}")))??;
        let project_id = project_id.to_string();
        let (cwd_path, root_path) = (path.clone(), path.clone());
        let (branch_owned, main_root_owned) = (branch.clone(), main_root.clone());
        let created = self
            .workspace_blocking(move |workspaces| {
                workspaces.create_workspace_worktree_with_id(
                    workspace_id,
                    &project_id,
                    cwd_path,
                    root_path,
                    branch_owned,
                    base,
                    main_root_owned,
                    background,
                    parent_workspace_id,
                )
            })
            .await;
        match created {
            Ok(workspace) => {
                if self.is_started() {
                    self.observe_workspace(&workspace).await;
                }
                Ok(workspace)
            }
            Err(e) => {
                if !reuse_existing {
                    // Roll back the checkout (and the new branch
                    // on branch-off) so a failed record save
                    // leaves no orphan worktree. A reused
                    // checkout predates this attempt; removing
                    // it would destroy the interrupted
                    // creation's work, so it stays for retry.
                    let (p, b, m, a) = (path, branch, main_root, action.to_string());
                    let _ = tokio::task::spawn_blocking(move || {
                        let _ = git_text(&m, &["worktree", "remove", "--force", &p]);
                        if a == "branch-off" {
                            let _ = git_text(&m, &["branch", "-D", &b]);
                        }
                    })
                    .await;
                }
                Err(e)
            }
        }
    }

    /// Archive a workspace: cascade-archive its active agents
    /// (stamping `paseo.archived-by-workspace` provenance so
    /// recovery can tell them from individually archived
    /// agents), set `archivedAt`, and remove a core-owned
    /// worktree when no other active workspace references it.
    /// A dirty owned worktree refuses the whole archive (no
    /// data loss); ordinary directories stay intact.
    pub async fn archive_workspace(&self, workspace_id: &str) -> Result<Workspace> {
        self.require_writable("archive_workspace")?;
        // A frozen registry refuses before the agent cascade, so
        // archive cannot half-apply against uncertain label state.
        self.workspace_read(|workspaces| workspaces.ensure_not_frozen())
            .await?;
        let lane = self.workspace_lane(workspace_id).await;
        let seq = lane.arrive();
        lane.archive_arrived(seq);
        let _guard = lane.lock.lock().await;
        let result = self.archive_workspace_inner(workspace_id, &lane, seq).await;
        lane.archive_finished(seq);
        result
    }

    async fn archive_workspace_inner(
        &self,
        workspace_id: &str,
        lane: &WorkspaceLane,
        seq: u64,
    ) -> Result<Workspace> {
        let workspace = self
            .list_workspaces(true)
            .await
            .into_iter()
            .find(|w| w.workspace_id == workspace_id)
            .ok_or_else(|| AgentsError::WorkspaceNotFound(workspace_id.to_string()))?;
        if lane.cancel_requested(seq) {
            // An undo arrived behind this archive before it
            // executed (it was queued on the lane): do not run
            // it at all. The undo queued behind settles the
            // workspace state the earlier archive left.
            return Err(AgentsError::WorkspaceArchiveCanceled);
        }
        if workspace.is_archived() {
            // Retryable partial archive: an earlier attempt may
            // have archived the record and then failed (or
            // crashed) removing the owned worktree. Complete
            // that removal instead of reporting success while
            // the checkout is still on disk.
            if let Some(root) = self.pending_worktree_removal(&workspace).await {
                if lane.cancel_requested(seq) {
                    // Undo arrived while this retry was queued
                    // or checking: the checkout (ignored files
                    // included) stays for the restore behind.
                    return Err(AgentsError::WorkspaceArchiveCanceled);
                }
                self.remove_owned_worktree(&workspace, &root).await?;
            }
            return Ok(workspace);
        }
        // Dirty owned worktree refuses the whole archive before
        // the agent cascade, so nothing half-applies.
        let remove_root = self.pending_worktree_removal(&workspace).await;
        if let Some(root) = &remove_root {
            Self::check_worktree_clean(root).await?;
        }
        // Cascade: archive active agents owned by this workspace.
        let agent_ids: Vec<String> = {
            let owned_workspace = workspace_id.to_string();
            self.registry_read(move |registry| {
                registry
                    .list(true, true)
                    .into_iter()
                    .filter(|r| {
                        r.workspace_id.as_deref() == Some(owned_workspace.as_str())
                            && r.archived_at.is_none()
                    })
                    .map(|r| r.id.clone())
                    .collect()
            })
            .await
        };
        for agent_id in &agent_ids {
            if lane.cancel_requested(seq) {
                self.unarchive_stamped_agents(workspace_id).await?;
                return Err(AgentsError::WorkspaceArchiveCanceled);
            }
            // Stamp provenance BEFORE archiving: a crash
            // between the two saves then leaves an active
            // stamped agent (restore clears the stamp, retry
            // re-includes it) instead of an archived agent with
            // no provenance restore can never unarchive.
            {
                let owned_id = agent_id.clone();
                let owned_workspace = workspace_id.to_string();
                self.registry_blocking(move |registry| -> Result<()> {
                    if let Some(record) = registry.get_mut(&owned_id) {
                        label_insert_both(
                            &mut record.labels,
                            "archived-by-workspace",
                            owned_workspace,
                        );
                        record.touch();
                        let snapshot = record.clone();
                        registry.save(&snapshot)?;
                    }
                    Ok(())
                })
                .await?;
            }
            self.archive_agent(agent_id).await?;
        }
        // Unsubscribe barrier: no observed-status event can
        // publish after archive resolves.
        let observation = self.inner.observations.lock().await.remove(workspace_id);
        if let Some(observation) = observation {
            observation.unsubscribe().await;
        }
        if lane.cancel_requested(seq) {
            self.unarchive_stamped_agents(workspace_id).await?;
            return Err(AgentsError::WorkspaceArchiveCanceled);
        }
        let workspace_id_owned = workspace_id.to_string();
        let archived = self
            .workspace_blocking(move |workspaces| workspaces.archive_workspace(&workspace_id_owned))
            .await?;
        if lane.cancel_requested(seq) {
            // Point of no return not yet passed for the worktree;
            // roll the whole archive back.
            let _ = self.restore_workspace_inner(workspace_id).await;
            return Err(AgentsError::WorkspaceArchiveCanceled);
        }
        if let Some(root) = remove_root {
            // A remove failure is surfaced, never swallowed as
            // success: the workspace stays archived with its
            // checkout still present, and retrying archive
            // completes the removal (restore also still works).
            self.remove_owned_worktree(&archived, &root).await?;
        }
        Ok(archived)
    }

    /// Owned-worktree root still awaiting removal for this
    /// workspace: core-owned, present on disk, and no other
    /// active workspace references it.
    async fn pending_worktree_removal(&self, workspace: &Workspace) -> Option<String> {
        if !workspace.is_agents_owned_worktree {
            return None;
        }
        let root = workspace.worktree_root.as_ref()?;
        if !std::path::Path::new(root).exists() {
            return None;
        }
        let others = self.list_workspaces(false).await.iter().any(|w| {
            w.workspace_id != workspace.workspace_id
                && w.worktree_root.as_deref() == Some(root.as_str())
        });
        if others {
            None
        } else {
            Some(root.clone())
        }
    }

    async fn check_worktree_clean(root: &str) -> Result<()> {
        let root_owned = root.to_string();
        let dirty =
            tokio::task::spawn_blocking(move || git_text(&root_owned, &["status", "--porcelain"]))
                .await
                .map_err(|e| AgentsError::Other(format!("git status task: {e}")))??;
        if !dirty.is_empty() {
            return Err(AgentsError::Other(format!(
                "workspace worktree '{root}' has uncommitted changes; refusing archive"
            )));
        }
        Ok(())
    }

    /// Remove a core-owned worktree, surfacing git failures.
    /// Only a checkout that vanished underneath us (directory
    /// already gone / stale admin) counts as removed, after a
    /// prune so recovery can re-add the branch.
    async fn remove_owned_worktree(&self, workspace: &Workspace, root: &str) -> Result<()> {
        Self::check_worktree_clean(root).await?;
        let main_root = workspace
            .main_repo_root
            .clone()
            .unwrap_or_else(|| root.to_string());
        let root_owned = root.to_string();
        let removed = tokio::task::spawn_blocking(move || {
            git_text(&main_root, &["worktree", "remove", &root_owned]).map(|_| ())
        })
        .await
        .map_err(|e| AgentsError::Other(format!("worktree remove task: {e}")))?;
        match removed {
            Ok(()) => Ok(()),
            Err(e) if !std::path::Path::new(root).exists() => {
                let main_root = workspace
                    .main_repo_root
                    .clone()
                    .unwrap_or_else(|| root.to_string());
                let _ = tokio::task::spawn_blocking(move || {
                    git_text(&main_root, &["worktree", "prune"])
                })
                .await;
                let _ = e;
                Ok(())
            }
            Err(e) => Err(AgentsError::Other(format!(
                "workspace '{}' is archived but removing its worktree '{root}' failed: {e};                  retry archive to complete the removal, or restore the workspace",
                workspace.workspace_id
            ))),
        }
    }

    /// Agents this workspace's archive stamped for recovery.
    async fn stamped_agent_ids(&self, workspace_id: &str) -> Vec<String> {
        let owned_workspace = workspace_id.to_string();
        self.registry_read(move |registry| {
            registry
                .list(true, true)
                .into_iter()
                .filter(|r| {
                    label_get(&r.labels, "archived-by-workspace").map(|v| v.as_str())
                        == Some(owned_workspace.as_str())
                })
                .map(|r| r.id.clone())
                .collect()
        })
        .await
    }

    /// Read-only recovery state for one workspace
    /// (`workspace.recovery.inspect.request`, docs/hub.md).
    pub async fn workspace_recovery_inspect(
        &self,
        workspace_id: &str,
    ) -> Result<serde_json::Value> {
        let workspace = self
            .list_workspaces(true)
            .await
            .into_iter()
            .find(|w| w.workspace_id == workspace_id)
            .ok_or_else(|| AgentsError::WorkspaceNotFound(workspace_id.to_string()))?;
        let cwd_exists = std::path::Path::new(&workspace.cwd).exists();
        let worktree = match (&workspace.worktree_root, workspace.is_agents_owned_worktree) {
            (Some(root), true) if std::path::Path::new(root).exists() => "present",
            (Some(_), true) if workspace.main_repo_root.is_some() && workspace.branch.is_some() => {
                "missing-recreatable"
            }
            (Some(_), _) => "missing-unrecoverable",
            _ => "none",
        };
        let recoverable: Vec<String> = {
            let owned_workspace = workspace_id.to_string();
            self.registry_read(move |registry| {
                registry
                    .list(true, true)
                    .into_iter()
                    .filter(|r| {
                        label_get(&r.labels, "archived-by-workspace").map(|v| v.as_str())
                            == Some(owned_workspace.as_str())
                    })
                    .map(|r| r.id.clone())
                    .collect()
            })
            .await
        };
        Ok(serde_json::json!({
            "workspace": crate::workspace::workspace_wire_json(&workspace),
            "state": if workspace.is_archived() { "archived" } else { "active" },
            "cwdExists": cwd_exists,
            "worktree": worktree,
            "recoverableAgentIds": recoverable,
        }))
    }

    /// Restore an archived workspace (`workspace.recovery.
    /// restore.request` / unarchive): recreate a missing
    /// core-owned worktree from `mainRepoRoot` + `branch`
    /// first (failure leaves everything archived for retry),
    /// then clear `archivedAt` and unarchive only the agents
    /// this workspace's archive stamped, running each
    /// provider's native unarchive hook. Idempotent on an
    /// already-active workspace, and retryable after a partial
    /// failure: an active workspace whose stamped agents are
    /// still archived completes their unarchive instead of
    /// reporting success.
    pub async fn restore_workspace(&self, workspace_id: &str) -> Result<Workspace> {
        self.require_writable("restore_workspace")?;
        self.workspace_read(|workspaces| workspaces.ensure_not_frozen())
            .await?;
        let lane = self.workspace_lane(workspace_id).await;
        let seq = lane.arrive();
        lane.undo_arrived(seq);
        let _guard = lane.lock.lock().await;
        self.restore_workspace_inner(workspace_id).await
    }

    async fn restore_workspace_inner(&self, workspace_id: &str) -> Result<Workspace> {
        let workspace = self
            .list_workspaces(true)
            .await
            .into_iter()
            .find(|w| w.workspace_id == workspace_id)
            .ok_or_else(|| AgentsError::WorkspaceNotFound(workspace_id.to_string()))?;
        let stamped = self.stamped_agent_ids(workspace_id).await;
        if !workspace.is_archived() && stamped.is_empty() {
            return Ok(workspace);
        }
        // Partial-failure retry: the workspace record may
        // already be active while stamped agents are still
        // archived (an earlier restore unarchived the record,
        // then failed partway through the agents). Do not
        // early-return success; complete the remaining
        // unarchives below.
        if workspace.is_agents_owned_worktree {
            if let Some(root) = &workspace.worktree_root {
                if !std::path::Path::new(root).exists() {
                    let (main_root, branch) = match (&workspace.main_repo_root, &workspace.branch)
                    {
                        (Some(m), Some(b)) => (m.clone(), b.clone()),
                        _ => {
                            return Err(AgentsError::Other(format!(
                                "workspace '{workspace_id}' worktree is missing and has no mainRepoRoot/branch to recreate from"
                            )))
                        }
                    };
                    let root_owned = root.clone();
                    tokio::task::spawn_blocking(move || {
                        let _ = git_text(&main_root, &["worktree", "prune"]);
                        git_text(&main_root, &["worktree", "add", &root_owned, &branch]).map(|_| ())
                    })
                    .await
                    .map_err(|e| AgentsError::Other(format!("worktree restore task: {e}")))??;
                    // Restore the relative cwd subpath inside the
                    // recreated checkout when it differs.
                    if workspace.cwd != *root {
                        let _ = std::fs::create_dir_all(&workspace.cwd);
                    }
                }
            }
        }
        let restored = if workspace.is_archived() {
            let workspace_id_owned = workspace_id.to_string();
            self.workspace_blocking(move |workspaces| {
                workspaces.unarchive_workspace(&workspace_id_owned)
            })
            .await?
        } else {
            workspace
        };
        self.unarchive_stamped_agents_with_hooks(workspace_id, true)
            .await?;
        if self.is_started() {
            self.observe_workspace(&restored).await;
        }
        Ok(restored)
    }

    /// Unarchive only the agents this workspace's archive stamped
    /// (rollback for an aborted archive; restore uses the same
    /// stamp set after recreating the worktree). A save failure
    /// partway leaves the remaining agents stamped, so a retry
    /// completes exactly those.
    async fn unarchive_stamped_agents(&self, workspace_id: &str) -> Result<()> {
        self.unarchive_stamped_agents_with_hooks(workspace_id, false)
            .await
    }

    async fn unarchive_stamped_agents_with_hooks(
        &self,
        workspace_id: &str,
        run_hooks: bool,
    ) -> Result<()> {
        for agent_id in self.stamped_agent_ids(workspace_id).await {
            if run_hooks {
                let (provider, handle) = {
                    let owned_id = agent_id.clone();
                    match self
                        .registry_read(move |registry| {
                            registry
                                .get(&owned_id)
                                .map(|r| (r.provider.clone(), r.persistence.clone()))
                        })
                        .await
                    {
                        Some(found) => found,
                        None => continue,
                    }
                };
                if let (Some(client), Some(handle)) =
                    (self.inner.providers.read().await.get(&provider), handle)
                {
                    // Native unarchive hook before resume;
                    // failure is logged, not fatal to the restore.
                    if let Err(e) = client.unarchive_native_session(&handle).await {
                        eprintln!("workspace restore: unarchive hook for {agent_id} failed: {e}");
                    }
                }
            }
            let owned_id = agent_id.clone();
            let bus = self.inner.bus.clone();
            self.registry_blocking(move |registry| -> Result<()> {
                if let Some(record) = registry.get_mut(&owned_id) {
                    record.archived_at = None;
                    label_remove_both(&mut record.labels, "archived-by-workspace");
                    record.touch();
                    let snapshot = record.clone();
                    registry.save(&snapshot)?;
                }
                bus.publish(CoreEvent::AgentState { agent_id: owned_id });
                Ok(())
            })
            .await?;
        }
        Ok(())
    }

    /// Read-only git snapshot for one workspace record. The git
    /// subprocess runs on a blocking thread; a missing workspace is
    /// an explicit error, a non-git cwd reports `is_git_repository:
    /// false` in the snapshot.
    pub async fn workspace_git_status(
        &self,
        workspace_id: &str,
    ) -> Result<crate::workspace_git::WorkspaceGitStatus> {
        let workspace = self
            .list_workspaces(true)
            .await
            .into_iter()
            .find(|w| w.workspace_id == workspace_id)
            .ok_or_else(|| AgentsError::WorkspaceNotFound(workspace_id.to_string()))?;
        let id = workspace.workspace_id.clone();
        let cwd = workspace.cwd.clone();
        let bus = self.inner.bus.clone();
        tokio::task::spawn_blocking(move || {
            // Host-only first publish; when the reference lookup
            // settles, the waiter republishes the enriched snapshot
            // as a git-status event.
            let waiter = forge_web_republish_waiter(bus, id.clone(), cwd.clone());
            crate::workspace_git::workspace_git_status_waiter(Some(id), &cwd, Some(waiter))
        })
        .await
        .map_err(|e| AgentsError::Other(format!("workspace git status task: {e}")))?
    }

    // -- schedules -----------------------------------------------------------

    fn schedules_path(&self) -> PathBuf {
        self.home().join("schedules")
    }

    #[cfg(test)]
    fn schedule_file(&self, id: &str) -> PathBuf {
        self.schedules_path().join(format!("{id}.json"))
    }

    /// Cross-process flock for one schedule file, held across
    /// reload -> mutate -> rename so a secondary CLI/MCP edit
    /// and the daemon tick (or two CLI edits) cannot lose each
    /// other's changes by persisting a stale whole-file copy.
    /// Synchronous: callers run this (with the read/mutate/
    /// persist it guards) inside `spawn_blocking`, because the
    /// flock wait polls with `thread::sleep` for up to 10s and
    /// a wedged external holder must not pin a runtime thread
    /// (tick/mutate/delete all serialize through here).
    fn acquire_schedule_file_lock(dir: &Path, id: &str) -> Result<agents_fs::file_lock::FileLock> {
        validate_schedule_id(id)?;
        let path = agents_fs::file_lock::lock_path_for(&dir.join(format!("{id}.json")));
        agents_fs::file_lock::FileLock::acquire(&path, std::time::Duration::from_secs(10))
            .map_err(AgentsError::from)
    }

    /// Fresh on-disk copy of one schedule. Missing file is
    /// `None`; a corrupt file is an error, never a silent
    /// not-found that a later write would paper over.
    /// Synchronous file IO: async callers run this inside
    /// `spawn_blocking`.
    fn read_schedule_file_at(dir: &Path, id: &str) -> Result<Option<Schedule>> {
        validate_schedule_id(id)?;
        match crate::read_to_string_capped(
            &dir.join(format!("{id}.json")),
            crate::MAX_STATE_FILE_BYTES,
        ) {
            Ok(text) => {
                let schedule: Schedule = serde_json::from_str(&text)?;
                if schedule.id != id {
                    return Err(AgentsError::Other(format!(
                        "schedule file {id}.json holds record '{}'; refusing to use or overwrite it",
                        schedule.id
                    )));
                }
                Ok(Some(schedule))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    #[cfg(test)]
    fn read_schedule_file(&self, id: &str) -> Result<Option<Schedule>> {
        Self::read_schedule_file_at(&self.schedules_path(), id)
    }

    /// Atomic write + fsync of one schedule record.
    /// Synchronous file IO: async callers run this inside
    /// `spawn_blocking`.
    fn persist_schedule_at(dir: &Path, schedule: &Schedule) -> Result<()> {
        validate_schedule_id(&schedule.id)?;
        write_json_atomic(&dir.join(format!("{}.json", schedule.id)), schedule)
    }

    #[cfg(test)]
    fn persist_schedule(&self, schedule: &Schedule) -> Result<()> {
        Self::persist_schedule_at(&self.schedules_path(), schedule)
    }

    /// Forced reload from disk (start, `reload_state`): always
    /// re-reads and re-parses, and re-arms the tick fingerprint
    /// from the state it parsed.
    async fn load_schedules(&self) -> Result<()> {
        let mut io = self.inner.schedules_io.lock().await;
        self.load_schedules_locked(&mut io, true).await
    }

    /// [`Self::load_schedules`] with `schedules_io` already
    /// held. The stat fingerprint + directory scan + read/parse
    /// of every schedule file run on the blocking pool (this
    /// runs on every 15s tick, plus start/reload, and must not
    /// pin an async worker); `schedules_io` stays held across
    /// the await so no in-process writer can interleave, and
    /// the map swap is the only part under the map lock.
    ///
    /// Unless `force`, a fingerprint matching the last
    /// successful load skips the read/parse entirely: the map
    /// already holds exactly what those files parse to (plus
    /// any in-process writes since, which only move the map
    /// ahead of disk). The fingerprint is taken before parsing
    /// and stored only on success, so an external edit landing
    /// mid-parse changes the next tick's fingerprint and is
    /// re-read then instead of being marked seen; a failed
    /// load clears it so the next tick retries the parse
    /// instead of skipping on a stale match.
    async fn load_schedules_locked(&self, io: &mut ScheduleIoState, force: bool) -> Result<()> {
        let dir = self.schedules_path();
        let expected = if force { None } else { io.loaded_fingerprint };
        let loaded = tokio::task::spawn_blocking(move || {
            let fingerprint = schedules_disk_fingerprint(&dir);
            if expected == Some(fingerprint) {
                return Ok(None);
            }
            Self::load_schedules_from_dir(&dir).map(|map| Some((fingerprint, map)))
        })
        .await
        .map_err(|e| AgentsError::Other(format!("schedule load task failed: {e}")));
        match loaded {
            Ok(Ok(Some((fingerprint, map)))) => {
                *self.inner.schedules.lock().await = map;
                io.loaded_fingerprint = Some(fingerprint);
                Ok(())
            }
            Ok(Ok(None)) => Ok(()),
            Ok(Err(e)) => {
                io.loaded_fingerprint = None;
                Err(e)
            }
            Err(e) => {
                io.loaded_fingerprint = None;
                Err(e)
            }
        }
    }

    /// Synchronous scan of the schedules directory into a
    /// fresh map; see [`Self::load_schedules_locked`].
    fn load_schedules_from_dir(dir: &Path) -> Result<HashMap<String, Schedule>> {
        let mut map = HashMap::new();
        if dir.exists() {
            for entry in std::fs::read_dir(dir)? {
                // A skipped schedule file must never be silent:
                // the schedule simply not firing is otherwise
                // indistinguishable from it never existing. The
                // file is left in place for the operator to fix;
                // other schedules still load.
                let entry = match entry {
                    Ok(entry) => entry,
                    Err(e) => {
                        eprintln!(
                            "warning: skipping unreadable schedule entry in {}: {e}",
                            dir.display()
                        );
                        continue;
                    }
                };
                if entry.path().extension().and_then(|e| e.to_str()) != Some("json") {
                    continue;
                }
                let text = match crate::read_to_string_capped(
                    &entry.path(),
                    crate::MAX_STATE_FILE_BYTES,
                ) {
                    Ok(text) => text,
                    Err(e) => {
                        eprintln!(
                            "warning: skipping unreadable schedule file {}: {e}",
                            entry.path().display()
                        );
                        continue;
                    }
                };
                match serde_json::from_str::<Schedule>(&text) {
                    Ok(mut schedule) => {
                        // Identity + cadence/target validation on
                        // load: a mismatched stem, a duplicate id,
                        // a legacy non-UTC timezone, everyMs=0, or
                        // an invalid cron must quarantine (warn +
                        // skip, file left in place), never fire at
                        // the wrong time, spin due-immediately, or
                        // silently never fire.
                        // A non-UTF-8 stem previously read as ""
                        // and matched an empty-id record, loading
                        // a schedule under the empty id. Neither
                        // side may be empty/non-UTF-8.
                        let entry_path = entry.path();
                        let Some(stem) = entry_path
                            .file_stem()
                            .and_then(|s| s.to_str())
                            .filter(|stem| !stem.is_empty())
                        else {
                            eprintln!(
                                "warning: skipping schedule file {}: file name is not a valid schedule id",
                                agents_text::log_sanitize::sanitize_log_field(
                                    &entry.path().display().to_string(),
                                )
                            );
                            continue;
                        };
                        if stem != schedule.id || schedule.id.is_empty() {
                            eprintln!(
                                "warning: skipping schedule file {}: record id '{}' does not match file name",
                                agents_text::log_sanitize::sanitize_log_field(
                                    &entry.path().display().to_string(),
                                ),
                                agents_text::log_sanitize::sanitize_log_field(&schedule.id)
                            );
                            continue;
                        }
                        if map.contains_key(&schedule.id) {
                            eprintln!(
                                "warning: skipping duplicate schedule file {} for id '{}'",
                                agents_text::log_sanitize::sanitize_log_field(
                                    &entry.path().display().to_string(),
                                ),
                                agents_text::log_sanitize::sanitize_log_field(&schedule.id)
                            );
                            continue;
                        }
                        if let Err(e) = schedule
                            .cadence
                            .validate()
                            .and_then(|()| schedule.target.validate())
                        {
                            eprintln!(
                                "warning: skipping invalid schedule file {}: {e}",
                                agents_text::log_sanitize::sanitize_log_field(
                                    &entry.path().display().to_string(),
                                )
                            );
                            continue;
                        }
                        // Settle in memory: seed the durable run
                        // counter from the retained history for
                        // records written before it existed, mark
                        // a cap-reached legacy record completed,
                        // and recompute nextRunAt from the
                        // baseline, so listings report the
                        // effective state; the next persist writes
                        // it back.
                        schedule.normalize_loaded_history();
                        let from = schedule.baseline();
                        schedule.refresh_completion(from);
                        map.insert(schedule.id.clone(), schedule);
                    }
                    Err(e) => {
                        eprintln!(
                            "warning: skipping malformed schedule file {}: {e}",
                            entry.path().display()
                        );
                    }
                }
            }
        }
        Ok(map)
    }

    pub async fn create_schedule(
        &self,
        prompt: String,
        cadence: ScheduleCadence,
        target: ScheduleTarget,
    ) -> Result<Schedule> {
        self.create_schedule_detailed(prompt, cadence, target, None, None)
            .await
    }

    /// Create with the optional display name / run cap persisted
    /// in the same write (MCP `schedule_create` name/maxRuns).
    pub async fn create_schedule_detailed(
        &self,
        prompt: String,
        cadence: ScheduleCadence,
        target: ScheduleTarget,
        name: Option<String>,
        max_runs: Option<u32>,
    ) -> Result<Schedule> {
        self.require_writable("create_schedule")?;
        validate_schedule_prompt(&prompt)?;
        validate_schedule_name(name.as_deref())?;
        target.validate_admission()?;
        // An `agent` target must name an existing agent now, not
        // fail every run later. A secondary/unstarted core may
        // hold a stale registry (the daemon created the agent
        // after this process loaded), so re-read the records
        // without migration before refusing; the primary's live
        // registry is authoritative and never reloaded.
        if let ScheduleTarget::Agent { agent_id } = &target {
            let exists = {
                let owned_id = agent_id.clone();
                self.registry_read(move |registry| registry.get(&owned_id).is_some())
                    .await
            };
            if !exists && !matches!(self.start_mode(), Some(StartMode::Primary)) {
                let _ = self
                    .registry_blocking(|registry| registry.load_from_disk_without_migration())
                    .await;
            }
            // A schedule targeting an archived agent could only
            // fail every run (archived agents take no turn), so
            // refuse it at creation like a missing target. A
            // target archived *after* creation fails its runs
            // with `agent_archived` instead of running.
            let archived = {
                let owned_id = agent_id.clone();
                self.registry_read(move |registry| {
                    registry.get(&owned_id).map(|record| record.is_archived())
                })
                .await
            }
            .ok_or_else(|| AgentsError::AgentNotFound(agent_id.clone()))?;
            if archived {
                return Err(AgentsError::AgentArchived(agent_id.clone()));
            }
        }
        let mut schedule = Schedule::new(prompt, cadence, target)?;
        schedule.name = name;
        schedule.max_runs = max_runs;
        // Settle at creation: maxRuns=0 completes without ever
        // firing, otherwise nextRunAt is computed from creation.
        let created_at = schedule.created_at;
        schedule.refresh_completion(created_at);
        crate::schedule::validate_schedule_admission(&schedule)?;
        self.create_schedule_record(schedule).await
    }

    /// Persist a settled new schedule and insert it into the
    /// map. `schedules_io` serializes in-process writers for
    /// the whole operation, but the map lock is only held for
    /// the taken-id snapshot and the final insert: holding it
    /// across the cross-process flock wait (up to 10s behind a
    /// wedged external holder) blocked list/get for no reason.
    /// The id pick, flock, duplicate re-check, and persist run
    /// on the blocking pool; the snapshot cannot go stale
    /// in-process because every map writer holds
    /// `schedules_io`, and an external creator racing the same
    /// id is caught by the file re-check under the flock.
    async fn create_schedule_record(&self, mut schedule: Schedule) -> Result<Schedule> {
        let _io = self.inner.schedules_io.lock().await;
        let taken: HashSet<String> = self.inner.schedules.lock().await.keys().cloned().collect();
        let dir = self.schedules_path();
        let schedule = tokio::task::spawn_blocking(move || {
            // 8-hex ids collide by birthday; retry instead of
            // failing the create, and check the in-memory map
            // too (a file deleted externally must not let
            // insert silently overwrite a live schedule).
            let first = schedule.id.clone();
            let mut first = Some(first);
            let picked = crate::ids::fresh_schedule_id(
                |id| taken.contains(id) || dir.join(format!("{id}.json")).exists(),
                || first.take().unwrap_or_else(crate::ids::new_schedule_id),
            );
            let Some(id) = picked else {
                return Err(AgentsError::Other(
                    "could not allocate a unique schedule id".to_string(),
                ));
            };
            schedule.id = id;
            let _lock = Self::acquire_schedule_file_lock(&dir, &schedule.id)?;
            if taken.contains(&schedule.id) || dir.join(format!("{}.json", schedule.id)).exists() {
                return Err(AgentsError::Other(format!(
                    "schedule '{}' already exists",
                    schedule.id
                )));
            }
            Self::persist_schedule_at(&dir, &schedule)?;
            Ok(schedule)
        })
        .await
        .map_err(|e| AgentsError::Other(format!("schedule create task failed: {e}")))??;
        self.inner
            .schedules
            .lock()
            .await
            .insert(schedule.id.clone(), schedule.clone());
        Ok(schedule)
    }

    /// All schedules in deterministic order: creation time,
    /// then id. The backing map's iteration order changes per
    /// process, which reshuffled CLI/daemon/MCP listings (and
    /// same-tick firing order in `due_schedules`) between runs.
    pub async fn list_schedules(&self) -> Vec<Schedule> {
        let mut schedules: Vec<Schedule> = self
            .inner
            .schedules
            .lock()
            .await
            .values()
            .cloned()
            .collect();
        sort_schedules(&mut schedules);
        schedules
    }

    pub async fn get_schedule(&self, id: &str) -> Option<Schedule> {
        self.inner.schedules.lock().await.get(id).cloned()
    }

    async fn mutate_schedule<F>(&self, id: &str, mutate: F) -> Result<Schedule>
    where
        F: FnOnce(&mut Schedule) -> Result<()> + Send + 'static,
    {
        self.require_writable("mutate_schedule")?;
        validate_schedule_id(id)?;
        // Serialize against this process's tick/load and, via
        // the file flock, against other processes: the mutation
        // applies to the freshest on-disk record, so a CLI pause
        // cannot be overwritten by the daemon persisting its
        // stale in-memory copy (and vice versa). The flock wait
        // + read + persist (atomic write, fsync) run on the
        // blocking pool with `schedules_io` held across the
        // await, so ordering is unchanged and no async worker
        // is pinned.
        let _io = self.inner.schedules_io.lock().await;
        let dir = self.schedules_path();
        let id_owned = id.to_string();
        let stored = tokio::task::spawn_blocking(move || -> Result<Option<Schedule>> {
            let _lock = Self::acquire_schedule_file_lock(&dir, &id_owned)?;
            let mut stored = match Self::read_schedule_file_at(&dir, &id_owned)? {
                Some(schedule) => schedule,
                None => return Ok(None),
            };
            mutate(&mut stored)?;
            stored.updated_at = Utc::now();
            Self::persist_schedule_at(&dir, &stored)?;
            Ok(Some(stored))
        })
        .await
        .map_err(|e| AgentsError::Other(format!("schedule mutate task failed: {e}")))??;
        match stored {
            Some(stored) => {
                self.inner
                    .schedules
                    .lock()
                    .await
                    .insert(id.to_string(), stored.clone());
                Ok(stored)
            }
            None => {
                self.inner.schedules.lock().await.remove(id);
                Err(AgentsError::ScheduleNotFound(id.to_string()))
            }
        }
    }

    pub async fn pause_schedule(&self, id: &str) -> Result<Schedule> {
        self.mutate_schedule(id, |s| {
            s.pause(Utc::now());
            Ok(())
        })
        .await
    }

    pub async fn resume_schedule(&self, id: &str) -> Result<Schedule> {
        self.mutate_schedule(id, |s| {
            s.resume(Utc::now());
            Ok(())
        })
        .await
    }

    pub async fn update_schedule(&self, id: &str, update: ScheduleUpdate) -> Result<Schedule> {
        // Blank name is refused before the record is touched
        // (clearing is `Some(None)`); same admission rule as
        // create, on every surface.
        if let Some(name) = &update.name {
            validate_schedule_name(name.as_deref())?;
        }
        if let Some(cadence) = &update.cadence {
            cadence.validate()?;
        }
        if let Some(prompt) = update.prompt.as_deref() {
            validate_schedule_prompt(prompt)?;
        }
        self.mutate_schedule(id, |s| {
            // Settles cap transitions (lowering to/below the
            // count completes, raising on a completed schedule
            // reactivates), resets the baseline on a cadence
            // change, and recomputes nextRunAt.
            s.apply_update(update, Utc::now());
            crate::schedule::validate_schedule_admission(s)?;
            Ok(())
        })
        .await
    }

    pub async fn delete_schedule(&self, id: &str) -> Result<()> {
        self.require_writable("delete_schedule")?;
        validate_schedule_id(id)?;
        // Flock wait + durable remove on the blocking pool,
        // `schedules_io` held across the await (see
        // `mutate_schedule`).
        let _io = self.inner.schedules_io.lock().await;
        let dir = self.schedules_path();
        let id_owned = id.to_string();
        let removed = tokio::task::spawn_blocking(move || -> Result<bool> {
            let _lock = Self::acquire_schedule_file_lock(&dir, &id_owned)?;
            let path = dir.join(format!("{id_owned}.json"));
            if !path.exists() {
                return Ok(false);
            }
            agents_fs::atomic_file::remove_file_durable(&path)?;
            Ok(true)
        })
        .await
        .map_err(|e| AgentsError::Other(format!("schedule delete task failed: {e}")))??;
        self.inner.schedules.lock().await.remove(id);
        if removed {
            Ok(())
        } else {
            Err(AgentsError::ScheduleNotFound(id.to_string()))
        }
    }

    /// Primary-start repair: a run left `Running` by a crashed
    /// process will never settle. Mark it failed/interrupted
    /// (it counts as an attempted run toward maxRuns — provider
    /// work may already have happened, so silently refiring
    /// could duplicate it) instead of leaving it Running forever.
    async fn repair_interrupted_schedule_runs(&self, now: DateTime<Utc>) {
        let ids: Vec<String> = self
            .inner
            .schedules
            .lock()
            .await
            .values()
            .filter(|s| {
                s.runs
                    .iter()
                    .any(|r| r.status == ScheduleRunStatus::Running)
            })
            .map(|s| s.id.clone())
            .collect();
        for id in ids {
            // Flock wait + reload + persist on the blocking
            // pool, `schedules_io` held across the await (see
            // `mutate_schedule`); the map insert stays here.
            let _io = self.inner.schedules_io.lock().await;
            let dir = self.schedules_path();
            let repaired = tokio::task::spawn_blocking(move || {
                let Ok(_lock) = Self::acquire_schedule_file_lock(&dir, &id) else {
                    eprintln!("warning: schedule {id} repair lock failed");
                    return None;
                };
                let mut stored = match Self::read_schedule_file_at(&dir, &id) {
                    Ok(Some(stored)) => stored,
                    Ok(None) => return None,
                    Err(e) => {
                        eprintln!("warning: schedule {id} repair reload failed: {e}");
                        return None;
                    }
                };
                let mut repaired = false;
                for run in &mut stored.runs {
                    if run.status == ScheduleRunStatus::Running {
                        run.status = ScheduleRunStatus::Failed;
                        run.ended_at = Some(now);
                        run.error =
                            Some("interrupted: daemon restarted before the run completed".into());
                        repaired = true;
                    }
                }
                if !repaired {
                    return None;
                }
                stored.updated_at = now;
                // From the baseline, so nextRunAt stays the actual
                // due instant (possibly past: catch-up coalesces).
                let from = stored.baseline();
                stored.refresh_completion(from);
                if let Err(e) = Self::persist_schedule_at(&dir, &stored) {
                    eprintln!("warning: schedule {id} repair persist failed: {e}");
                }
                Some(stored)
            })
            .await
            .ok()
            .flatten();
            if let Some(stored) = repaired {
                self.inner
                    .schedules
                    .lock()
                    .await
                    .insert(stored.id.clone(), stored);
            }
        }
    }

    /// Delete run-claim files older than a week: claims only
    /// dedupe the exact `scheduled_for` they name, and the
    /// schedule's next run has long moved past them; without
    /// pruning a minutely cron leaves ~1440 files a day forever.
    async fn prune_schedule_claims(&self, now: DateTime<Utc>) {
        // Directory scan + durable removes on the blocking
        // pool: the tick must not pin an async worker on it.
        let dir = self.schedules_path();
        let _ =
            tokio::task::spawn_blocking(move || Self::prune_schedule_claims_at(&dir, now)).await;
    }

    fn prune_schedule_claims_at(dir: &Path, now: DateTime<Utc>) {
        let claims = dir.join(".claims");
        let Ok(entries) = std::fs::read_dir(&claims) else {
            return;
        };
        let cutoff = now.timestamp() - 7 * 24 * 60 * 60;
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().to_string();
            let Some(ts) = name
                .strip_suffix(".lock")
                .and_then(|stem| stem.rsplit('-').next())
                .and_then(|ts| ts.parse::<i64>().ok())
            else {
                continue;
            };
            if ts < cutoff {
                let _ = agents_fs::atomic_file::remove_file_durable(&entry.path());
            }
        }
    }

    /// Fire every schedule due at `now`: reload from disk first
    /// when it changed (cross-process creation/edit/delete;
    /// stat fingerprint skips the reparse when unchanged),
    /// claim each due run with a
    /// create-new claim file so two cores on one home cannot
    /// double-fire, record the run, then execute it.
    pub async fn tick_schedules(&self, now: DateTime<Utc>) {
        // Firing schedules is primary-daemon work; a secondary or
        // read-only core never ticks (its explicit schedule edits
        // are picked up by the daemon's next tick).
        if matches!(
            self.start_mode(),
            Some(StartMode::Secondary) | Some(StartMode::ReadOnly)
        ) {
            return;
        }
        // A tick admitted before stop must not claim/fire
        // after stop returns; capture the epoch and recheck
        // at claim persist, fire, and outcome merge below.
        let Some(generation) = self.schedule_tick_generation() else {
            return;
        };
        // Reload only when the schedules directory changed
        // since the last load (stat fingerprint; an external
        // create/edit/delete is seen this tick, an unchanged
        // directory skips re-parsing every file), and prune
        // run claims at most hourly instead of scanning the
        // claims directory on every tick.
        let prune_claims = {
            let mut io = self.inner.schedules_io.lock().await;
            let _ = self.load_schedules_locked(&mut io, false).await;
            io.take_claims_prune(std::time::Instant::now())
        };
        if prune_claims {
            self.prune_schedule_claims(now).await;
        }
        for due in self.due_schedules(now).await {
            if self
                .inner
                .schedule_running
                .lock()
                .unwrap()
                .contains(&due.id)
            {
                continue;
            }
            // Bound concurrent schedule provider runs, and
            // take the permit BEFORE claiming/recording the
            // run: a claimed Running run queued behind the
            // semaphore that never started would be settled
            // interrupted by restart repair and count toward
            // maxRuns without ever firing. No permit = leave
            // the schedule due for the next tick (15s), no
            // claim, no run record, no queued task.
            static SCHEDULE_RUNS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);
            let Ok(permit) = SCHEDULE_RUNS.try_acquire() else {
                break;
            };
            // Re-read under the file flock and re-check due-ness
            // on the fresh record: a pause/update/delete that
            // landed after the load above (CLI/MCP, another
            // process) wins over this tick, and the run record
            // merges into the fresh copy instead of persisting
            // the stale loaded one over that edit. The whole
            // claim (flock wait, reload, claim file, persist)
            // runs on the blocking pool with `schedules_io`
            // held across the await, so ordering against
            // in-process writers is unchanged and no async
            // worker is pinned; the permit above is still taken
            // before any claim is recorded.
            let claimed = {
                let _io = self.inner.schedules_io.lock().await;
                let dir = self.schedules_path();
                let due_id = due.id.clone();
                let running = self.inner.schedule_running.clone();
                // Weak for the generation recheck: the claim
                // must not keep a dropped core alive, and a
                // gone core reads as a superseded epoch.
                let weak = self.downgrade();
                let outcome = tokio::task::spawn_blocking(move || {
                    let Ok(_lock) = Self::acquire_schedule_file_lock(&dir, &due_id) else {
                        return ScheduleBlockingOutcome::Skip;
                    };
                    let fresh = match Self::read_schedule_file_at(&dir, &due_id) {
                        Ok(Some(fresh)) => fresh,
                        Ok(None) => return ScheduleBlockingOutcome::Remove,
                        Err(e) => {
                            eprintln!("warning: schedule {due_id} reload failed: {e}");
                            return ScheduleBlockingOutcome::Skip;
                        }
                    };
                    let from = fresh.baseline();
                    let Some(scheduled_for) = fresh.next_run_after(from) else {
                        // Cap reached / expired: settle status to
                        // completed instead of leaving it active.
                        let mut fresh = fresh;
                        fresh.refresh_completion(from);
                        let _ = Self::persist_schedule_at(&dir, &fresh);
                        return ScheduleBlockingOutcome::Refresh(fresh);
                    };
                    if scheduled_for > now {
                        return ScheduleBlockingOutcome::Refresh(fresh);
                    }
                    let claims = dir.join(".claims");
                    // A symlinked or uncreatable claims dir
                    // skips this tick like a failed claim
                    // create did; never claim through a link.
                    if agents_fs::ensure_private_dir(&claims).is_err() {
                        return ScheduleBlockingOutcome::Skip;
                    }
                    let claim =
                        claims.join(format!("{}-{}.lock", fresh.id, scheduled_for.timestamp()));
                    let try_claim = |claim: &Path| {
                        std::fs::OpenOptions::new()
                            .write(true)
                            .create_new(true)
                            .open(claim)
                    };
                    if let Err(e) = try_claim(&claim) {
                        // Claim creation and the run persist both happen
                        // under this schedule's flock, which we now hold:
                        // a claim with no persisted run for its
                        // `scheduled_for` is orphaned by a crash/kill/
                        // ENOSPC between claim and persist, not a live
                        // peer. Reclaim it instead of wedging the
                        // schedule until the 7-day prune. A persisted
                        // run for this instant means it really fired.
                        let already_recorded =
                            fresh.runs.iter().any(|r| r.scheduled_for == scheduled_for);
                        if e.kind() != std::io::ErrorKind::AlreadyExists
                            || already_recorded
                            || agents_fs::atomic_file::remove_file_durable(&claim).is_err()
                            || try_claim(&claim).is_err()
                        {
                            return ScheduleBlockingOutcome::Skip;
                        }
                        eprintln!(
                            "warning: schedule {} reclaimed orphaned run claim for {scheduled_for}",
                            fresh.id
                        );
                    }
                    if !running.lock().unwrap().insert(fresh.id.clone()) {
                        let _ = agents_fs::atomic_file::remove_file_durable(&claim);
                        return ScheduleBlockingOutcome::Skip;
                    }
                    // Drop guard: a panic/abort in the run task must
                    // not leave the id in `schedule_running` forever,
                    // wedging every later tick of this schedule.
                    let running_guard = ScheduleRunningGuard {
                        set: running,
                        id: fresh.id.clone(),
                    };
                    let run_id = schedule_run_id(&fresh.id, scheduled_for);
                    let mut stored = fresh;
                    stored.last_run_at = Some(now);
                    stored.updated_at = now;
                    // Record before refreshing: the durable counter
                    // includes this run (history trims to the newest
                    // MAX_SCHEDULE_RUNS_KEPT), so a cap above the
                    // history bound still completes — the final run
                    // settles the schedule completed at claim time,
                    // since the cap counts attempted runs.
                    stored.record_run(ScheduleRun {
                        id: run_id.clone(),
                        scheduled_for,
                        started_at: Some(now),
                        ended_at: None,
                        status: ScheduleRunStatus::Running,
                        agent_id: None,
                        output: None,
                        error: None,
                    });
                    stored.refresh_completion(now);
                    let generation_current = AgentsCore::from_weak(&weak)
                        .is_some_and(|core| core.schedule_generation_current(generation));
                    if !generation_current {
                        // Stop landed during claim: do not record
                        // or fire this run after stop returns.
                        let _ = agents_fs::atomic_file::remove_file_durable(&claim);
                        drop(running_guard);
                        return ScheduleBlockingOutcome::Skip;
                    }
                    if let Err(e) = Self::persist_schedule_at(&dir, &stored) {
                        // Never fire a run we could not record, and
                        // never leave the claim behind: either would
                        // wedge (or duplicate) this scheduled instant.
                        // The next tick retries from the on-disk record.
                        eprintln!(
                            "warning: schedule {} persist failed, run not fired: {e}",
                            stored.id
                        );
                        let _ = agents_fs::atomic_file::remove_file_durable(&claim);
                        drop(running_guard);
                        return ScheduleBlockingOutcome::Skip;
                    }
                    ScheduleBlockingOutcome::Claimed(stored, run_id, running_guard)
                })
                .await
                .unwrap_or(ScheduleBlockingOutcome::Skip);
                match outcome {
                    ScheduleBlockingOutcome::Claimed(stored, run_id, running_guard) => {
                        self.inner
                            .schedules
                            .lock()
                            .await
                            .insert(stored.id.clone(), stored.clone());
                        Some((stored, run_id, running_guard))
                    }
                    ScheduleBlockingOutcome::Refresh(fresh) => {
                        self.inner
                            .schedules
                            .lock()
                            .await
                            .insert(fresh.id.clone(), fresh);
                        None
                    }
                    ScheduleBlockingOutcome::Remove => {
                        self.inner.schedules.lock().await.remove(&due.id);
                        None
                    }
                    ScheduleBlockingOutcome::Skip => None,
                }
            };
            let Some((schedule, run_id, running_guard)) = claimed else {
                continue;
            };
            let permit = permit;
            // Weak: a claimed run that has not started yet must
            // not keep a dropped core alive or fire after the
            // embedder dropped it. Like stop-before-fire, the
            // run stays Running for next start's repair.
            let weak = self.downgrade();
            tokio::spawn(async move {
                let _running_guard = running_guard;
                // Permit was acquired before the claim (see
                // tick loop); held for the whole run.
                let _permit = permit;
                let Some(core) = AgentsCore::from_weak(&weak) else {
                    return;
                };
                if !core.schedule_generation_current(generation) {
                    // Stop before fire: leave the run Running;
                    // next start's repair settles it interrupted
                    // instead of firing/merging after stop.
                    return;
                }
                let outcome: Result<String> = async {
                    match &schedule.target {
                        ScheduleTarget::Agent { agent_id } => {
                            core.run_agent(agent_id, &schedule.prompt).await?;
                            Ok(agent_id.clone())
                        }
                        ScheduleTarget::NewAgent {
                            provider,
                            cwd,
                            model,
                            mode_id,
                            thinking_option_id,
                            title,
                            provider_options,
                            feature_values,
                            system_prompt,
                            mcp_servers,
                        } => {
                            // Every documented target config field
                            // reaches the run's agent. Legacy
                            // `featureValues` fold under explicit
                            // `providerOptions` (options win per
                            // key, objects deep-merge), matching
                            // `foldFeatureValues`; the merged map
                            // is what persists on the agent record.
                            let record = core
                                .create_agent(AgentSessionConfig {
                                    provider: provider.clone(),
                                    cwd: cwd.clone(),
                                    model: model.clone(),
                                    mode_id: mode_id.clone(),
                                    thinking_option_id: thinking_option_id.clone(),
                                    system_prompt: system_prompt.clone(),
                                    provider_options: crate::provider::merge_provider_options(
                                        feature_values.as_ref(),
                                        provider_options.as_ref(),
                                    ),
                                    mcp_servers: mcp_servers.clone(),
                                    title: title
                                        .clone()
                                        .filter(|t| !t.trim().is_empty())
                                        .or_else(|| schedule.name.clone())
                                        .or_else(|| Some(format!("schedule {}", schedule.id))),
                                    ..Default::default()
                                })
                                .await?;
                            core.run_agent(&record.id, &schedule.prompt).await?;
                            Ok(record.id)
                        }
                    }
                }
                .await;
                if !core.schedule_generation_current(generation) {
                    // Stop during the run: no outcome merge
                    // after stop returns. The run stays Running
                    // for next start's interrupted-run repair.
                    return;
                }
                // Merge the outcome into the freshest record
                // under the flock: edits made while the run
                // executed survive, and a schedule deleted
                // mid-run is not resurrected by this persist.
                // Flock wait + reload + persist run on the
                // blocking pool with `schedules_io` held across
                // the await; the map update stays here.
                {
                    let _io = core.inner.schedules_io.lock().await;
                    let dir = core.schedules_path();
                    let schedule_id = schedule.id.clone();
                    let settled = match &outcome {
                        Ok(agent_id) => {
                            (ScheduleRunStatus::Succeeded, Some(agent_id.clone()), None)
                        }
                        Err(e) => (ScheduleRunStatus::Failed, None, Some(e.to_string())),
                    };
                    let outcome = tokio::task::spawn_blocking(move || {
                        let _lock = match Self::acquire_schedule_file_lock(&dir, &schedule_id) {
                            Ok(lock) => lock,
                            Err(e) => {
                                eprintln!(
                                    "warning: schedule {schedule_id} completion lock failed: {e}"
                                );
                                return ScheduleBlockingOutcome::Skip;
                            }
                        };
                        match Self::read_schedule_file_at(&dir, &schedule_id) {
                            Ok(Some(mut stored)) => {
                                if let Some(run) = stored.runs.iter_mut().find(|r| r.id == run_id) {
                                    run.ended_at = Some(Utc::now());
                                    run.status = settled.0;
                                    run.agent_id = settled.1;
                                    run.error = settled.2;
                                    crate::schedule::Schedule::bound_run_error(&mut run.error);
                                }
                                stored.updated_at = Utc::now();
                                // From the baseline (claim time, or
                                // a mid-run resume/cadence-update
                                // reset), not completion time, so
                                // nextRunAt is the actual due
                                // instant.
                                let from = stored.baseline();
                                stored.refresh_completion(from);
                                match Self::persist_schedule_at(&dir, &stored) {
                                    Ok(()) => ScheduleBlockingOutcome::Refresh(stored),
                                    Err(e) => {
                                        // Memory must not diverge from
                                        // disk: keep/reload the stored
                                        // record instead of inserting
                                        // the unpersisted outcome.
                                        eprintln!(
                                            "warning: schedule {} persist failed: {e}",
                                            stored.id
                                        );
                                        match Self::read_schedule_file_at(&dir, &stored.id) {
                                            Ok(Some(on_disk)) => {
                                                ScheduleBlockingOutcome::Refresh(on_disk)
                                            }
                                            _ => ScheduleBlockingOutcome::Skip,
                                        }
                                    }
                                }
                            }
                            Ok(None) => ScheduleBlockingOutcome::Remove,
                            Err(e) => {
                                eprintln!(
                                    "warning: schedule {schedule_id} completion reload failed: {e}"
                                );
                                ScheduleBlockingOutcome::Skip
                            }
                        }
                    })
                    .await
                    .unwrap_or(ScheduleBlockingOutcome::Skip);
                    match outcome {
                        ScheduleBlockingOutcome::Refresh(stored) => {
                            core.inner
                                .schedules
                                .lock()
                                .await
                                .insert(stored.id.clone(), stored);
                        }
                        ScheduleBlockingOutcome::Remove => {
                            core.inner.schedules.lock().await.remove(&schedule.id);
                        }
                        _ => {}
                    }
                }
                // `_running_guard` drops here (or on panic/abort),
                // freeing the schedule for its next tick.
            });
        }
    }

    /// Schedules due to fire at `now`, in the same deterministic
    /// order as `list_schedules` so same-tick firing order does
    /// not follow HashMap iteration.
    pub async fn due_schedules(&self, now: DateTime<Utc>) -> Vec<Schedule> {
        let mut due: Vec<Schedule> = self
            .inner
            .schedules
            .lock()
            .await
            .values()
            .filter(|s| {
                s.next_run_after(s.baseline())
                    .map(|n| n <= now)
                    .unwrap_or(false)
            })
            .cloned()
            .collect();
        sort_schedules(&mut due);
        due
    }

    // -- daemon config -------------------------------------------------------

    pub fn load_daemon_config(&self) -> Result<DaemonConfig> {
        self.inner.config_store.load_typed()
    }

    /// [`Self::load_daemon_config`] on the blocking pool, for
    /// async callers: a contended `config.json` flock / slow
    /// fsync elsewhere must not pin an async worker. The sync
    /// API stays for CLI/MCP/startup callers.
    pub async fn load_daemon_config_async(&self) -> Result<DaemonConfig> {
        self.inner.config_store.load_typed_async().await
    }

    /// Whole-file typed save. Prefer
    /// [`AgentsCore::update_daemon_config`]: a typed save
    /// materializes defaults into the file, while a store
    /// patch writes only the requested fields
    /// (docs/data-model.md §2).
    pub fn save_daemon_config(&self, config: &DaemonConfig) -> Result<()> {
        self.require_writable("save_daemon_config")?;
        self.inner.config_store.save_typed(config)
    }

    /// [`Self::save_daemon_config`] on the blocking pool.
    pub async fn save_daemon_config_async(&self, config: DaemonConfig) -> Result<()> {
        self.require_writable("save_daemon_config")?;
        self.inner.config_store.save_typed_async(config).await
    }

    /// Redacted config read view (`daemon.config.get`):
    /// secrets replaced, effective
    /// `relay.requireProtectedSecurity` mirrored, plus the
    /// startup-only paths pending a restart.
    pub fn daemon_config_view(&self) -> Result<ConfigView> {
        self.inner.config_store.get()
    }

    /// [`Self::daemon_config_view`] on the blocking pool.
    pub async fn daemon_config_view_async(&self) -> Result<ConfigView> {
        self.inner.config_store.get_async().await
    }

    /// Apply one sparse config patch (`daemon.config.update`)
    /// through the config store: only requested fields are
    /// written, `null` removes, lists replace whole, known
    /// fields are validated, and the result names the live
    /// paths applied vs the paths requiring a restart.
    pub fn update_daemon_config(&self, patch: &serde_json::Value) -> Result<ConfigPatchResult> {
        self.require_writable("update_daemon_config")?;
        self.inner.config_store.apply_patch(patch)
    }

    /// [`Self::update_daemon_config`] on the blocking pool.
    /// Callers serializing updates (the daemon's
    /// `config_update_lock`) keep holding their lock across
    /// this await, so update ordering is unchanged; only the
    /// flock wait + fsync move off the async worker.
    pub async fn update_daemon_config_async(
        &self,
        patch: serde_json::Value,
    ) -> Result<ConfigPatchResult> {
        self.require_writable("update_daemon_config")?;
        self.inner.config_store.apply_patch_async(patch).await
    }

    /// After a live provider-registry reload applied the
    /// stored `agents.providers`, advance the config store's
    /// launch snapshot so `daemon.config.get` stops reporting
    /// those paths restart-required.
    pub fn mark_provider_config_live_applied(&self) -> Result<()> {
        self.inner.config_store.mark_providers_live_applied()
    }

    /// [`Self::mark_provider_config_live_applied`] on the
    /// blocking pool.
    pub async fn mark_provider_config_live_applied_async(&self) -> Result<()> {
        self.inner
            .config_store
            .mark_providers_live_applied_async()
            .await
    }
}

/// Deterministic schedule order: creation time, then id (see
/// `list_schedules`).
fn sort_schedules(schedules: &mut [Schedule]) {
    schedules.sort_by(|a, b| {
        a.created_at
            .cmp(&b.created_at)
            .then_with(|| a.id.cmp(&b.id))
    });
}

/// Schedule ids become file names under `schedules/`, so an id
/// must be a single safe path component. Generated ids are 8 hex
/// chars; the wider alphanumeric/`-`/`_` set keeps hand-written
/// or legacy ids deletable while rejecting traversal (`../x`),
/// separators, dots, and empty ids.
fn validate_schedule_id(id: &str) -> Result<()> {
    if id.is_empty()
        || id.len() > 128
        || !id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return Err(AgentsError::InvalidConfig("invalid schedule id".into()));
    }
    Ok(())
}

/// Resolve a possibly-relative cwd to an absolute, lexically normalized
/// path (no symlink resolution, matching the TS daemon's `path.resolve`
/// semantics — see `docs/data-model.md`).
fn normalize_cwd(cwd: &str) -> String {
    let path = PathBuf::from(cwd);
    let absolute = if path.is_absolute() {
        path
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join(path)
    };
    let mut out = PathBuf::new();
    for component in absolute.components() {
        use std::path::Component::*;
        match component {
            CurDir => {}
            ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out.to_string_lossy().into_owned()
}

/// Join an agent system prompt with configured appends
/// (`daemon.appendSystemPrompt`): non-empty parts in order,
/// blank-line separated. `None` when every part is empty/absent.
fn compose_system_prompt<'a>(
    base: Option<&str>,
    appends: impl IntoIterator<Item = Option<&'a str>>,
) -> Option<String> {
    let mut parts: Vec<&str> = Vec::new();
    if let Some(base) = base.map(str::trim).filter(|s| !s.is_empty()) {
        parts.push(base);
    }
    for append in appends {
        if let Some(append) = append.map(str::trim).filter(|s| !s.is_empty()) {
            parts.push(append);
        }
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join("\n\n"))
    }
}

/// Run git through the bounded, neutralized runner; stdout text
/// or an error carrying stderr.
pub(crate) fn git_text(cwd: &str, args: &[&str]) -> Result<String> {
    let owned: Vec<String> = args.iter().map(|a| a.to_string()).collect();
    let mut cmd = crate::subprocess::BoundedCommand::new("git", &owned);
    cmd.cwd = Some(PathBuf::from(cwd));
    cmd.git_priority = Some(crate::subprocess::GitPriority::High);
    let out = crate::subprocess::run_bounded(cmd)
        .map_err(|e| AgentsError::Other(format!("git {}: {e}", args.join(" "))))?;
    // Truncated stdout is never a usable answer (a partial
    // worktree/status listing would be parsed as complete),
    // even when git exited successfully.
    if out.stdout_truncated {
        return Err(AgentsError::Other(format!(
            "git {} failed: stdout truncated (exceeded output cap)",
            args.first().copied().unwrap_or("")
        )));
    }
    if out.status.success() {
        Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
    } else {
        Err(AgentsError::Other(
            String::from_utf8_lossy(&out.stderr).trim().to_string(),
        ))
    }
}

/// `git worktree add` for the native path. Returns
/// (path, branch, base_branch, main_repo_root).
/// Resolve config `worktrees.root`: absent/null is
/// `<home>/worktrees`; a relative root resolves against the
/// core home (never the process cwd, which differs between
/// the daemon and a CLI invocation); blank, tilde, or
/// non-string roots are invalid config, not a silent
/// cwd-relative or literal-`~` checkout root.
fn resolve_worktrees_root(
    home: &std::path::Path,
    root: Option<&serde_json::Value>,
) -> Result<PathBuf> {
    match root {
        None | Some(serde_json::Value::Null) => Ok(home.join("worktrees")),
        Some(serde_json::Value::String(root)) => {
            if root.trim().is_empty() {
                return Err(AgentsError::InvalidConfig(
                    "worktrees.root must not be empty; omit it for <home>/worktrees".into(),
                ));
            }
            if root == "~" || root.starts_with("~/") || root.starts_with("~\\") {
                return Err(AgentsError::InvalidConfig(format!(
                    "worktrees.root {root:?} is not expanded by agents; \
                     pass an absolute path or a home-relative path"
                )));
            }
            let path = PathBuf::from(root);
            Ok(if path.is_absolute() {
                path
            } else {
                home.join(path)
            })
        }
        Some(_) => Err(AgentsError::InvalidConfig(
            "worktrees.root must be a string or null".into(),
        )),
    }
}

/// Path for `slug` under the worktrees `root`, contained:
/// the slug is re-validated (a leading slash must never make
/// the join absolute), every component must be a plain name,
/// and any existing ancestor symlink must still resolve
/// inside the canonical root — `root/a` symlinked outside
/// must not let slug `a/b` escape.
fn contained_worktree_path(root: &std::path::Path, slug: &str) -> Result<PathBuf> {
    if !crate::workspace::is_valid_branch_slug(slug) {
        return Err(AgentsError::InvalidConfig(format!(
            "invalid worktree slug '{slug}'"
        )));
    }
    let path = root.join(slug);
    if !path.starts_with(root) || path == root {
        return Err(AgentsError::InvalidConfig(format!(
            "worktree slug '{slug}' escapes the worktrees root"
        )));
    }
    if let Ok(canonical_root) = std::fs::canonicalize(root) {
        let mut ancestor = path.as_path();
        while let Some(parent) = ancestor.parent() {
            if parent == root {
                break;
            }
            ancestor = parent;
            if let Ok(resolved) = std::fs::canonicalize(ancestor) {
                if !resolved.starts_with(&canonical_root) {
                    return Err(AgentsError::InvalidConfig(format!(
                        "worktree slug '{slug}' escapes the worktrees root through a symlink"
                    )));
                }
                break;
            }
        }
    }
    Ok(path)
}

fn native_worktree_add(
    cwd: &str,
    root: &std::path::Path,
    slug: &str,
    ref_name: Option<&str>,
    action: &str,
    reuse_existing: bool,
) -> Result<(String, String, Option<String>, String)> {
    let toplevel = git_text(cwd, &["rev-parse", "--show-toplevel"]).map_err(|e| {
        AgentsError::InvalidConfig(format!("worktree cwd is not a git checkout: {e}"))
    })?;
    let common = git_text(cwd, &["rev-parse", "--git-common-dir"])?;
    let common_path = {
        let p = PathBuf::from(&common);
        if p.is_absolute() {
            p
        } else {
            PathBuf::from(&toplevel).join(p)
        }
    };
    let main_root = common_path
        .parent()
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_else(|| toplevel.clone());
    std::fs::create_dir_all(root)?;
    if reuse_existing {
        // Admitted-receipt retry: the interrupted attempt may
        // already have cut the worktree (crash between
        // `git worktree add` and the record save, or a second
        // process still finishing). Adopt the branch's
        // registered worktree under the worktrees root instead
        // of adding a duplicate; a branch that exists with no
        // worktree (add died midway) is checked out as-is.
        let branch = if action == "branch-off" {
            slug
        } else {
            ref_name.unwrap_or_default()
        };
        if let Ok(list) = git_text(&main_root, &["worktree", "list", "--porcelain"]) {
            let mut current_path: Option<String> = None;
            for line in list.lines() {
                if let Some(path) = line.strip_prefix("worktree ") {
                    current_path = Some(path.to_string());
                } else if line == format!("branch refs/heads/{branch}") {
                    if let Some(path) = current_path.take() {
                        if std::path::Path::new(&path).starts_with(root)
                            && std::path::Path::new(&path).exists()
                        {
                            let base = (action == "branch-off")
                                .then(|| ref_name.unwrap_or("HEAD").to_string());
                            return Ok((path, branch.to_string(), base, main_root));
                        }
                    }
                }
            }
        }
        if action == "branch-off"
            && git_text(
                &main_root,
                &["rev-parse", "--verify", &format!("refs/heads/{slug}")],
            )
            .is_ok()
        {
            // Our branch, no worktree yet: check it out at the
            // first free slug path below via the checkout arm.
            let mut path = contained_worktree_path(root, slug)?;
            let mut suffix = 2;
            while path.exists() {
                path = contained_worktree_path(root, &format!("{slug}-{suffix}"))?;
                suffix += 1;
            }
            let path_str = path.to_string_lossy().into_owned();
            git_text(&main_root, &["worktree", "add", &path_str, slug])
                .map_err(|e| map_worktree_error(e, slug))?;
            return Ok((
                path_str,
                slug.to_string(),
                Some(ref_name.unwrap_or("HEAD").to_string()),
                main_root,
            ));
        }
    }
    let mut path = contained_worktree_path(root, slug)?;
    let mut suffix = 2;
    while path.exists() {
        path = contained_worktree_path(root, &format!("{slug}-{suffix}"))?;
        suffix += 1;
    }
    let path_str = path.to_string_lossy().into_owned();
    let (branch, base) = if action == "branch-off" {
        let base_ref = ref_name.unwrap_or("HEAD");
        git_text(
            &main_root,
            &["rev-parse", "--verify", &format!("{base_ref}^{{commit}}")],
        )
        .map_err(|_| AgentsError::Other(format!("unknown_branch: '{base_ref}'")))?;
        git_text(
            &main_root,
            &["worktree", "add", "-b", slug, &path_str, base_ref],
        )
        .map_err(|e| map_worktree_error(e, slug))?;
        (slug.to_string(), Some(base_ref.to_string()))
    } else {
        let branch = ref_name.unwrap_or_default();
        git_text(
            &main_root,
            &["rev-parse", "--verify", &format!("refs/heads/{branch}")],
        )
        .map_err(|_| AgentsError::Other(format!("unknown_branch: '{branch}'")))?;
        git_text(&main_root, &["worktree", "add", &path_str, branch])
            .map_err(|e| map_worktree_error(e, branch))?;
        (branch.to_string(), None)
    };
    Ok((path_str, branch, base, main_root))
}

fn map_worktree_error(e: AgentsError, branch: &str) -> AgentsError {
    let msg = e.to_string();
    if msg.contains("already checked out")
        || msg.contains("already exists")
        || msg.contains("already used by worktree")
    {
        AgentsError::Other(format!("branch_already_checked_out: '{branch}': {msg}"))
    } else {
        e
    }
}

#[cfg(test)]
mod idle_collection_tests {
    use super::*;

    #[derive(Clone, Copy, PartialEq)]
    enum FakeCanStop {
        Allow,
        Veto,
        Error,
        Slow,
    }

    /// Shared, test-mutable session behaviour: `can_stop_runtime`
    /// outcome (plus a hook run inside the probe, to race the
    /// collector), session-side pending permission / wakeup, and
    /// close/interrupt observation.
    #[derive(Default)]
    struct FakeBehavior {
        can_stop: std::sync::Mutex<Option<FakeCanStop>>,
        on_can_stop: std::sync::Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
        pending_permission: AtomicBool,
        wakeup: AtomicBool,
        closed: AtomicBool,
        block_run: AtomicBool,
        run_started: AtomicBool,
        run_dropped: AtomicBool,
        interrupts: std::sync::atomic::AtomicUsize,
        archive_native_calls: std::sync::atomic::AtomicUsize,
        archive_native_fail: AtomicBool,
    }

    impl FakeBehavior {
        fn set_can_stop(&self, outcome: FakeCanStop) {
            *self.can_stop.lock().unwrap() = Some(outcome);
        }
    }

    struct FakeSession {
        flags: crate::provider::AgentCapabilityFlags,
        behavior: Arc<FakeBehavior>,
    }
    #[async_trait::async_trait]
    impl AgentSession for FakeSession {
        fn provider(&self) -> &str {
            "mock"
        }
        fn id(&self) -> Option<String> {
            Some("fake".into())
        }
        fn capabilities(&self) -> &crate::provider::AgentCapabilityFlags {
            &self.flags
        }
        async fn run(
            &self,
            _p: &str,
            _e: &crate::provider::AgentEventSink,
        ) -> Result<AgentRunResult> {
            if self.behavior.block_run.load(Ordering::SeqCst) {
                struct DropFlag(Arc<FakeBehavior>);
                impl Drop for DropFlag {
                    fn drop(&mut self) {
                        self.0.run_dropped.store(true, Ordering::SeqCst);
                    }
                }
                let _flag = DropFlag(self.behavior.clone());
                self.behavior.run_started.store(true, Ordering::SeqCst);
                std::future::pending::<()>().await;
            }
            Ok(AgentRunResult {
                session_id: "fake".into(),
                final_text: "ok".into(),
                usage: None,
                timeline: vec![],
                canceled: false,
                error: None,
                code: None,
            })
        }
        async fn start_turn(&self, _p: &str) -> Result<String> {
            Ok("t".into())
        }
        async fn steer_active_turn(&self, _p: &str, _t: &str) -> Result<bool> {
            Ok(false)
        }
        async fn interrupt(&self) -> Result<()> {
            self.behavior.interrupts.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        async fn close(&self) -> Result<()> {
            self.behavior.closed.store(true, Ordering::SeqCst);
            Ok(())
        }
        async fn get_runtime_info(&self) -> Result<RuntimeInfo> {
            Ok(RuntimeInfo {
                provider: "mock".into(),
                session_id: None,
                model: None,
                thinking_option_id: None,
                mode_id: None,
                extra: None,
            })
        }
        async fn get_available_modes(&self) -> Result<Vec<crate::AgentMode>> {
            Ok(["default", "plan"]
                .into_iter()
                .map(|id| crate::AgentMode {
                    id: id.into(),
                    label: id.into(),
                    description: None,
                    icon: None,
                    color_tier: None,
                    is_unattended: None,
                })
                .collect())
        }
        async fn get_current_mode(&self) -> Result<Option<String>> {
            Ok(None)
        }
        async fn set_mode(&self, _m: &str) -> Result<()> {
            Ok(())
        }
        async fn set_model(&self, _m: Option<&str>) -> Result<()> {
            Ok(())
        }
        fn get_pending_permissions(&self) -> Vec<crate::provider::AgentPermissionRequest> {
            if self.behavior.pending_permission.load(Ordering::SeqCst) {
                vec![crate::provider::AgentPermissionRequest {
                    id: "perm-1".into(),
                    provider: "mock".into(),
                    name: "Bash".into(),
                    kind: "tool".into(),
                    title: None,
                    description: None,
                    input: None,
                    detail: None,
                }]
            } else {
                vec![]
            }
        }
        fn has_pending_wakeup(&self) -> bool {
            self.behavior.wakeup.load(Ordering::SeqCst)
        }
        async fn can_stop_runtime(&self) -> Result<bool> {
            if let Some(hook) = self.behavior.on_can_stop.lock().unwrap().clone() {
                hook();
            }
            let outcome = self
                .behavior
                .can_stop
                .lock()
                .unwrap()
                .unwrap_or(FakeCanStop::Allow);
            match outcome {
                FakeCanStop::Allow => Ok(true),
                FakeCanStop::Veto => Ok(false),
                FakeCanStop::Error => Err(AgentsError::provider("mock", "can_stop probe failed")),
                FakeCanStop::Slow => {
                    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
                    Ok(true)
                }
            }
        }
        async fn respond_to_permission(
            &self,
            _r: &str,
            _x: AgentPermissionResponse,
        ) -> Result<Option<String>> {
            Ok(None)
        }
        fn describe_persistence(&self) -> Option<crate::PersistenceHandle> {
            None
        }
    }
    pub(super) struct FakeClient {
        flags: crate::provider::AgentCapabilityFlags,
        behavior: Arc<FakeBehavior>,
    }

    impl FakeClient {
        pub(super) fn new() -> Self {
            FakeClient {
                flags: Default::default(),
                behavior: Arc::new(FakeBehavior::default()),
            }
        }
        fn with_behavior(behavior: Arc<FakeBehavior>) -> Self {
            FakeClient {
                flags: Default::default(),
                behavior,
            }
        }
        fn session(&self) -> Arc<FakeSession> {
            Arc::new(FakeSession {
                flags: self.flags.clone(),
                behavior: self.behavior.clone(),
            })
        }
    }
    #[async_trait::async_trait]
    impl AgentClient for FakeClient {
        fn provider(&self) -> &str {
            "mock"
        }
        fn capabilities(&self) -> &crate::provider::AgentCapabilityFlags {
            &self.flags
        }
        async fn create_session(&self, _c: &AgentSessionConfig) -> Result<Arc<dyn AgentSession>> {
            Ok(self.session())
        }
        async fn resume_session(
            &self,
            _h: &crate::PersistenceHandle,
            _c: &AgentSessionConfig,
        ) -> Result<Arc<dyn AgentSession>> {
            Ok(self.session())
        }
        async fn archive_native_session(&self, _h: &crate::PersistenceHandle) -> Result<()> {
            self.behavior
                .archive_native_calls
                .fetch_add(1, Ordering::SeqCst);
            if self.behavior.archive_native_fail.load(Ordering::SeqCst) {
                return Err(AgentsError::provider("mock", "native archive failed"));
            }
            Ok(())
        }
        async fn fetch_catalog(&self) -> Result<crate::provider::ProviderCatalog> {
            Ok(crate::provider::ProviderCatalog {
                modes: ["default", "plan"]
                    .into_iter()
                    .map(|id| crate::AgentMode {
                        id: id.into(),
                        label: id.into(),
                        description: None,
                        icon: None,
                        color_tier: None,
                        is_unattended: None,
                    })
                    .collect(),
                ..Default::default()
            })
        }
        async fn is_available(&self) -> bool {
            true
        }
    }

    #[tokio::test]
    async fn blank_prompt_rejected_invalid_config_without_side_effects() {
        // Blank prompts are input validation, not a turn: both
        // entry points reject as InvalidConfig (wire
        // invalid_request / CLI exit 2) before any timeline row,
        // queue row, or receipt is written, and the agent still
        // runs a real prompt afterwards.
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(FakeClient::new())).await;
        core.start().await.unwrap();
        let record = core
            .create_agent(AgentSessionConfig {
                provider: "mock".into(),
                cwd: home.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        for blank in ["", "   ", "\n\t "] {
            let err = core.run_agent(&record.id, blank).await.unwrap_err();
            assert!(
                matches!(err, AgentsError::InvalidConfig(_)),
                "run_agent {blank:?}: {err:?}"
            );
            let err = match core
                .admit_message(
                    &record.id,
                    blank,
                    MessageSenderKind::Human,
                    None,
                    Some("blank-1"),
                )
                .await
            {
                Ok(_) => panic!("blank admit_message must reject"),
                Err(err) => err,
            };
            assert!(
                matches!(err, AgentsError::InvalidConfig(_)),
                "admit_message {blank:?}: {err:?}"
            );
        }
        assert!(core.fetch_timeline(&record.id, 0, 100).await.is_empty());
        assert!(core
            .queue_snapshot(&record.id)
            .await
            .unwrap()
            .messages
            .is_empty());
        // The message id was never claimed: a real prompt with
        // the same id admits and runs.
        let admission = core
            .admit_message(
                &record.id,
                "hello",
                MessageSenderKind::Human,
                None,
                Some("blank-1"),
            )
            .await
            .unwrap();
        admission.wait().await.unwrap();
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn blank_model_and_thinking_rejected_on_create_and_switch() {
        // Present-but-blank `model`/`thinkingOptionId` (and
        // switch `modeId`) are InvalidConfig on both admission
        // paths, with no record or queued switch left behind:
        // CLI/RPC previously stored `model: ""` on create and
        // queued it on switch, where MCP already rejected it.
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(FakeClient::new())).await;
        core.start().await.unwrap();
        let base = AgentSessionConfig {
            provider: "mock".into(),
            cwd: home.path().to_string_lossy().into_owned(),
            ..Default::default()
        };
        for (field, config) in [
            (
                "model",
                AgentSessionConfig {
                    model: Some(String::new()),
                    ..base.clone()
                },
            ),
            (
                "model",
                AgentSessionConfig {
                    model: Some("  ".into()),
                    ..base.clone()
                },
            ),
            (
                "thinkingOptionId",
                AgentSessionConfig {
                    thinking_option_id: Some(String::new()),
                    ..base.clone()
                },
            ),
            (
                "thinkingOptionId",
                AgentSessionConfig {
                    thinking_option_id: Some(" \t".into()),
                    ..base.clone()
                },
            ),
        ] {
            let err = core.create_agent(config).await.unwrap_err();
            assert!(
                matches!(&err, AgentsError::InvalidConfig(message) if message.contains(field)),
                "{field}: {err:?}"
            );
            assert_eq!(err.wire_code(), "invalid_request");
        }
        assert!(
            core.list_snapshots(true, true).is_empty(),
            "blank create left a record behind"
        );
        // Idempotent create validates before claiming, so the
        // key stays usable after a blank rejection.
        let err = core
            .create_agent_idempotent(
                AgentSessionConfig {
                    model: Some(" ".into()),
                    ..base.clone()
                },
                "blank-model-key",
            )
            .await
            .unwrap_err();
        assert!(matches!(err, AgentsError::InvalidConfig(_)), "{err:?}");
        let (record, duplicate) = core
            .create_agent_idempotent(base, "blank-model-key")
            .await
            .unwrap();
        assert!(!duplicate);
        for (field, settings) in [
            (
                "model",
                ProviderSwitchSettings {
                    model: Some(String::new()),
                    ..Default::default()
                },
            ),
            (
                "thinkingOptionId",
                ProviderSwitchSettings {
                    thinking_option_id: Some("  ".into()),
                    ..Default::default()
                },
            ),
            (
                "modeId",
                ProviderSwitchSettings {
                    mode_id: Some(" ".into()),
                    ..Default::default()
                },
            ),
        ] {
            let err = core
                .queue_provider_switch(
                    &record.id,
                    "mock",
                    settings,
                    "switch",
                    ProviderSwitchBehavior::Queue,
                )
                .await
                .unwrap_err();
            assert!(
                matches!(&err, AgentsError::InvalidConfig(message) if message.contains(field)),
                "{field}: {err:?}"
            );
        }
        assert!(
            core.queued_messages(&record.id).await.is_empty(),
            "blank switch was queued"
        );
        // A real switch still admits and runs afterwards.
        let receipt = core
            .queue_provider_switch(
                &record.id,
                "mock",
                ProviderSwitchSettings {
                    model: Some("m1".into()),
                    thinking_option_id: Some("high".into()),
                    ..Default::default()
                },
                "switch for real",
                ProviderSwitchBehavior::Queue,
            )
            .await
            .unwrap();
        assert!(!receipt.queued, "{receipt:?}");
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn idle_runtime_collected_after_timeout_and_toggle_disables() {
        let home = std::env::temp_dir().join(format!("agents-idle-{}", new_agent_id()));
        let core = AgentsCore::new(CoreConfig::new(home.clone()));
        core.register_provider(Arc::new(FakeClient::new())).await;
        core.start().await.unwrap();
        let record = core
            .create_agent(AgentSessionConfig {
                provider: "mock".into(),
                cwd: home.to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        core.run_agent(&record.id, "hi").await.unwrap();
        // Fresh activity: not collectible yet.
        assert!(core.collect_idle_runtimes(Utc::now()).await.is_empty());
        // Backdate activity past the 1h policy.
        {
            let owned_id = record.id.clone();
            core.registry_blocking(move |registry| {
                let r = registry.get_mut(&owned_id).unwrap();
                r.last_activity_at = Some(Utc::now() - chrono::Duration::hours(2));
                r.updated_at = Utc::now() - chrono::Duration::hours(2);
            })
            .await;
        }
        // Toggle off prevents collection.
        std::fs::write(
            home.join("config.json"),
            r#"{"agents":{"idleRuntimeCleanup":false}}"#,
        )
        .unwrap();
        assert!(core.collect_idle_runtimes(Utc::now()).await.is_empty());
        std::fs::remove_file(home.join("config.json")).unwrap();
        let collected = core.collect_idle_runtimes(Utc::now()).await;
        assert_eq!(collected, vec![record.id.clone()]);
        assert!(!core.inner.sessions.lock().await.contains_key(&record.id));
        // Record preserved for resume.
        assert!(core.snapshot(&record.id).is_some());
        core.stop().await.unwrap();
        let _ = std::fs::remove_dir_all(&home);
    }

    #[tokio::test]
    async fn aborted_run_agent_aborts_provider_and_settles_agent() {
        // Regression: dropping/aborting the run_agent future
        // detached the spawned provider task (JoinHandle drop
        // does not abort) and left the agent in `running`
        // forever. The turn guard must abort the provider run,
        // evict/close its session, and settle the agent to
        // `error` so a later turn can run.
        let home = tempfile::tempdir().unwrap();
        let behavior = Arc::new(FakeBehavior::default());
        behavior.block_run.store(true, Ordering::SeqCst);
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(FakeClient::with_behavior(behavior.clone())))
            .await;
        core.start().await.unwrap();
        let record = core
            .create_agent(AgentSessionConfig {
                provider: "mock".into(),
                cwd: home.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        let run = {
            let core = core.clone();
            let id = record.id.clone();
            tokio::spawn(async move { core.run_agent(&id, "block").await })
        };
        // Wait until the provider run is actually in flight.
        for _ in 0..200 {
            if behavior.run_started.load(Ordering::SeqCst)
                && core.snapshot(&record.id).unwrap().record.last_status == AgentStatus::Running
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(behavior.run_started.load(Ordering::SeqCst));
        run.abort();
        assert!(run.await.unwrap_err().is_cancelled());
        // Cleanup is async (spawned from Drop): poll for settle.
        let mut settled = None;
        for _ in 0..200 {
            let snapshot = core.snapshot(&record.id).unwrap();
            if snapshot.record.last_status == AgentStatus::Error
                && behavior.run_dropped.load(Ordering::SeqCst)
                && behavior.closed.load(Ordering::SeqCst)
            {
                settled = Some(snapshot);
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let settled = settled.expect("agent must settle to error after abort");
        assert_eq!(
            settled.record.last_error_code.as_deref(),
            Some("turn_aborted")
        );
        assert!(
            settled
                .record
                .last_error
                .as_deref()
                .is_some_and(|e| e.contains("aborted")),
            "{:?}",
            settled.record.last_error
        );
        assert!(!core.inner.sessions.lock().await.contains_key(&record.id));
        // Not stuck: the next turn runs on a fresh session.
        behavior.block_run.store(false, Ordering::SeqCst);
        let result = core.run_agent(&record.id, "again").await.unwrap();
        assert_eq!(result.final_text, "ok");
        assert_eq!(
            core.snapshot(&record.id).unwrap().record.last_status,
            AgentStatus::Idle
        );
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn drain_fails_closed_when_queue_persist_fails() {
        // A persist failure before dispatch must not dispatch:
        // the batch returns to a held queue instead of running
        // while its durable rows survive for a duplicate resubmit
        // after restart.
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(FakeClient::new())).await;
        core.start().await.unwrap();
        let record = core
            .create_agent(AgentSessionConfig {
                provider: "mock".into(),
                cwd: home.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        {
            let mut queues = core.inner.queues.lock().await;
            queues
                .entry(record.id.clone())
                .or_insert_with(MessageQueue::new)
                .admit(QueuedMessage {
                    message_id: "held-1".into(),
                    text: "do not run yet".into(),
                    sender: MessageSenderKind::Human,
                    behavior: ActiveTurnBehavior::Queue,
                    seq: 0,
                    provider_switch: None,
                    dispatching: false,
                    has_receipt: false,
                })
                .unwrap();
        }
        *core.inner.queue_store_error.lock().await = Some("simulated store failure".to_string());
        let generation = core.current_generation().unwrap();
        let err = core
            .drain_queue_locked(&record.id, generation)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("simulated store failure"), "{err}");
        let queued = core.queued_messages(&record.id).await;
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0].message_id, "held-1");
        assert!(core.fetch_timeline(&record.id, 0, 100).await.is_empty());
        core.stop().await.unwrap();
    }

    /// Started core with one idle agent backdated past the 1h
    /// policy, driven by `behavior`.
    async fn idle_fixture(behavior: Arc<FakeBehavior>) -> (AgentsCore, String, tempfile::TempDir) {
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(FakeClient::with_behavior(behavior)))
            .await;
        core.start().await.unwrap();
        let record = core
            .create_agent(AgentSessionConfig {
                provider: "mock".into(),
                cwd: home.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        core.run_agent(&record.id, "hi").await.unwrap();
        backdate(&core, &record.id, 2).await;
        (core, record.id, home)
    }

    async fn backdate(core: &AgentsCore, id: &str, hours: i64) {
        let owned_id = id.to_string();
        core.registry_blocking(move |registry| {
            let record = registry.get_mut(&owned_id).unwrap();
            record.last_activity_at = Some(Utc::now() - chrono::Duration::hours(hours));
            record.updated_at = Utc::now() - chrono::Duration::hours(hours);
        })
        .await;
    }

    #[tokio::test]
    async fn idle_can_stop_veto_and_error_block_then_fresh_hour() {
        for outcome in [FakeCanStop::Veto, FakeCanStop::Error] {
            let behavior = Arc::new(FakeBehavior::default());
            behavior.set_can_stop(outcome);
            let (core, id, _home) = idle_fixture(behavior.clone()).await;
            let now = Utc::now();
            assert!(core.collect_idle_runtimes(now).await.is_empty());
            assert!(!behavior.closed.load(Ordering::SeqCst));
            // Veto lifted: a fresh idle hour still has to pass.
            behavior.set_can_stop(FakeCanStop::Allow);
            assert!(
                core.collect_idle_runtimes(now + chrono::Duration::minutes(30))
                    .await
                    .is_empty(),
                "fresh hour after blocked sweep"
            );
            assert_eq!(
                core.collect_idle_runtimes(now + chrono::Duration::minutes(61))
                    .await,
                vec![id.clone()]
            );
            assert!(behavior.closed.load(Ordering::SeqCst));
            assert_eq!(behavior.interrupts.load(Ordering::SeqCst), 0);
            core.stop().await.unwrap();
        }
    }

    #[tokio::test]
    async fn idle_can_stop_timeout_retains_runtime() {
        let behavior = Arc::new(FakeBehavior::default());
        behavior.set_can_stop(FakeCanStop::Slow);
        let (core, id, _home) = idle_fixture(behavior.clone()).await;
        let now = Utc::now();
        let started = std::time::Instant::now();
        let collected = core
            .collect_idle_runtimes_with_can_stop_timeout(now, std::time::Duration::from_millis(50))
            .await;
        assert!(collected.is_empty());
        assert!(
            started.elapsed() < std::time::Duration::from_millis(350),
            "can_stop probe must be bounded: {:?}",
            started.elapsed()
        );
        assert!(!behavior.closed.load(Ordering::SeqCst));
        behavior.set_can_stop(FakeCanStop::Allow);
        assert_eq!(
            core.collect_idle_runtimes(now + chrono::Duration::minutes(61))
                .await,
            vec![id]
        );
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn idle_session_pending_permission_and_dispatching_block() {
        // Session-side pending permission (nothing core-side).
        let behavior = Arc::new(FakeBehavior::default());
        behavior.pending_permission.store(true, Ordering::SeqCst);
        let (core, id, _home) = idle_fixture(behavior.clone()).await;
        let now = Utc::now();
        assert!(core.collect_idle_runtimes(now).await.is_empty());
        behavior.pending_permission.store(false, Ordering::SeqCst);
        assert!(core
            .collect_idle_runtimes(now + chrono::Duration::minutes(30))
            .await
            .is_empty());
        assert_eq!(
            core.collect_idle_runtimes(now + chrono::Duration::minutes(61))
                .await,
            vec![id]
        );
        core.stop().await.unwrap();

        // A dispatching batch (already left the queue) blocks.
        let behavior = Arc::new(FakeBehavior::default());
        let (core, id, _home) = idle_fixture(behavior.clone()).await;
        core.inner.dispatching.lock().await.insert(
            id.clone(),
            vec![QueuedMessage {
                message_id: "m1".into(),
                text: "in flight".into(),
                sender: MessageSenderKind::Human,
                behavior: ActiveTurnBehavior::Queue,
                seq: 1,
                provider_switch: None,
                dispatching: true,
                has_receipt: false,
            }],
        );
        let now = Utc::now();
        assert!(core.collect_idle_runtimes(now).await.is_empty());
        assert!(!behavior.closed.load(Ordering::SeqCst));
        core.inner.dispatching.lock().await.remove(&id);
        assert_eq!(
            core.collect_idle_runtimes(now + chrono::Duration::minutes(61))
                .await,
            vec![id]
        );
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn idle_recursive_descendant_veto() {
        let behavior = Arc::new(FakeBehavior::default());
        let (core, parent, home) = idle_fixture(behavior.clone()).await;
        let cwd = home.path().to_string_lossy().into_owned();
        let child = core
            .create_agent(AgentSessionConfig {
                provider: "mock".into(),
                cwd: cwd.clone(),
                parent_agent_id: Some(parent.clone()),
                // No finish-notification turns racing the sweeps.
                notify_on_finish: Some(false),
                ..Default::default()
            })
            .await
            .unwrap();
        core.run_agent(&child.id, "hi").await.unwrap();
        let grandchild = core
            .create_agent(AgentSessionConfig {
                provider: "mock".into(),
                cwd,
                parent_agent_id: Some(child.id.clone()),
                notify_on_finish: Some(false),
                ..Default::default()
            })
            .await
            .unwrap();
        core.run_agent(&grandchild.id, "hi").await.unwrap();
        // Child idle but fresh; grandchild working. Only the
        // recursive descendant can block the parent.
        {
            let owned_id = grandchild.id.clone();
            core.registry_blocking(move |registry| {
                registry.get_mut(&owned_id).unwrap().last_status = AgentStatus::Running;
            })
            .await;
        }
        backdate(&core, &parent, 2).await;
        let now = Utc::now();
        assert!(core.collect_idle_runtimes(now).await.is_empty());
        assert!(!behavior.closed.load(Ordering::SeqCst));
        {
            let owned_id = grandchild.id.clone();
            core.registry_blocking(move |registry| {
                registry.get_mut(&owned_id).unwrap().last_status = AgentStatus::Idle;
            })
            .await;
        }
        assert!(
            core.collect_idle_runtimes(now + chrono::Duration::minutes(30))
                .await
                .is_empty(),
            "fresh hour after descendant block"
        );
        let collected = core
            .collect_idle_runtimes(now + chrono::Duration::minutes(61))
            .await;
        assert!(collected.contains(&parent), "{collected:?}");
        core.stop().await.unwrap();
    }

    // Multi-thread: the can_stop hook blocks on the runtime to
    // admit work mid-probe, like a concurrent admission would.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn idle_revalidates_in_op_lock_without_interrupt() {
        // Work admitted during the can_stop probe (after the
        // first eligibility check) is caught by the in-lock
        // revalidation: no close, no interrupt.
        let behavior = Arc::new(FakeBehavior::default());
        let (core, id, _home) = idle_fixture(behavior.clone()).await;
        {
            let core = core.clone();
            let id = id.clone();
            let once = Arc::new(AtomicBool::new(false));
            *behavior.on_can_stop.lock().unwrap() = Some(Arc::new(move || {
                if once.swap(true, Ordering::SeqCst) {
                    return;
                }
                // Synchronous stand-in for a prompt admission
                // racing the sweep: a dispatching batch appears.
                let core = core.clone();
                let id = id.clone();
                tokio::task::block_in_place(|| {
                    tokio::runtime::Handle::current().block_on(async {
                        core.inner.dispatching.lock().await.insert(
                            id,
                            vec![QueuedMessage {
                                message_id: "race".into(),
                                text: "admitted mid-probe".into(),
                                sender: MessageSenderKind::Human,
                                behavior: ActiveTurnBehavior::Queue,
                                seq: 1,
                                provider_switch: None,
                                dispatching: true,
                                has_receipt: false,
                            }],
                        );
                    })
                });
            }));
        }
        let now = Utc::now();
        assert!(core.collect_idle_runtimes(now).await.is_empty());
        assert!(!behavior.closed.load(Ordering::SeqCst));
        assert_eq!(behavior.interrupts.load(Ordering::SeqCst), 0);
        assert!(core.inner.sessions.lock().await.contains_key(&id));
        core.inner.dispatching.lock().await.remove(&id);
        *behavior.on_can_stop.lock().unwrap() = None;
        assert_eq!(
            core.collect_idle_runtimes(now + chrono::Duration::minutes(61))
                .await,
            vec![id]
        );
        assert_eq!(behavior.interrupts.load(Ordering::SeqCst), 0);
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn idle_op_lock_contention_blocks_without_interrupt() {
        let behavior = Arc::new(FakeBehavior::default());
        let (core, id, _home) = idle_fixture(behavior.clone()).await;
        let lock = core.agent_op_lock(&id).await;
        let guard = lock.lock().await;
        let now = Utc::now();
        assert!(core.collect_idle_runtimes(now).await.is_empty());
        assert!(!behavior.closed.load(Ordering::SeqCst));
        assert_eq!(behavior.interrupts.load(Ordering::SeqCst), 0);
        drop(guard);
        // Contention was protected work: fresh hour applies.
        assert!(core
            .collect_idle_runtimes(now + chrono::Duration::minutes(30))
            .await
            .is_empty());
        assert_eq!(
            core.collect_idle_runtimes(now + chrono::Duration::minutes(61))
                .await,
            vec![id]
        );
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn idle_toggle_reread_mid_sweep_keeps_idle_clock() {
        let behavior = Arc::new(FakeBehavior::default());
        let (core, id, home) = idle_fixture(behavior.clone()).await;
        {
            let config_path = home.path().join("config.json");
            let once = Arc::new(AtomicBool::new(false));
            *behavior.on_can_stop.lock().unwrap() = Some(Arc::new(move || {
                if once.swap(true, Ordering::SeqCst) {
                    return;
                }
                std::fs::write(&config_path, r#"{"agents":{"idleRuntimeCleanup":false}}"#).unwrap();
            }));
        }
        let now = Utc::now();
        assert!(core.collect_idle_runtimes(now).await.is_empty());
        assert!(!behavior.closed.load(Ordering::SeqCst));
        // Re-enabling keeps the existing idle timestamp: no
        // fresh hour was started by the disabled sweep.
        std::fs::remove_file(home.path().join("config.json")).unwrap();
        *behavior.on_can_stop.lock().unwrap() = None;
        assert_eq!(core.collect_idle_runtimes(now).await, vec![id]);
        core.stop().await.unwrap();
    }

    struct FailingCatalogClient;
    #[async_trait::async_trait]
    impl AgentClient for FailingCatalogClient {
        fn provider(&self) -> &str {
            "failing"
        }
        fn capabilities(&self) -> &crate::provider::AgentCapabilityFlags {
            // Leaked once for the test process; flags are inert.
            static FLAGS: std::sync::OnceLock<crate::provider::AgentCapabilityFlags> =
                std::sync::OnceLock::new();
            FLAGS.get_or_init(Default::default)
        }
        async fn create_session(&self, _c: &AgentSessionConfig) -> Result<Arc<dyn AgentSession>> {
            Err(AgentsError::ProviderUnavailable("failing".into()))
        }
        async fn resume_session(
            &self,
            _h: &crate::PersistenceHandle,
            _c: &AgentSessionConfig,
        ) -> Result<Arc<dyn AgentSession>> {
            Err(AgentsError::ProviderUnavailable("failing".into()))
        }
        async fn fetch_catalog(&self) -> Result<crate::provider::ProviderCatalog> {
            Err(AgentsError::provider("failing", "catalog boom"))
        }
        async fn is_available(&self) -> bool {
            false
        }
    }

    #[tokio::test]
    async fn provider_catalogs_degrade_per_provider() {
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(FakeClient::new())).await;
        core.register_provider(Arc::new(FailingCatalogClient)).await;
        let entries = core.provider_catalogs(None).await.unwrap();
        assert_eq!(entries.len(), 2);
        let failing = entries.iter().find(|e| e.provider == "failing").unwrap();
        assert!(!failing.available);
        assert!(failing.models.is_empty() && failing.modes.is_empty());
        assert!(failing.error.as_deref().unwrap().contains("catalog boom"));
        // Capabilities ride the wire even when the catalog
        // probe degraded; the JSON key is camelCase and a
        // diagnostic-only entry omits it entirely.
        assert!(failing.capabilities.is_some());
        let mock = entries.iter().find(|e| e.provider == "mock").unwrap();
        assert!(mock.capabilities.is_some());
        assert!(mock.error.is_none());
        assert!(mock.modes.iter().any(|m| m.id == "plan"));
        assert!(matches!(
            core.provider_catalogs(Some("disabled-or-unknown")).await,
            Err(AgentsError::ProviderUnavailable(_))
        ));
    }

    struct SlowCatalogClient;
    #[async_trait::async_trait]
    impl AgentClient for SlowCatalogClient {
        fn provider(&self) -> &str {
            "slow"
        }
        fn capabilities(&self) -> &crate::provider::AgentCapabilityFlags {
            static FLAGS: std::sync::OnceLock<crate::provider::AgentCapabilityFlags> =
                std::sync::OnceLock::new();
            FLAGS.get_or_init(Default::default)
        }
        async fn create_session(&self, _c: &AgentSessionConfig) -> Result<Arc<dyn AgentSession>> {
            Err(AgentsError::ProviderUnavailable("slow".into()))
        }
        async fn resume_session(
            &self,
            _h: &crate::PersistenceHandle,
            _c: &AgentSessionConfig,
        ) -> Result<Arc<dyn AgentSession>> {
            Err(AgentsError::ProviderUnavailable("slow".into()))
        }
        async fn fetch_catalog(&self) -> Result<crate::provider::ProviderCatalog> {
            tokio::time::sleep(std::time::Duration::from_millis(400)).await;
            Ok(crate::provider::ProviderCatalog {
                models: vec![crate::provider::AgentModelDefinition {
                    provider: "slow".into(),
                    id: "slow-1".into(),
                    aliases: None,
                    is_selectable: None,
                    label: "Slow 1".into(),
                    description: None,
                    is_default: Some(true),
                    context_window_max_tokens: None,
                    thinking_options: None,
                    default_thinking_option_id: None,
                    legacy: None,
                }],
                ..Default::default()
            })
        }
        async fn is_available(&self) -> bool {
            true
        }
    }

    #[tokio::test]
    async fn schedule_tick_claims_only_with_a_run_permit() {
        // 5 due schedules, runs block forever: at most the 4
        // permit holders may be claimed/recorded Running.
        // The rest stay due with no claim and no run record,
        // so restart repair cannot settle a never-started
        // run interrupted or count it toward maxRuns.
        // (The semaphore is process-wide; parallel tests may
        // hold permits, so assert the bound, not exactly 4.)
        let behavior = Arc::new(FakeBehavior::default());
        let (core, id, _home) = idle_fixture(behavior.clone()).await;
        behavior.block_run.store(true, Ordering::SeqCst);
        let mut ids = Vec::new();
        for _ in 0..5 {
            let schedule = core
                .create_schedule(
                    "blocked hi".into(),
                    ScheduleCadence::Every { every_ms: 1_000 },
                    ScheduleTarget::Agent {
                        agent_id: id.clone(),
                    },
                )
                .await
                .unwrap();
            ids.push(schedule.id);
        }
        core.tick_schedules(Utc::now() + chrono::Duration::seconds(2))
            .await;
        let mut recorded = 0;
        for schedule_id in &ids {
            recorded += core.get_schedule(schedule_id).await.unwrap().runs.len();
        }
        assert!(recorded <= 4, "claimed {recorded} runs past the permit cap");
        assert!(recorded < 5, "an unpermitted schedule was claimed");
        let _ = core.stop().await;
    }

    #[tokio::test]
    async fn archived_agent_rejects_run_admit_switch_and_schedule_target() {
        let behavior = Arc::new(FakeBehavior::default());
        let (core, id, _home) = idle_fixture(behavior).await;
        // Created while active; archived before it fires.
        let schedule = core
            .create_schedule(
                "scheduled hi".into(),
                ScheduleCadence::Every { every_ms: 1_000 },
                ScheduleTarget::Agent {
                    agent_id: id.clone(),
                },
            )
            .await
            .unwrap();
        core.archive_agent(&id).await.unwrap();
        core.tick_schedules(Utc::now() + chrono::Duration::seconds(2))
            .await;
        for _ in 0..100 {
            if core.inner.schedule_running.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        let fired = core.get_schedule(&schedule.id).await.unwrap();
        assert_eq!(fired.runs.len(), 1, "run recorded, not silently skipped");
        assert!(
            fired.runs[0]
                .id
                .starts_with(&format!("run-{}-", schedule.id)),
            "run id carries the schedule id: {}",
            fired.runs[0].id
        );
        assert_eq!(fired.runs[0].status, ScheduleRunStatus::Failed);
        assert!(
            fired.runs[0]
                .error
                .as_deref()
                .is_some_and(|e| e.contains("archived")),
            "run error: {:?}",
            fired.runs[0].error
        );
        // Direct turn.
        assert!(matches!(
            core.run_agent(&id, "again").await,
            Err(AgentsError::AgentArchived(ref a)) if a == &id
        ));
        // Prompt admission (before any receipt claim / queueing).
        assert!(matches!(
            core.admit_message(
                &id,
                "again",
                MessageSenderKind::Human,
                None,
                Some("archived-msg-1"),
            )
            .await,
            Err(AgentsError::AgentArchived(ref a)) if a == &id
        ));
        assert!(
            core.queued_messages(&id).await.is_empty(),
            "archived admission must not queue"
        );
        // Provider switch keeps its block, now typed.
        assert!(matches!(
            core.queue_provider_switch(
                &id,
                "mock",
                ProviderSwitchSettings::default(),
                "switch",
                ProviderSwitchBehavior::Queue,
            )
            .await,
            Err(AgentsError::AgentArchived(ref a)) if a == &id
        ));
        // A schedule targeting the archived agent is refused at
        // creation instead of failing every run.
        assert!(matches!(
            core.create_schedule(
                "hi".into(),
                ScheduleCadence::Every { every_ms: 60_000 },
                ScheduleTarget::Agent {
                    agent_id: id.clone(),
                },
            )
            .await,
            Err(AgentsError::AgentArchived(ref a)) if a == &id
        ));
        assert_eq!(core.list_schedules().await.len(), 1);
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn archive_native_hook_best_effort_only_with_handle_and_client() {
        let behavior = Arc::new(FakeBehavior::default());
        let (core, id, home) = idle_fixture(behavior.clone()).await;
        // No persistence handle: the hook is not called.
        core.archive_agent(&id).await.unwrap();
        assert_eq!(behavior.archive_native_calls.load(Ordering::SeqCst), 0);
        // With a handle, a failing hook is logged, not fatal:
        // the record still archives.
        let record = core
            .create_agent(AgentSessionConfig {
                provider: "mock".into(),
                cwd: home.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        {
            let owned_id = record.id.clone();
            core.registry_blocking(move |registry| {
                registry.get_mut(&owned_id).unwrap().persistence = Some(crate::PersistenceHandle {
                    provider: "mock".into(),
                    session_id: "native-1".into(),
                    native_handle: None,
                    metadata: None,
                });
            })
            .await;
        }
        behavior.archive_native_fail.store(true, Ordering::SeqCst);
        let archived = core.archive_agent(&record.id).await.unwrap();
        assert!(archived.archived_at.is_some());
        assert_eq!(behavior.archive_native_calls.load(Ordering::SeqCst), 1);
        // Re-archiving retries the idempotent hook.
        behavior.archive_native_fail.store(false, Ordering::SeqCst);
        core.archive_agent(&record.id).await.unwrap();
        assert_eq!(behavior.archive_native_calls.load(Ordering::SeqCst), 2);
        // No registered client for the provider: no call, still ok.
        core.inner.providers.write().await.unregister("mock");
        core.archive_agent(&record.id).await.unwrap();
        assert_eq!(behavior.archive_native_calls.load(Ordering::SeqCst), 2);
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn jsonl_fallback_fetch_merges_disk_rows_after_append() {
        // New process on the JSONL fallback: the first append
        // creates a mirror holding only that row; fetch must
        // still serve the pre-restart on-disk rows merged in.
        let behavior = Arc::new(FakeBehavior::default());
        let (core, id, _home) = idle_fixture(behavior).await;
        #[cfg(feature = "sqlite")]
        {
            *core.inner.sqlite_timeline.lock().await = None;
        }
        core.inner.projections.lock().await.remove(&id);
        for (seq, text) in [(1u64, "old one"), (2, "old two")] {
            let mut item = TimelineItem::new(
                Some("t0".into()),
                TimelineKind::AssistantMessage {
                    message_id: format!("old-{seq}"),
                    text: text.into(),
                },
            );
            item.seq = seq;
            core.inner.timelines.append(&id, &item).unwrap();
        }
        core.append_timeline_item(
            &id,
            TimelineItem::new(
                Some("t1".into()),
                TimelineKind::AssistantMessage {
                    message_id: "new-1".into(),
                    text: "new row".into(),
                },
            ),
        )
        .await;
        let (page, _) = core.fetch_timeline_page(&id, 0, 10).await;
        assert_eq!(
            page.iter().map(|r| r.seq).collect::<Vec<_>>(),
            vec![1, 2, 3],
            "page merges disk + mirror"
        );
        let (after, _) = core.fetch_timeline_page(&id, 1, 10).await;
        assert_eq!(after.iter().map(|r| r.seq).collect::<Vec<_>>(), vec![2, 3]);
        let wire = core
            .fetch_timeline_wire(&id, serde_json::json!({"direction": "tail", "limit": 10}))
            .await;
        let wire_seqs: Vec<u64> = wire["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["seq"].as_u64().unwrap())
            .collect();
        assert_eq!(wire_seqs, vec![1, 2, 3], "wire fallback merges too");
        assert_eq!(wire["window"]["minSeq"], 1);
        assert_eq!(wire["window"]["maxSeq"], 3);
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn jsonl_fallback_concurrent_appends_keep_unique_ordered_seqs() {
        // JSONL fallback with pre-existing durable rows: many
        // concurrent first appends for one agent must seed
        // exactly once and land with unique seqs in file order
        // (per-agent lock), while another agent appends in
        // parallel on its own sequence. Folded updates (same
        // tool call_id) stay one row under concurrency.
        let behavior = Arc::new(FakeBehavior::default());
        let (core, id, _home) = idle_fixture(behavior).await;
        #[cfg(feature = "sqlite")]
        {
            *core.inner.sqlite_timeline.lock().await = None;
        }
        core.inner.projections.lock().await.remove(&id);
        for seq in 1..=5u64 {
            let mut item = TimelineItem::new(
                Some("t0".into()),
                TimelineKind::AssistantMessage {
                    message_id: format!("old-{seq}"),
                    text: format!("old {seq}"),
                },
            );
            item.seq = seq;
            core.inner.timelines.append(&id, &item).unwrap();
        }
        let core = Arc::new(core);
        let mut tasks = Vec::new();
        for i in 0..16 {
            let core = core.clone();
            let id = id.clone();
            tasks.push(tokio::spawn(async move {
                core.append_timeline_item(
                    &id,
                    TimelineItem::new(
                        Some("t1".into()),
                        TimelineKind::AssistantMessage {
                            message_id: format!("new-{i}"),
                            text: format!("new {i}"),
                        },
                    ),
                )
                .await;
            }));
        }
        for i in 0..4 {
            let core = core.clone();
            tasks.push(tokio::spawn(async move {
                core.append_timeline_item(
                    "other-agent",
                    TimelineItem::new(
                        Some("t1".into()),
                        TimelineKind::ToolCall {
                            call_id: "call-1".into(),
                            name: "shell".into(),
                            input: None,
                            status: Some(if i == 3 { "completed" } else { "running" }.into()),
                            error: None,
                        },
                    ),
                )
                .await;
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
        // File order is seq order, seqs unique and gapless
        // after the seed.
        let raw = std::fs::read_to_string(core.inner.timelines.path_for(&id)).unwrap();
        let file_seqs: Vec<u64> = raw
            .lines()
            .map(|line| {
                serde_json::from_str::<serde_json::Value>(line).unwrap()["seq"]
                    .as_u64()
                    .unwrap()
            })
            .collect();
        assert_eq!(file_seqs, (1..=21).collect::<Vec<_>>());
        let mirror = core.timeline_snapshot(&id).await;
        let mut mirror_seqs: Vec<u64> = mirror.iter().map(|r| r.seq).collect();
        mirror_seqs.sort_unstable();
        assert_eq!(mirror_seqs, (6..=21).collect::<Vec<_>>());
        // The other agent's four tool-call updates folded into
        // one mirror row on its own sequence.
        let other = core.timeline_snapshot("other-agent").await;
        assert_eq!(other.len(), 1, "{other:?}");
        assert_eq!(other[0].seq, 1);
        assert_eq!(core.inner.timelines.max_seq("other-agent").unwrap(), 1);
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn provider_catalogs_timeout_per_provider_and_reread_live() {
        let home = tempfile::tempdir().unwrap();
        std::fs::write(
            home.path().join("config.json"),
            r#"{"agents":{"catalogRefreshTimeoutMs":50}}"#,
        )
        .unwrap();
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(FakeClient::new())).await;
        core.register_provider(Arc::new(SlowCatalogClient)).await;
        let started = std::time::Instant::now();
        let entries = core.provider_catalogs(None).await.unwrap();
        assert!(
            started.elapsed() < std::time::Duration::from_millis(350),
            "slow provider must not stall the list: {:?}",
            started.elapsed()
        );
        let slow = entries.iter().find(|e| e.provider == "slow").unwrap();
        assert!(!slow.available);
        assert_eq!(slow.incomplete, Some(true));
        assert!(slow.models.is_empty() && slow.modes.is_empty());
        assert!(
            slow.error
                .as_deref()
                .unwrap()
                .contains("catalog refresh timed out after 50ms"),
            "{:?}",
            slow.error
        );
        // The fast provider is unaffected by the slow one's limit.
        let mock = entries.iter().find(|e| e.provider == "mock").unwrap();
        assert!(mock.error.is_none() && mock.available);
        // Live re-read: raising the limit in config.json lets
        // the same slow probe complete on the next refresh.
        std::fs::write(
            home.path().join("config.json"),
            r#"{"agents":{"catalogRefreshTimeoutMs":5000}}"#,
        )
        .unwrap();
        let entries = core.provider_catalogs(Some("slow")).await.unwrap();
        assert_eq!(entries[0].models.len(), 1);
        assert!(entries[0].error.is_none() && entries[0].available);
    }

    #[tokio::test]
    async fn model_and_mode_set_persist_across_restart_and_validate() {
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(FakeClient::new())).await;
        core.start().await.unwrap();
        let record = core
            .create_agent(AgentSessionConfig {
                provider: "mock".into(),
                cwd: home.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        // Unknown agent: typed not-found, never silent success.
        assert!(matches!(
            core.set_model("nope", Some("m1")).await,
            Err(AgentsError::AgentNotFound(_))
        ));
        assert!(matches!(
            core.set_mode("nope", "plan").await,
            Err(AgentsError::AgentNotFound(_))
        ));
        // Known catalog: bogus mode refused, real mode accepted.
        assert!(core.set_mode(&record.id, "bogus").await.is_err());
        core.set_mode(&record.id, "plan").await.unwrap();
        core.set_model(&record.id, Some("mock-9")).await.unwrap();
        let snap = core.snapshot(&record.id).unwrap();
        assert_eq!(
            snap.record.config.as_ref().and_then(|c| c.model.as_deref()),
            Some("mock-9")
        );
        core.stop().await.unwrap();
        // Restart on the same home: model + mode survive.
        let core2 = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        core2.register_provider(Arc::new(FakeClient::new())).await;
        core2.start().await.unwrap();
        let snap = core2.snapshot(&record.id).unwrap();
        assert_eq!(
            snap.record.config.as_ref().and_then(|c| c.model.as_deref()),
            Some("mock-9")
        );
        assert_eq!(snap.record.last_mode_id.as_deref(), Some("plan"));
        // Clearing the model persists as cleared.
        core2.set_model(&record.id, None).await.unwrap();
        assert_eq!(
            core2
                .snapshot(&record.id)
                .unwrap()
                .record
                .config
                .and_then(|c| c.model),
            None
        );
        core2.stop().await.unwrap();
    }
}

#[cfg(test)]
mod schedule_safety_tests {
    use super::*;
    use crate::schedule::ScheduleStatus;

    fn target() -> ScheduleTarget {
        ScheduleTarget::NewAgent {
            provider: "mock".into(),
            cwd: "/tmp".into(),
            model: None,
            mode_id: None,
            provider_options: None,
            thinking_option_id: None,
            title: None,
            feature_values: None,
            system_prompt: None,
            mcp_servers: None,
        }
    }

    #[tokio::test]
    async fn delete_schedule_rejects_traversal_and_missing() {
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        let schedule = core
            .create_schedule(
                "hello".into(),
                ScheduleCadence::Every { every_ms: 60_000 },
                target(),
            )
            .await
            .unwrap();
        // A file outside schedules/ that traversal would remove.
        let secret = home.path().join("secret.json");
        std::fs::write(&secret, "keep me").unwrap();
        for bad in ["../secret", "..", "a/b", "", ".hidden", "x.json", "/tmp/x"] {
            assert!(core.delete_schedule(bad).await.is_err(), "{bad:?}");
        }
        assert_eq!(std::fs::read_to_string(&secret).unwrap(), "keep me");
        assert!(core.get_schedule(&schedule.id).await.is_some());

        let missing = core.delete_schedule("deadbeef").await.unwrap_err();
        assert!(missing.to_string().contains("not found"), "{missing}");

        core.delete_schedule(&schedule.id).await.unwrap();
        assert!(core.get_schedule(&schedule.id).await.is_none());
        assert!(!home
            .path()
            .join("schedules")
            .join(format!("{}.json", schedule.id))
            .exists());
        // Deleting again is an error, not a silent success.
        assert!(core.delete_schedule(&schedule.id).await.is_err());
    }

    /// Create must not hold the schedules map lock across the
    /// cross-process flock wait: list/get stay prompt while an
    /// external holder wedges the create, and a duplicate
    /// record the holder writes under that flock is rejected
    /// (not overwritten) once the flock is released.
    #[cfg(unix)]
    #[tokio::test]
    async fn create_waits_on_external_flock_without_blocking_list() {
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        let existing = core
            .create_schedule(
                "existing".into(),
                ScheduleCadence::Every { every_ms: 60_000 },
                target(),
            )
            .await
            .unwrap();
        let mut candidate = Schedule::new(
            "candidate".into(),
            ScheduleCadence::Every { every_ms: 60_000 },
            target(),
        )
        .unwrap();
        candidate.id = "candid01".into();
        let created_at = candidate.created_at;
        candidate.refresh_completion(created_at);
        // External holder of the candidate's schedule flock.
        let lock_path = agents_fs::file_lock::lock_path_for(&core.schedule_file(&candidate.id));
        let external =
            agents_fs::file_lock::FileLock::acquire(&lock_path, std::time::Duration::from_secs(1))
                .unwrap();
        let create_core = core.clone();
        let create =
            tokio::spawn(async move { create_core.create_schedule_record(candidate).await });
        // Wait until the create holds `schedules_io` (it is in
        // the pick/flock phase), then give the blocking closure
        // a moment to reach the flock wait.
        for _ in 0..200 {
            if core.inner.schedules_io.try_lock().is_err() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(!create.is_finished(), "create should wait on the flock");
        // List/get must not queue behind the flock wait.
        let listed = tokio::time::timeout(std::time::Duration::from_secs(1), core.list_schedules())
            .await
            .expect("list_schedules blocked behind create's flock wait");
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].id, existing.id);
        assert!(core.get_schedule("candid01").await.is_none());
        // The external holder creates the same id under the
        // flock, then releases: the waiting create must reject
        // the duplicate instead of overwriting the rival.
        let mut rival = Schedule::new(
            "rival".into(),
            ScheduleCadence::Every { every_ms: 60_000 },
            target(),
        )
        .unwrap();
        rival.id = "candid01".into();
        core.persist_schedule(&rival).unwrap();
        drop(external);
        let err = tokio::time::timeout(std::time::Duration::from_secs(5), create)
            .await
            .expect("create did not finish after flock release")
            .unwrap()
            .unwrap_err();
        assert!(err.to_string().contains("already exists"), "{err}");
        assert_eq!(
            core.read_schedule_file("candid01").unwrap().unwrap().prompt,
            "rival"
        );
        assert!(core.get_schedule("candid01").await.is_none());
    }

    /// The load scan (every tick/start/reload) runs on the
    /// blocking pool: a timer on a current-thread runtime
    /// fires while thousands of schedule files are still
    /// being read/parsed, instead of waiting for the scan.
    #[tokio::test(flavor = "current_thread")]
    async fn load_schedules_does_not_block_async_worker() {
        let home = tempfile::tempdir().unwrap();
        let dir = home.path().join("schedules");
        std::fs::create_dir_all(&dir).unwrap();
        const COUNT: usize = 4000;
        for i in 0..COUNT {
            let mut schedule = Schedule::new(
                format!("prompt {i} {}", "x".repeat(512)),
                ScheduleCadence::Every { every_ms: 60_000 },
                target(),
            )
            .unwrap();
            schedule.id = format!("{i:08x}");
            std::fs::write(
                dir.join(format!("{}.json", schedule.id)),
                serde_json::to_string(&schedule).unwrap(),
            )
            .unwrap();
        }
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        let load_core = core.clone();
        let load = tokio::spawn(async move { load_core.load_schedules().await });
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            tokio::time::sleep(std::time::Duration::from_millis(2)),
        )
        .await
        .expect("timer starved by schedule load");
        assert!(
            !load.is_finished(),
            "load of {COUNT} files finished before a 2ms timer; \
             the scan is not exercising the blocking pool"
        );
        load.await.unwrap().unwrap();
        assert_eq!(core.list_schedules().await.len(), COUNT);
    }

    #[tokio::test]
    async fn persist_failure_propagates_and_rolls_back() {
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        let schedule = core
            .create_schedule(
                "original".into(),
                ScheduleCadence::Every { every_ms: 60_000 },
                target(),
            )
            .await
            .unwrap();
        // Replace schedules/ with a plain file so persisting fails.
        let schedules_dir = home.path().join("schedules");
        std::fs::remove_dir_all(&schedules_dir).unwrap();
        std::fs::write(&schedules_dir, "not a directory").unwrap();
        let err = core
            .update_schedule(
                &schedule.id,
                ScheduleUpdate {
                    prompt: Some("updated".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert!(!err.to_string().is_empty());
        // In-memory copy rolled back to what is on disk.
        assert_eq!(
            core.get_schedule(&schedule.id).await.unwrap().prompt,
            "original"
        );
    }

    #[tokio::test]
    async fn schedule_mutations_across_cores_lose_no_edits() {
        // Two cores on one home (daemon + secondary CLI): a
        // pause from one and a prompt update from the other,
        // issued concurrently, must both survive — each
        // mutation reloads under the schedule file flock
        // instead of persisting its stale in-memory copy.
        let home = tempfile::tempdir().unwrap();
        let core_a = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        let schedule = core_a
            .create_schedule(
                "original".into(),
                ScheduleCadence::Every { every_ms: 60_000 },
                target(),
            )
            .await
            .unwrap();
        let core_b = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        core_b.load_schedules().await.unwrap();
        let (paused, updated) = tokio::join!(
            core_a.pause_schedule(&schedule.id),
            core_b.update_schedule(
                &schedule.id,
                ScheduleUpdate {
                    prompt: Some("updated".into()),
                    ..Default::default()
                },
            )
        );
        paused.unwrap();
        updated.unwrap();
        let on_disk = core_a.read_schedule_file(&schedule.id).unwrap().unwrap();
        assert_eq!(on_disk.status, ScheduleStatus::Paused);
        assert_eq!(on_disk.prompt, "updated");
    }

    #[tokio::test]
    async fn schedule_tick_does_not_resurrect_deleted_schedule() {
        // Delete lands while the run executes; the completion
        // persist must merge into the fresh record (absent)
        // instead of rewriting its stale copy back to disk.
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        let schedule = core
            .create_schedule(
                "hi".into(),
                ScheduleCadence::Every { every_ms: 1_000 },
                target(),
            )
            .await
            .unwrap();
        core.tick_schedules(Utc::now() + chrono::Duration::seconds(2))
            .await;
        core.delete_schedule(&schedule.id).await.unwrap();
        // Give the spawned run + completion persist time to land.
        for _ in 0..50 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            if core.inner.schedule_running.lock().unwrap().is_empty() {
                break;
            }
        }
        assert!(
            !core.schedule_file(&schedule.id).exists(),
            "completion resurrected a deleted schedule"
        );
        assert!(core.get_schedule(&schedule.id).await.is_none());
    }

    #[tokio::test]
    async fn create_schedule_validates_prompt_target_and_agent_exists() {
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        let cadence = || ScheduleCadence::Every { every_ms: 60_000 };
        let new_agent = |provider: &str, cwd: &str| ScheduleTarget::NewAgent {
            provider: provider.into(),
            cwd: cwd.into(),
            model: None,
            mode_id: None,
            provider_options: None,
            thinking_option_id: None,
            title: None,
            feature_values: None,
            system_prompt: None,
            mcp_servers: None,
        };
        for (prompt, target) in [
            (" ", new_agent("mock", "/tmp")),
            ("hi", new_agent("", "/tmp")),
            ("hi", new_agent("mock", "")),
        ] {
            let err = core
                .create_schedule(prompt.into(), cadence(), target)
                .await
                .unwrap_err();
            assert!(
                err.to_string().contains("must not be empty")
                    || err.to_string().contains("non-empty"),
                "{err}"
            );
        }
        // Missing target agent is refused at creation, not per run.
        let err = core
            .create_schedule(
                "hi".into(),
                cadence(),
                ScheduleTarget::Agent {
                    agent_id: "missing-agent".into(),
                },
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, AgentsError::AgentNotFound(ref id) if id == "missing-agent"),
            "{err:?}"
        );
        assert!(core.list_schedules().await.is_empty());
        // Existing agent (record on disk, core never started:
        // the existence check re-reads the registry) is accepted.
        let mut registry = AgentRegistry::new(home.path().to_path_buf());
        registry
            .insert(AgentRecord::new(
                "real-agent".into(),
                "mock".into(),
                "/tmp".into(),
            ))
            .unwrap();
        let schedule = core
            .create_schedule(
                "hi".into(),
                cadence(),
                ScheduleTarget::Agent {
                    agent_id: "real-agent".into(),
                },
            )
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(&schedule.target).unwrap(),
            serde_json::json!({ "type": "agent", "agentId": "real-agent" })
        );
    }

    #[tokio::test]
    async fn create_update_schedule_blank_optional_strings_refused() {
        // Admission parity for every surface that funnels into
        // the core (CLI, daemon RPC, MCP local): blank optional
        // strings are InvalidConfig and nothing is persisted;
        // a blank update name leaves the record untouched and
        // clearing with None still works.
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        let cadence = || ScheduleCadence::Every { every_ms: 60_000 };
        let base = || ScheduleTarget::NewAgent {
            provider: "mock".into(),
            cwd: "/tmp".into(),
            model: None,
            mode_id: None,
            provider_options: None,
            thinking_option_id: None,
            title: None,
            feature_values: None,
            system_prompt: None,
            mcp_servers: None,
        };
        for field in [
            "name",
            "model",
            "modeId",
            "thinkingOptionId",
            "title",
            "systemPrompt",
        ] {
            let mut target = base();
            let mut name = None;
            match field {
                "name" => name = Some("  ".to_string()),
                _ => {
                    let ScheduleTarget::NewAgent {
                        model,
                        mode_id,
                        thinking_option_id,
                        title,
                        system_prompt,
                        ..
                    } = &mut target
                    else {
                        unreachable!()
                    };
                    match field {
                        "model" => *model = Some(" ".into()),
                        "modeId" => *mode_id = Some(String::new()),
                        "thinkingOptionId" => *thinking_option_id = Some(" ".into()),
                        "title" => *title = Some(String::new()),
                        _ => *system_prompt = Some(" ".into()),
                    }
                }
            }
            let err = core
                .create_schedule_detailed("hi".into(), cadence(), target, name, None)
                .await
                .unwrap_err();
            assert!(
                matches!(err, AgentsError::InvalidConfig(_)),
                "{field}: {err:?}"
            );
        }
        assert!(core.list_schedules().await.is_empty());
        let schedule = core
            .create_schedule_detailed("hi".into(), cadence(), base(), Some("nightly".into()), None)
            .await
            .unwrap();
        let err = core
            .update_schedule(
                &schedule.id,
                ScheduleUpdate {
                    name: Some(Some("  ".into())),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, AgentsError::InvalidConfig(_)), "{err:?}");
        assert_eq!(
            core.get_schedule(&schedule.id)
                .await
                .unwrap()
                .name
                .as_deref(),
            Some("nightly"),
            "blank update name must not mutate the record"
        );
        let cleared = core
            .update_schedule(
                &schedule.id,
                ScheduleUpdate {
                    name: Some(None),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(cleared.name, None);
    }

    #[tokio::test]
    async fn load_schedules_skips_malformed_file_and_keeps_valid() {
        let home = tempfile::tempdir().unwrap();
        let dir = home.path().join("schedules");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("broken.json"), "{not json").unwrap();
        std::fs::write(
            dir.join("badtarget.json"),
            r#"{"id":"badtarget","prompt":"x","cadence":{"type":"every","everyMs":1000},"target":{"type":"new-agent","config":{"provider":"mock"}},"status":"active","createdAt":"2026-12-11T00:00:00Z","updatedAt":"2026-12-11T00:00:00Z","runs":[]}"#,
        )
        .unwrap();
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        let good = core
            .create_schedule(
                "hello".into(),
                ScheduleCadence::Every { every_ms: 60_000 },
                target(),
            )
            .await
            .unwrap();
        // Reload: malformed files are skipped (and logged to
        // stderr), the valid schedule survives, files stay put.
        core.load_schedules().await.unwrap();
        let loaded = core.list_schedules().await;
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].id, good.id);
        assert!(dir.join("broken.json").exists());
        assert!(dir.join("badtarget.json").exists());
        // An empty-id record under a non-UTF-8 file name must
        // not load under the empty id (the stem previously read
        // as "" and matched it).
        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStringExt;
            let mut empty = good.clone();
            empty.id = String::new();
            let name = std::ffi::OsString::from_vec(vec![0xff, b'.', b'j', b's', b'o', b'n']);
            std::fs::write(dir.join(name), serde_json::to_string(&empty).unwrap()).unwrap();
            core.load_schedules().await.unwrap();
            let loaded = core.list_schedules().await;
            assert_eq!(loaded.len(), 1);
            assert!(loaded.iter().all(|s| !s.id.is_empty()));
        }
    }

    #[test]
    fn schedules_disk_fingerprint_tracks_json_stat_only() {
        let home = tempfile::tempdir().unwrap();
        let dir = home.path().join("schedules");
        let missing = schedules_disk_fingerprint(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let empty = schedules_disk_fingerprint(&dir);
        assert_ne!(missing, empty, "creation of the directory is seen");
        assert_eq!(
            empty,
            schedules_disk_fingerprint(&dir),
            "stable when unchanged"
        );

        std::fs::write(dir.join("a.json"), "{}").unwrap();
        let with_a = schedules_disk_fingerprint(&dir);
        assert_ne!(empty, with_a);
        // Non-JSON entries (claims, locks) do not move it.
        std::fs::create_dir_all(dir.join(".claims")).unwrap();
        std::fs::write(dir.join(".claims").join("a-1.lock"), "").unwrap();
        std::fs::write(dir.join("a.json.lock"), "").unwrap();
        assert_eq!(with_a, schedules_disk_fingerprint(&dir));
        // Same-length atomic replace (external edit): new inode.
        #[cfg(unix)]
        {
            write_json_atomic(&dir.join("a.json"), &serde_json::json!({})).unwrap();
            assert_ne!(
                with_a,
                schedules_disk_fingerprint(&dir),
                "atomic replace at the same length is seen"
            );
        }
        // Rename and delete are seen; back to the empty state.
        std::fs::rename(dir.join("a.json"), dir.join("b.json")).unwrap();
        assert_ne!(with_a, schedules_disk_fingerprint(&dir));
        std::fs::remove_file(dir.join("b.json")).unwrap();
        assert_eq!(empty, schedules_disk_fingerprint(&dir));
    }

    #[test]
    fn schedule_claims_prune_budget_is_hourly() {
        let mut state = ScheduleIoState::default();
        let t0 = std::time::Instant::now();
        assert!(state.take_claims_prune(t0), "first prune runs");
        assert!(
            !state.take_claims_prune(t0 + std::time::Duration::from_secs(15)),
            "next 15s tick does not rescan claims"
        );
        assert!(
            !state.take_claims_prune(t0 + std::time::Duration::from_secs(3599)),
            "still inside the hour"
        );
        assert!(
            state.take_claims_prune(t0 + std::time::Duration::from_secs(3600)),
            "hourly prune runs again"
        );
    }

    #[tokio::test]
    async fn schedule_tick_skips_reparse_unchanged_and_sees_external_edits() {
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        let schedule = core
            .create_schedule(
                "original".into(),
                ScheduleCadence::Every {
                    every_ms: 3_600_000,
                },
                target(),
            )
            .await
            .unwrap();
        // First tick loads (and arms the fingerprint); not due.
        core.tick_schedules(Utc::now()).await;
        // Diverge the map from disk in memory only: an
        // unchanged directory must skip the reparse, so the
        // in-memory prompt survives the next tick instead of
        // reverting to the file's.
        core.inner
            .schedules
            .lock()
            .await
            .get_mut(&schedule.id)
            .unwrap()
            .prompt = "in-memory only".into();
        core.tick_schedules(Utc::now()).await;
        assert_eq!(
            core.get_schedule(&schedule.id).await.unwrap().prompt,
            "in-memory only",
            "unchanged disk: tick skipped the reparse"
        );
        // External edit (another process's atomic write) is
        // seen on the next tick.
        let mut external = core.read_schedule_file(&schedule.id).unwrap().unwrap();
        external.prompt = "external edit, longer".into();
        core.persist_schedule(&external).unwrap();
        core.tick_schedules(Utc::now()).await;
        assert_eq!(
            core.get_schedule(&schedule.id).await.unwrap().prompt,
            "external edit, longer",
            "external edit picked up by tick"
        );
        // External create is seen.
        let mut created = external.clone();
        created.id = "extern01".into();
        created.prompt = "created externally".into();
        core.persist_schedule(&created).unwrap();
        core.tick_schedules(Utc::now()).await;
        assert_eq!(core.list_schedules().await.len(), 2);
        assert_eq!(
            core.get_schedule("extern01").await.unwrap().prompt,
            "created externally"
        );
        // External delete is seen.
        std::fs::remove_file(core.schedule_file(&schedule.id)).unwrap();
        core.tick_schedules(Utc::now()).await;
        assert!(core.get_schedule(&schedule.id).await.is_none());
        assert_eq!(core.list_schedules().await.len(), 1);
    }

    #[tokio::test]
    async fn schedule_tick_prunes_claims_at_most_hourly() {
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        let schedule = core
            .create_schedule(
                "hourly".into(),
                ScheduleCadence::Every {
                    every_ms: 3_600_000,
                },
                target(),
            )
            .await
            .unwrap();
        let claims = home.path().join("schedules").join(".claims");
        std::fs::create_dir_all(&claims).unwrap();
        let ancient = claims.join(format!("{}-1000000000.lock", schedule.id));
        std::fs::write(&ancient, "").unwrap();
        core.tick_schedules(Utc::now()).await;
        assert!(!ancient.exists(), "first tick prunes ancient claims");
        // A second ancient claim inside the hour is left for
        // the hourly scan, not pruned by the next tick.
        std::fs::write(&ancient, "").unwrap();
        core.tick_schedules(Utc::now()).await;
        assert!(ancient.exists(), "claims prune is hourly, not per tick");
        // Once the hour has elapsed the next tick prunes again.
        if let Some(past) =
            std::time::Instant::now().checked_sub(std::time::Duration::from_secs(3601))
        {
            core.inner.schedules_io.lock().await.last_claims_prune = Some(past);
            core.tick_schedules(Utc::now()).await;
            assert!(!ancient.exists(), "hourly prune runs on a later tick");
        }
    }

    #[tokio::test]
    async fn list_schedules_order_is_created_then_id() {
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        let mut ids = Vec::new();
        for _ in 0..4 {
            let schedule = core
                .create_schedule(
                    "hi".into(),
                    ScheduleCadence::Every { every_ms: 60_000 },
                    target(),
                )
                .await
                .unwrap();
            ids.push(schedule.id);
        }
        // Equalize creation times so only the id tie-break can
        // order the listing; HashMap order must not leak through.
        let stamp = Utc::now();
        for schedule in core.inner.schedules.lock().await.values_mut() {
            schedule.created_at = stamp;
        }
        ids.sort();
        let listed: Vec<String> = core
            .list_schedules()
            .await
            .iter()
            .map(|s| s.id.clone())
            .collect();
        assert_eq!(listed, ids);
    }

    #[tokio::test]
    async fn schedule_create_pause_resume_update_settle_max_runs_and_next_run() {
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));

        // maxRuns=0 settles completed at creation and never fires.
        let schedule = core
            .create_schedule_detailed(
                "never".into(),
                ScheduleCadence::Every { every_ms: 60_000 },
                target(),
                None,
                Some(0),
            )
            .await
            .unwrap();
        assert_eq!(schedule.status, ScheduleStatus::Completed);
        assert_eq!(schedule.next_run_at, None);
        assert_eq!(schedule.total_runs, 0);
        core.tick_schedules(Utc::now() + chrono::Duration::seconds(120))
            .await;
        let after_tick = core.get_schedule(&schedule.id).await.unwrap();
        assert!(after_tick.runs.is_empty(), "maxRuns=0 must not fire");
        assert_eq!(after_tick.total_runs, 0);

        // A legacy record still active on disk with maxRuns=0
        // settles completed on load.
        let mut legacy = schedule.clone();
        legacy.status = ScheduleStatus::Active;
        legacy.next_run_at = Some(Utc::now());
        core.persist_schedule(&legacy).unwrap();
        core.load_schedules().await.unwrap();
        let loaded = core.get_schedule(&schedule.id).await.unwrap();
        assert_eq!(loaded.status, ScheduleStatus::Completed);
        assert_eq!(loaded.next_run_at, None);

        // Raising the cap on the completed schedule reactivates
        // it with nextRunAt computed from the update.
        let raised = core
            .update_schedule(
                &schedule.id,
                ScheduleUpdate {
                    max_runs: Some(Some(2)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(raised.status, ScheduleStatus::Active);
        assert!(
            raised.next_run_at.unwrap() > Utc::now() + chrono::Duration::seconds(30),
            "nextRunAt computed on reactivation: {:?}",
            raised.next_run_at
        );

        // Pause clears nextRunAt; resume recomputes it from the
        // resume baseline.
        let paused = core.pause_schedule(&schedule.id).await.unwrap();
        assert_eq!(paused.status, ScheduleStatus::Paused);
        assert_eq!(paused.next_run_at, None);
        let resumed = core.resume_schedule(&schedule.id).await.unwrap();
        assert_eq!(resumed.status, ScheduleStatus::Active);
        assert!(
            resumed.next_run_at.unwrap() > Utc::now() + chrono::Duration::seconds(30),
            "nextRunAt computed on resume: {:?}",
            resumed.next_run_at
        );

        // A cadence update must not fire immediately off a stale
        // last_run_at: the baseline resets like resume.
        let mut seeded = core.get_schedule(&schedule.id).await.unwrap();
        seeded.last_run_at = Some(Utc::now() - chrono::Duration::seconds(3600));
        seeded.next_run_at = Some(Utc::now() - chrono::Duration::seconds(3540));
        core.persist_schedule(&seeded).unwrap();
        let before_update = Utc::now();
        let updated = core
            .update_schedule(
                &schedule.id,
                ScheduleUpdate {
                    cadence: Some(ScheduleCadence::Every {
                        every_ms: 3_600_000,
                    }),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(
            updated.last_run_at.unwrap() >= before_update,
            "cadence update resets the baseline"
        );
        assert!(
            updated.next_run_at.unwrap() > before_update + chrono::Duration::seconds(3500),
            "nextRunAt one new interval out: {:?}",
            updated.next_run_at
        );
        assert!(
            core.due_schedules(Utc::now())
                .await
                .iter()
                .all(|s| s.id != schedule.id),
            "cadence update must not be due immediately"
        );

        // Lowering maxRuns to the count (0 runs so far) settles
        // completed through the update path.
        let lowered = core
            .update_schedule(
                &schedule.id,
                ScheduleUpdate {
                    max_runs: Some(Some(0)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(lowered.status, ScheduleStatus::Completed);
        assert_eq!(lowered.next_run_at, None);
    }

    #[tokio::test]
    async fn schedule_tick_max_runs_above_history_bound_completes() {
        // Regression: with history trimmed to 50, a maxRuns=51
        // schedule counted runs.len() and never completed.
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        let schedule = core
            .create_schedule_detailed(
                "capped".into(),
                ScheduleCadence::Every { every_ms: 1_000 },
                target(),
                None,
                Some(51),
            )
            .await
            .unwrap();
        assert_eq!(schedule.status, ScheduleStatus::Active);
        assert!(
            schedule.next_run_at.is_some(),
            "nextRunAt computed on create"
        );

        // Seed 50 counted runs with a full (trimmed) history,
        // due now.
        let mut seeded = schedule.clone();
        seeded.total_runs = 50;
        for i in 0..50 {
            seeded.runs.push(ScheduleRun {
                id: format!("run-old-{i}"),
                scheduled_for: Utc::now() - chrono::Duration::seconds(100 - i),
                started_at: None,
                ended_at: None,
                status: ScheduleRunStatus::Succeeded,
                agent_id: None,
                output: None,
                error: None,
            });
        }
        seeded.last_run_at = Some(Utc::now() - chrono::Duration::seconds(2));
        core.persist_schedule(&seeded).unwrap();

        core.tick_schedules(Utc::now()).await;
        let after = core.get_schedule(&schedule.id).await.unwrap();
        assert_eq!(after.total_runs, 51, "51st run counted durably");
        assert_eq!(after.runs.len(), 50, "history stays trimmed");
        assert_eq!(after.status, ScheduleStatus::Completed);
        assert_eq!(after.next_run_at, None);
        let on_disk = core.read_schedule_file(&schedule.id).unwrap().unwrap();
        assert_eq!(on_disk.total_runs, 51);
        assert_eq!(on_disk.status, ScheduleStatus::Completed);

        // No further firing once completed.
        for _ in 0..50 {
            if core.inner.schedule_running.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        core.tick_schedules(Utc::now() + chrono::Duration::seconds(10))
            .await;
        let after = core.get_schedule(&schedule.id).await.unwrap();
        assert_eq!(after.total_runs, 51, "completed schedule must not refire");
        assert_eq!(after.status, ScheduleStatus::Completed);
    }

    #[test]
    fn daemon_append_system_prompt_reaches_session_config() {
        let home = tempfile::tempdir().unwrap();
        std::fs::write(
            home.path().join("config.json"),
            r#"{"version":1,"daemon":{"appendSystemPrompt":"daemon append"}}"#,
        )
        .unwrap();
        let mut config = CoreConfig::new(home.path().to_path_buf());
        config.append_system_prompt = Some("embedder append".into());
        let core = AgentsCore::new(config);
        let mut record = AgentRecord::new("a1".into(), "mock".into(), "/tmp".into());
        record.config = Some(SerializableConfig {
            system_prompt: Some("base prompt".into()),
            ..Default::default()
        });
        let session = core.session_config_for(&record);
        assert_eq!(
            session.system_prompt.as_deref(),
            Some("base prompt\n\nembedder append\n\ndaemon append")
        );
        // No base prompt: the appends alone become the prompt.
        record.config = Some(SerializableConfig::default());
        assert_eq!(
            core.session_config_for(&record).system_prompt.as_deref(),
            Some("embedder append\n\ndaemon append")
        );
        assert_eq!(compose_system_prompt(None, [None, Some("  ")]), None);
    }
}

#[cfg(test)]
mod start_mode_tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    /// Provider client that only counts session creations and
    /// turns, so a test can prove startup ran no recovery turn.
    struct CountingClient {
        provider: &'static str,
        pending: Arc<AtomicBool>,
        sessions: Arc<AtomicUsize>,
        turns: Arc<AtomicUsize>,
        flags: crate::provider::AgentCapabilityFlags,
        /// First created session reports `is_dead` (provider
        /// death); replacements are alive.
        dead_first: bool,
        /// Shutdown gate for lifecycle tests: `shutdown` sets
        /// `shutdown_started` and waits until `shutdown_release`.
        shutdown_started: Arc<AtomicBool>,
        shutdown_release: Arc<AtomicBool>,
        /// Resume failure mode: 0 = resume ok, 1 = typed stale
        /// handle, 2 = auth/config provider error.
        resume_failure: Arc<AtomicUsize>,
        closes: Arc<AtomicUsize>,
        active: Arc<AtomicBool>,
        /// Session-close gate for parallel-teardown tests:
        /// `close` counts into `closes`, then waits until
        /// `close_release`.
        close_release: Arc<AtomicBool>,
    }

    struct CountingSession {
        provider: &'static str,
        pending: Arc<AtomicBool>,
        turns: Arc<AtomicUsize>,
        flags: crate::provider::AgentCapabilityFlags,
        dead: bool,
        closes: Arc<AtomicUsize>,
        active: Arc<AtomicBool>,
        close_release: Arc<AtomicBool>,
    }

    #[async_trait::async_trait]
    impl AgentSession for CountingSession {
        fn provider(&self) -> &str {
            self.provider
        }
        fn id(&self) -> Option<String> {
            Some("counting".into())
        }
        fn capabilities(&self) -> &crate::provider::AgentCapabilityFlags {
            &self.flags
        }
        async fn run(
            &self,
            _p: &str,
            _e: &crate::provider::AgentEventSink,
        ) -> Result<AgentRunResult> {
            self.turns.fetch_add(1, Ordering::SeqCst);
            Ok(AgentRunResult {
                session_id: "counting".into(),
                final_text: "ok".into(),
                usage: None,
                timeline: vec![],
                canceled: false,
                error: None,
                code: None,
            })
        }
        async fn start_turn(&self, _p: &str) -> Result<String> {
            Ok("t".into())
        }
        async fn steer_active_turn(&self, _p: &str, _t: &str) -> Result<bool> {
            Ok(false)
        }
        async fn interrupt(&self) -> Result<()> {
            Ok(())
        }
        async fn close(&self) -> Result<()> {
            self.closes.fetch_add(1, Ordering::SeqCst);
            while !self.close_release.load(Ordering::SeqCst) {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            Ok(())
        }
        fn is_turn_active(&self) -> bool {
            self.active.load(Ordering::SeqCst)
        }
        async fn get_runtime_info(&self) -> Result<RuntimeInfo> {
            Ok(RuntimeInfo {
                provider: self.provider.into(),
                session_id: None,
                model: None,
                thinking_option_id: None,
                mode_id: None,
                extra: None,
            })
        }
        async fn get_available_modes(&self) -> Result<Vec<AgentMode>> {
            Ok(vec![])
        }
        async fn get_current_mode(&self) -> Result<Option<String>> {
            Ok(None)
        }
        async fn set_mode(&self, _m: &str) -> Result<()> {
            Ok(())
        }
        async fn set_model(&self, _m: Option<&str>) -> Result<()> {
            Ok(())
        }
        fn get_pending_permissions(&self) -> Vec<crate::provider::AgentPermissionRequest> {
            if self.pending.load(Ordering::SeqCst) {
                vec![crate::provider::AgentPermissionRequest {
                    id: "perm-1".into(),
                    provider: self.provider.into(),
                    name: "Bash".into(),
                    kind: "tool".into(),
                    title: None,
                    description: None,
                    input: None,
                    detail: None,
                }]
            } else {
                vec![]
            }
        }
        async fn respond_to_permission(
            &self,
            _r: &str,
            _x: AgentPermissionResponse,
        ) -> Result<Option<String>> {
            Ok(None)
        }
        fn describe_persistence(&self) -> Option<crate::PersistenceHandle> {
            None
        }
        fn is_dead(&self) -> bool {
            // Dies after its first turn (mid-turn death).
            self.dead && self.turns.load(Ordering::SeqCst) > 0
        }
    }

    #[async_trait::async_trait]
    impl AgentClient for CountingClient {
        fn provider(&self) -> &str {
            self.provider
        }
        fn capabilities(&self) -> &crate::provider::AgentCapabilityFlags {
            &self.flags
        }
        async fn create_session(&self, _c: &AgentSessionConfig) -> Result<Arc<dyn AgentSession>> {
            let generation = self.sessions.fetch_add(1, Ordering::SeqCst);
            Ok(Arc::new(CountingSession {
                provider: self.provider,
                pending: self.pending.clone(),
                turns: self.turns.clone(),
                flags: self.flags.clone(),
                dead: self.dead_first && generation == 0,
                closes: self.closes.clone(),
                active: self.active.clone(),
                close_release: self.close_release.clone(),
            }))
        }
        async fn resume_session(
            &self,
            _h: &crate::PersistenceHandle,
            c: &AgentSessionConfig,
        ) -> Result<Arc<dyn AgentSession>> {
            match self.resume_failure.load(Ordering::SeqCst) {
                1 => Err(AgentsError::stale_session_handle("mock", "session gone")),
                2 => Err(AgentsError::provider("mock", "unauthorized: bad api key")),
                _ => self.create_session(c).await,
            }
        }
        async fn fetch_catalog(&self) -> Result<crate::provider::ProviderCatalog> {
            Ok(Default::default())
        }
        async fn is_available(&self) -> bool {
            true
        }
        async fn shutdown(&self) -> Result<()> {
            self.shutdown_started.store(true, Ordering::SeqCst);
            while !self.shutdown_release.load(Ordering::SeqCst) {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            Ok(())
        }
    }

    struct Seeded {
        agent_id: String,
        record_path: PathBuf,
        record_bytes: Vec<u8>,
        schedule_path: PathBuf,
        schedule_bytes: Vec<u8>,
    }

    /// A home as a running daemon leaves it: one `running`
    /// record, one persisted queued message, one due schedule.
    fn seed_home(home: &std::path::Path) -> Seeded {
        for dir in ["agents", "projects", "schedules", "timeline"] {
            std::fs::create_dir_all(home.join(dir)).unwrap();
        }
        let agent_id = "seeded-running".to_string();
        let mut record = AgentRecord::new(
            agent_id.clone(),
            "mock".into(),
            home.to_string_lossy().into_owned(),
        );
        record.last_status = AgentStatus::Running;
        let mut registry = AgentRegistry::new(home.to_path_buf());
        let record = registry.insert(record).unwrap();
        let record_path = registry.path_for(&record);
        let record_bytes = std::fs::read(&record_path).unwrap();

        #[cfg(feature = "sqlite")]
        {
            let ensured = crate::store::ensure_sqlite_store(home).unwrap();
            let timeline = crate::store::SqliteTimeline::from_store(ensured.store);
            timeline
                .sync_queue(
                    &agent_id,
                    &[QueuedMessage {
                        message_id: "queued-1".into(),
                        text: "follow up".into(),
                        sender: MessageSenderKind::Human,
                        behavior: ActiveTurnBehavior::Queue,
                        seq: 0,
                        provider_switch: None,
                        dispatching: false,
                        has_receipt: false,
                    }],
                    false,
                )
                .unwrap();
        }

        let mut schedule = Schedule::new(
            "scheduled prompt".into(),
            ScheduleCadence::Every { every_ms: 1_000 },
            ScheduleTarget::Agent {
                agent_id: agent_id.clone(),
            },
        )
        .unwrap();
        // Due long ago: a primary ticker would fire it at once.
        schedule.created_at = Utc::now() - chrono::Duration::hours(1);
        schedule.updated_at = schedule.created_at;
        let schedule_path = home.join("schedules").join(format!("{}.json", schedule.id));
        write_json_atomic(&schedule_path, &schedule).unwrap();
        let schedule_bytes = std::fs::read(&schedule_path).unwrap();

        Seeded {
            agent_id,
            record_path,
            record_bytes,
            schedule_path,
            schedule_bytes,
        }
    }

    async fn counting_core(
        home: &std::path::Path,
    ) -> (AgentsCore, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let sessions = Arc::new(AtomicUsize::new(0));
        let turns = Arc::new(AtomicUsize::new(0));
        let core = AgentsCore::new(CoreConfig::new(home.to_path_buf()));
        core.register_provider(Arc::new(CountingClient {
            provider: "mock",
            pending: Arc::new(AtomicBool::new(false)),
            sessions: sessions.clone(),
            turns: turns.clone(),
            flags: Default::default(),
            dead_first: false,
            shutdown_started: Arc::new(AtomicBool::new(false)),
            shutdown_release: Arc::new(AtomicBool::new(true)),
            resume_failure: Arc::new(AtomicUsize::new(0)),
            closes: Arc::new(AtomicUsize::new(0)),
            active: Arc::new(AtomicBool::new(false)),
            close_release: Arc::new(AtomicBool::new(true)),
        }))
        .await;
        (core, sessions, turns)
    }

    fn assert_seeded_untouched(seeded: &Seeded) {
        assert_eq!(
            std::fs::read(&seeded.record_path).unwrap(),
            seeded.record_bytes,
            "running record must not be repaired"
        );
        assert_eq!(
            std::fs::read(&seeded.schedule_path).unwrap(),
            seeded.schedule_bytes,
            "due schedule must not fire or be rewritten"
        );
    }

    #[cfg(feature = "sqlite")]
    fn persisted_queue_len(home: &std::path::Path, agent_id: &str) -> usize {
        let ensured = crate::store::ensure_sqlite_store(home).unwrap();
        let timeline = crate::store::SqliteTimeline::from_store(ensured.store);
        timeline
            .load_queues()
            .unwrap()
            .into_iter()
            .filter(|(id, _, _)| id == agent_id)
            .map(|(_, items, _)| items.len())
            .sum()
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn corrupt_db_refuses_queue_admission_instead_of_acking_volatile() {
        let home = tempfile::tempdir().unwrap();
        std::fs::write(home.path().join("agents-core.db"), b"not a sqlite db").unwrap();
        let (core, _sessions, _turns) = counting_core(home.path()).await;
        core.start_with_mode(StartMode::Primary).await.unwrap();
        let err = core.persist_queue("agent-x").await.unwrap_err();
        assert!(
            err.to_string().contains("durable queue store"),
            "queue admission must fail closed, got: {err}"
        );
        core.stop().await.unwrap();
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn corrupt_queue_row_freezes_persistence_and_preserves_rows() {
        let home = tempfile::tempdir().unwrap();
        let seeded = seed_home(home.path());
        // A row whose providerSwitch cannot deserialize: load_queues
        // errors instead of returning the seeded queue.
        {
            let ensured = crate::store::ensure_sqlite_store(home.path()).unwrap();
            ensured
                .store
                .queue_store()
                .enqueue(agents_store::EnqueueStoreInput {
                    id: "corrupt-row".into(),
                    recipient_id: seeded.agent_id.clone(),
                    enqueued_at: Utc::now().to_rfc3339(),
                    text: "keep me".into(),
                    attachments: serde_json::json!([]),
                    source: None,
                    session_mode: None,
                    provider_switch: Some(serde_json::json!(123)),
                    unarchive: false,
                    clear_pending_permissions: false,
                    urgency: None,
                    held: true,
                    fingerprint: None,
                    insert_before_id: None,
                })
                .unwrap();
        }
        let (core, _sessions, _turns) = counting_core(home.path()).await;
        core.start_with_mode(StartMode::Primary).await.unwrap();
        // Persistence is frozen: the empty in-memory mirror must
        // not overwrite the rows that failed to load.
        assert!(core.persist_queue(&seeded.agent_id).await.is_err());
        core.stop().await.unwrap();
        let ensured = crate::store::ensure_sqlite_store(home.path()).unwrap();
        let rows = ensured.store.queue_store().list_all().unwrap();
        assert_eq!(rows.len(), 2, "persisted rows preserved: {rows:?}");
        assert!(rows.iter().any(|r| r.id == "corrupt-row"));
    }

    #[cfg(feature = "sqlite")]
    fn seed_queued(id: &str, has_receipt: bool) -> QueuedMessage {
        QueuedMessage {
            message_id: id.into(),
            text: format!("text {id}").into(),
            sender: MessageSenderKind::Human,
            behavior: ActiveTurnBehavior::Queue,
            seq: 0,
            provider_switch: None,
            dispatching: false,
            has_receipt,
        }
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn restore_queues_batch_receipts_preserve_order_held_and_skip_settled() {
        let home = tempfile::tempdir().unwrap();
        let (core, _sessions, turns) = counting_core(home.path()).await;
        core.start_with_mode(StartMode::Primary).await.unwrap();
        let kept_agent = core
            .create_agent(mock_config(home.path()))
            .await
            .unwrap()
            .id;
        let settled_agent = core
            .create_agent(mock_config(home.path()))
            .await
            .unwrap()
            .id;
        let archived_agent = core
            .create_agent(mock_config(home.path()))
            .await
            .unwrap()
            .id;
        core.archive_agent(&archived_agent).await.unwrap();
        core.stop().await.unwrap();

        // Persist queues + receipts as a previous process left
        // them: admitted / dispatching / completed / plain /
        // receipt-flagged-but-missing, in that order.
        {
            let ensured = crate::store::ensure_sqlite_store(home.path()).unwrap();
            let timeline = crate::store::SqliteTimeline::from_store(ensured.store);
            timeline
                .sync_queue(
                    &kept_agent,
                    &[
                        seed_queued("m-admitted", true),
                        seed_queued("m-dispatching", true),
                        seed_queued("m-completed", true),
                        seed_queued("m-plain", false),
                        seed_queued("m-missing", true),
                    ],
                    true,
                )
                .unwrap();
            timeline
                .sync_queue(
                    &settled_agent,
                    &[
                        seed_queued("m-dispatching", true),
                        seed_queued("m-completed", true),
                    ],
                    false,
                )
                .unwrap();
            timeline
                .sync_queue(&archived_agent, &[seed_queued("m-plain", false)], false)
                .unwrap();
            timeline
                .sync_queue("unknown-agent", &[seed_queued("m-plain", false)], false)
                .unwrap();
            let now = Utc::now().to_rfc3339();
            for (agent, key, state) in [
                (
                    &kept_agent,
                    "m-admitted",
                    agents_store::ReceiptState::Admitted,
                ),
                (
                    &kept_agent,
                    "m-dispatching",
                    agents_store::ReceiptState::Dispatching,
                ),
                (
                    &kept_agent,
                    "m-completed",
                    agents_store::ReceiptState::Completed,
                ),
                (
                    &settled_agent,
                    "m-dispatching",
                    agents_store::ReceiptState::Dispatching,
                ),
                (
                    &settled_agent,
                    "m-completed",
                    agents_store::ReceiptState::Completed,
                ),
            ] {
                timeline
                    .claim_receipt_in_state(
                        PROMPT_RECEIPT_NAMESPACE,
                        agent,
                        key,
                        "hash",
                        None,
                        &now,
                        state,
                    )
                    .unwrap();
            }
        }

        let (core, _sessions, _turns) = counting_core(home.path()).await;
        core.start_with_mode(StartMode::Primary).await.unwrap();
        {
            let queues = core.inner.queues.lock().await;
            let restored = queues.get(&kept_agent).expect("held queue restored");
            assert!(restored.is_held(), "held flag preserved");
            let ids: Vec<&str> = restored
                .peek_all()
                .iter()
                .map(|item| item.message_id.as_str())
                .collect();
            assert_eq!(
                ids,
                vec!["m-admitted", "m-plain", "m-missing"],
                "admitted/plain/missing-receipt restored in order; \
                 dispatching/completed skipped"
            );
            assert!(
                !queues.contains_key(&settled_agent),
                "all-settled queue restores empty"
            );
            assert!(
                !queues.contains_key(&archived_agent),
                "archived agent queue dropped"
            );
            assert!(
                !queues.contains_key("unknown-agent"),
                "unknown agent queue dropped"
            );
        }
        assert_eq!(turns.load(Ordering::SeqCst), 0, "held queue not dispatched");
        // The mirror re-sync dropped the skipped rows durably.
        assert_eq!(persisted_queue_len(home.path(), &kept_agent), 3);
        assert_eq!(persisted_queue_len(home.path(), &settled_agent), 0);
        assert_eq!(persisted_queue_len(home.path(), &archived_agent), 0);
        assert_eq!(persisted_queue_len(home.path(), "unknown-agent"), 0);
        core.stop().await.unwrap();
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn restore_queues_corrupt_receipt_freezes_and_isolates_its_item() {
        let home = tempfile::tempdir().unwrap();
        let (core, _sessions, _turns) = counting_core(home.path()).await;
        core.start_with_mode(StartMode::Primary).await.unwrap();
        let agent_id = core
            .create_agent(mock_config(home.path()))
            .await
            .unwrap()
            .id;
        core.stop().await.unwrap();
        {
            let ensured = crate::store::ensure_sqlite_store(home.path()).unwrap();
            let timeline = crate::store::SqliteTimeline::from_store(ensured.store);
            timeline
                .sync_queue(
                    &agent_id,
                    &[
                        seed_queued("m-ok", true),
                        seed_queued("m-corrupt", true),
                        seed_queued("m-plain", false),
                    ],
                    true,
                )
                .unwrap();
            let now = Utc::now().to_rfc3339();
            for key in ["m-ok", "m-corrupt"] {
                timeline
                    .claim_receipt_in_state(
                        PROMPT_RECEIPT_NAMESPACE,
                        &agent_id,
                        key,
                        "hash",
                        None,
                        &now,
                        agents_store::ReceiptState::Admitted,
                    )
                    .unwrap();
            }
            // Corrupt one receipt state past the CHECK constraint:
            // the batch query errors, and restore must isolate
            // exactly this item instead of holding out its
            // admitted/plain siblings.
            let receipts = timeline.store().receipts();
            receipts
                .connection()
                .execute_batch("PRAGMA ignore_check_constraints = ON;")
                .unwrap();
            receipts
                .connection()
                .execute(
                    "UPDATE agent_request_receipts SET state = 'bogus' \
                     WHERE namespace = ?1 AND scope_id = ?2 AND key = ?3",
                    [PROMPT_RECEIPT_NAMESPACE, agent_id.as_str(), "m-corrupt"],
                )
                .unwrap();
        }
        let (core, _sessions, _turns) = counting_core(home.path()).await;
        core.start_with_mode(StartMode::Primary).await.unwrap();
        {
            let queues = core.inner.queues.lock().await;
            let restored = queues.get(&agent_id).expect("queue restored");
            assert!(restored.is_held());
            let ids: Vec<&str> = restored
                .peek_all()
                .iter()
                .map(|item| item.message_id.as_str())
                .collect();
            assert_eq!(
                ids,
                vec!["m-ok", "m-plain"],
                "only the corrupt item held out"
            );
        }
        assert!(
            core.inner.queue_store_error.lock().await.is_some(),
            "receipt lookup failure freezes queue persistence"
        );
        assert!(core.persist_queue(&agent_id).await.is_err());
        core.stop().await.unwrap();
        assert_eq!(
            persisted_queue_len(home.path(), &agent_id),
            3,
            "frozen mirror never overwrote the persisted rows"
        );
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn drain_batch_receipt_transition_is_atomic_when_second_is_settled() {
        // The second receipt is already completed, so the batch
        // cannot move to dispatching: the whole batch is held
        // and the first receipt stays admitted (the old per-item
        // loop stranded it dispatching/outcome-unknown).
        let home = tempfile::tempdir().unwrap();
        let (core, _sessions, turns) = counting_core(home.path()).await;
        core.start_with_mode(StartMode::Primary).await.unwrap();
        let agent_id = core
            .create_agent(mock_config(home.path()))
            .await
            .unwrap()
            .id;
        for key in ["m1", "m2"] {
            let claimed = core
                .claim_prompt_receipt(
                    &agent_id,
                    key,
                    &format!("text {key}"),
                    MessageSenderKind::Human,
                    ActiveTurnBehavior::Queue,
                    false,
                )
                .await
                .unwrap();
            assert!(claimed.is_none(), "{key} freshly claimed");
        }
        assert!(core
            .transition_prompt_receipt(
                &agent_id,
                "m2",
                ReceiptFrom::Admitted,
                ReceiptTo::Completed,
                Some((SendMessageStatus::Dispatched, ActiveTurnBehavior::Queue)),
            )
            .await
            .unwrap());
        {
            let mut queues = core.inner.queues.lock().await;
            let queue = queues
                .entry(agent_id.clone())
                .or_insert_with(MessageQueue::new);
            queue.admit(seed_queued("m1", true)).unwrap();
            queue.admit(seed_queued("m2", true)).unwrap();
        }
        core.persist_queue(&agent_id).await.unwrap();
        let generation = core.current_generation().unwrap();
        let err = core
            .drain_queue_locked(&agent_id, generation)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("not in admitted state"), "{err}");
        assert_eq!(
            turns.load(Ordering::SeqCst),
            0,
            "provider never saw the batch"
        );
        // Batch returned to a held queue, in order.
        let queued = core.queued_messages(&agent_id).await;
        assert_eq!(
            queued
                .iter()
                .map(|m| m.message_id.as_str())
                .collect::<Vec<_>>(),
            vec!["m1", "m2"]
        );
        assert!(core.queue_is_held(&agent_id).await);
        // First receipt still admitted; second untouched.
        for (key, expected) in [
            ("m1", agents_store::ReceiptState::Admitted),
            ("m2", agents_store::ReceiptState::Completed),
        ] {
            let agent_owned = agent_id.clone();
            let record = core
                .sqlite_blocking(move |sqlite| {
                    sqlite.get_receipt(PROMPT_RECEIPT_NAMESPACE, &agent_owned, key)
                })
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(record.state, expected, "{key}");
        }
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn dead_cached_session_is_evicted_and_respawned() {
        // Provider death mid-turn bricks the cached session;
        // the next turn must evict it and respawn instead of
        // failing on the dead transport forever.
        let home = tempfile::tempdir().unwrap();
        let sessions = Arc::new(AtomicUsize::new(0));
        let turns = Arc::new(AtomicUsize::new(0));
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(CountingClient {
            provider: "mock",
            pending: Arc::new(AtomicBool::new(false)),
            sessions: sessions.clone(),
            turns: turns.clone(),
            flags: Default::default(),
            dead_first: true,
            shutdown_started: Arc::new(AtomicBool::new(false)),
            shutdown_release: Arc::new(AtomicBool::new(true)),
            resume_failure: Arc::new(AtomicUsize::new(0)),
            closes: Arc::new(AtomicUsize::new(0)),
            active: Arc::new(AtomicBool::new(false)),
            close_release: Arc::new(AtomicBool::new(true)),
        }))
        .await;
        core.start_with_mode(StartMode::Primary).await.unwrap();
        let record = core
            .create_agent(AgentSessionConfig {
                provider: "mock".into(),
                cwd: home.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        let result = core.run_agent(&record.id, "hello").await.unwrap();
        assert_eq!(result.final_text, "ok");
        assert_eq!(sessions.load(Ordering::SeqCst), 1);
        // The cached session is now dead; the next turn evicts
        // and respawns instead of reusing the brick.
        core.run_agent(&record.id, "again").await.unwrap();
        assert_eq!(sessions.load(Ordering::SeqCst), 2, "dead session respawned");
        assert_eq!(turns.load(Ordering::SeqCst), 2);
        // The replacement is cached and reused.
        core.run_agent(&record.id, "third").await.unwrap();
        assert_eq!(sessions.load(Ordering::SeqCst), 2);
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn resume_fallback_only_for_typed_stale_handle() {
        let home = tempfile::tempdir().unwrap();
        let sessions = Arc::new(AtomicUsize::new(0));
        let resume_failure = Arc::new(AtomicUsize::new(1));
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(CountingClient {
            provider: "mock",
            pending: Arc::new(AtomicBool::new(false)),
            sessions: sessions.clone(),
            turns: Arc::new(AtomicUsize::new(0)),
            flags: Default::default(),
            dead_first: false,
            shutdown_started: Arc::new(AtomicBool::new(false)),
            shutdown_release: Arc::new(AtomicBool::new(true)),
            resume_failure: resume_failure.clone(),
            closes: Arc::new(AtomicUsize::new(0)),
            active: Arc::new(AtomicBool::new(false)),
            close_release: Arc::new(AtomicBool::new(true)),
        }))
        .await;
        core.start_with_mode(StartMode::Primary).await.unwrap();
        let record = core
            .create_agent(AgentSessionConfig {
                provider: "mock".into(),
                cwd: home.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        // Persist a handle so ensure_session resumes.
        {
            let owned_id = record.id.clone();
            core.registry_blocking(move |registry| {
                registry.get_mut(&owned_id).unwrap().persistence = Some(crate::PersistenceHandle {
                    provider: "mock".into(),
                    session_id: "old".into(),
                    native_handle: None,
                    metadata: None,
                });
            })
            .await;
        }
        // Stale handle: fresh session fallback, turn runs.
        core.run_agent(&record.id, "hello").await.unwrap();
        assert_eq!(sessions.load(Ordering::SeqCst), 1);
        // Auth/config resume failure propagates; no fresh
        // session masks it. Evict the cached session first.
        core.inner.sessions.lock().await.remove(&record.id);
        resume_failure.store(2, Ordering::SeqCst);
        let err = core.run_agent(&record.id, "again").await.unwrap_err();
        assert!(err.to_string().contains("unauthorized"), "{err}");
        assert_eq!(sessions.load(Ordering::SeqCst), 1, "no fallback session");
        core.stop().await.unwrap();
    }

    /// Regression (dogfood loop 33): a session-open failure on a
    /// fresh agent (bad model / provider binary) propagated
    /// without settling, leaving the agent in `initializing`
    /// forever so `wait` never returned. The error still
    /// propagates, but status/last-error settle as a turn
    /// failure with code `turn_failed`.
    #[tokio::test]
    async fn session_open_failure_settles_error_not_initializing() {
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(CountingClient {
            provider: "mock",
            pending: Arc::new(AtomicBool::new(false)),
            sessions: Arc::new(AtomicUsize::new(0)),
            turns: Arc::new(AtomicUsize::new(0)),
            flags: Default::default(),
            dead_first: false,
            shutdown_started: Arc::new(AtomicBool::new(false)),
            shutdown_release: Arc::new(AtomicBool::new(true)),
            // Auth/config resume failure at session open.
            resume_failure: Arc::new(AtomicUsize::new(2)),
            closes: Arc::new(AtomicUsize::new(0)),
            active: Arc::new(AtomicBool::new(false)),
            close_release: Arc::new(AtomicBool::new(true)),
        }))
        .await;
        core.start_with_mode(StartMode::Primary).await.unwrap();
        let record = core
            .create_agent(AgentSessionConfig {
                provider: "mock".into(),
                cwd: home.path().to_string_lossy().into_owned(),
                model: Some("bogus-model".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        {
            let owned_id = record.id.clone();
            core.registry_blocking(move |registry| {
                registry.get_mut(&owned_id).unwrap().persistence = Some(crate::PersistenceHandle {
                    provider: "mock".into(),
                    session_id: "old".into(),
                    native_handle: None,
                    metadata: None,
                });
            })
            .await;
        }
        assert_eq!(
            core.snapshot(&record.id).unwrap().record.last_status,
            AgentStatus::Initializing
        );
        let err = core.run_agent(&record.id, "hi").await.unwrap_err();
        assert!(err.to_string().contains("unauthorized"), "{err}");
        let snap = core.snapshot(&record.id).unwrap();
        assert_eq!(snap.record.last_status, AgentStatus::Error);
        assert!(
            snap.record
                .last_error
                .as_deref()
                .is_some_and(|e| e.contains("unauthorized")),
            "{:?}",
            snap.record.last_error
        );
        assert_eq!(snap.record.last_error_code.as_deref(), Some("turn_failed"));
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn registry_replace_evicts_idle_removed_and_retired_shuts_down_at_stop() {
        let home = tempfile::tempdir().unwrap();
        let closes = Arc::new(AtomicUsize::new(0));
        let active = Arc::new(AtomicBool::new(false));
        let shutdown_started = Arc::new(AtomicBool::new(false));
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(CountingClient {
            provider: "mock",
            pending: Arc::new(AtomicBool::new(false)),
            sessions: Arc::new(AtomicUsize::new(0)),
            turns: Arc::new(AtomicUsize::new(0)),
            flags: Default::default(),
            dead_first: false,
            shutdown_started: shutdown_started.clone(),
            shutdown_release: Arc::new(AtomicBool::new(true)),
            resume_failure: Arc::new(AtomicUsize::new(0)),
            closes: closes.clone(),
            active: active.clone(),
            close_release: Arc::new(AtomicBool::new(true)),
        }))
        .await;
        core.start_with_mode(StartMode::Primary).await.unwrap();
        let record = core
            .create_agent(AgentSessionConfig {
                provider: "mock".into(),
                cwd: home.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        core.run_agent(&record.id, "hello").await.unwrap();
        // Mid-turn session of a removed provider is not evicted.
        active.store(true, Ordering::SeqCst);
        core.replace_provider_registry(ProviderRegistry::new())
            .await;
        assert_eq!(closes.load(Ordering::SeqCst), 0);
        assert!(core.inner.sessions.lock().await.contains_key(&record.id));
        // Once idle, the next ensure evicts it and the removed
        // provider is unavailable — no cache serving forever.
        active.store(false, Ordering::SeqCst);
        let err = core.run_agent(&record.id, "again").await.unwrap_err();
        assert!(
            matches!(err, AgentsError::ProviderUnavailable(_)),
            "{err:?}"
        );
        assert_eq!(closes.load(Ordering::SeqCst), 1);
        // Retired client shuts down at stop, not at replace.
        assert!(!shutdown_started.load(Ordering::SeqCst));
        core.stop().await.unwrap();
        assert!(shutdown_started.load(Ordering::SeqCst));
    }

    fn counting_client(
        shutdown_started: Arc<AtomicBool>,
        shutdown_release: Arc<AtomicBool>,
        closes: Arc<AtomicUsize>,
        active: Arc<AtomicBool>,
        close_release: Arc<AtomicBool>,
    ) -> CountingClient {
        counting_client_for(
            "mock",
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicBool::new(false)),
            shutdown_started,
            shutdown_release,
            closes,
            active,
            close_release,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn counting_client_for(
        provider: &'static str,
        sessions: Arc<AtomicUsize>,
        pending: Arc<AtomicBool>,
        shutdown_started: Arc<AtomicBool>,
        shutdown_release: Arc<AtomicBool>,
        closes: Arc<AtomicUsize>,
        active: Arc<AtomicBool>,
        close_release: Arc<AtomicBool>,
    ) -> CountingClient {
        CountingClient {
            provider,
            pending,
            sessions,
            turns: Arc::new(AtomicUsize::new(0)),
            flags: Default::default(),
            dead_first: false,
            shutdown_started,
            shutdown_release,
            resume_failure: Arc::new(AtomicUsize::new(0)),
            closes,
            active,
            close_release,
        }
    }

    fn mock_config(home: &std::path::Path) -> AgentSessionConfig {
        AgentSessionConfig {
            provider: "mock".into(),
            cwd: home.to_string_lossy().into_owned(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn registry_replace_prunes_retired_client_with_no_live_sessions() {
        // No session ever created: the retired client shuts down
        // at replace time instead of leaking until core stop.
        let home = tempfile::tempdir().unwrap();
        let shutdown_started = Arc::new(AtomicBool::new(false));
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(counting_client(
            shutdown_started.clone(),
            Arc::new(AtomicBool::new(true)),
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(true)),
        )))
        .await;
        core.start_with_mode(StartMode::Primary).await.unwrap();
        core.replace_provider_registry(ProviderRegistry::new())
            .await;
        assert!(
            shutdown_started.load(Ordering::SeqCst),
            "retired client with no live sessions pruned on reload"
        );
        assert!(core.inner.retired_clients.lock().await.is_empty());
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn registry_replace_prunes_retired_after_session_goes_idle() {
        // Mid-turn at replace: client stays retired. Once idle,
        // the next replace evicts the session and prunes it —
        // no waiting for core stop.
        let home = tempfile::tempdir().unwrap();
        let shutdown_started = Arc::new(AtomicBool::new(false));
        let closes = Arc::new(AtomicUsize::new(0));
        let active = Arc::new(AtomicBool::new(false));
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(counting_client(
            shutdown_started.clone(),
            Arc::new(AtomicBool::new(true)),
            closes.clone(),
            active.clone(),
            Arc::new(AtomicBool::new(true)),
        )))
        .await;
        core.start_with_mode(StartMode::Primary).await.unwrap();
        let record = core.create_agent(mock_config(home.path())).await.unwrap();
        core.run_agent(&record.id, "hello").await.unwrap();
        active.store(true, Ordering::SeqCst);
        core.replace_provider_registry(ProviderRegistry::new())
            .await;
        assert!(
            !shutdown_started.load(Ordering::SeqCst),
            "live session backs it"
        );
        assert_eq!(core.inner.retired_clients.lock().await.len(), 1);
        active.store(false, Ordering::SeqCst);
        core.replace_provider_registry(ProviderRegistry::new())
            .await;
        assert_eq!(closes.load(Ordering::SeqCst), 1, "idle session evicted");
        assert!(
            shutdown_started.load(Ordering::SeqCst),
            "retired client pruned once no live sessions remain"
        );
        assert!(core.inner.retired_clients.lock().await.is_empty());
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn registry_replace_rebuilt_client_kept_while_session_live() {
        // Same provider id rebuilt with an unchanged config
        // fingerprint (both unknown here): the live session is
        // kept and the old client backs it; after the session
        // closes, the next replace prunes the old client only.
        // A changed fingerprint evicts instead — see
        // registry_replace_changed_fingerprint_evicts_idle_only.
        let home = tempfile::tempdir().unwrap();
        let old_shutdown = Arc::new(AtomicBool::new(false));
        let new_shutdown = Arc::new(AtomicBool::new(false));
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(counting_client(
            old_shutdown.clone(),
            Arc::new(AtomicBool::new(true)),
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(true)),
        )))
        .await;
        core.start_with_mode(StartMode::Primary).await.unwrap();
        let record = core.create_agent(mock_config(home.path())).await.unwrap();
        core.run_agent(&record.id, "hello").await.unwrap();
        let mut registry = ProviderRegistry::new();
        registry.register(Arc::new(counting_client(
            new_shutdown.clone(),
            Arc::new(AtomicBool::new(true)),
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(true)),
        )));
        core.replace_provider_registry(registry).await;
        assert!(
            !old_shutdown.load(Ordering::SeqCst),
            "old client backs live session"
        );
        assert!(
            core.inner.sessions.lock().await.contains_key(&record.id),
            "unchanged fingerprint keeps the live session"
        );
        core.close_agent(&record.id).await.unwrap();
        let mut registry = ProviderRegistry::new();
        registry.register(Arc::new(counting_client(
            new_shutdown.clone(),
            Arc::new(AtomicBool::new(true)),
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(true)),
        )));
        core.replace_provider_registry(registry).await;
        assert!(old_shutdown.load(Ordering::SeqCst), "old client pruned");
        core.stop().await.unwrap();
        assert!(
            new_shutdown.load(Ordering::SeqCst),
            "current client shuts at stop"
        );
    }

    #[tokio::test]
    async fn registry_replace_changed_fingerprint_evicts_idle_only() {
        // Patch provider A's env: idle A respawns under the
        // new config on the next turn, B is untouched, and a
        // rebuild-all with unchanged fingerprints (unrelated
        // daemon patch / MCP reload) evicts nobody. A
        // mid-turn/pending A session finishes first and
        // evicts at the next ensure.
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        let fp = |provider: &str, env: &str| {
            let over: crate::config::ProviderOverride = serde_json::from_value(
                serde_json::json!({ "extends": "mock", "env": { "TOKEN": env } }),
            )
            .unwrap();
            provider_config_fingerprint(provider, Some(&over), serde_json::json!({}))
        };
        // (sessions, closes, active, pending) per client.
        type Counters = (
            Arc<AtomicUsize>,
            Arc<AtomicUsize>,
            Arc<AtomicBool>,
            Arc<AtomicBool>,
        );
        let counters = || -> Counters {
            (
                Arc::new(AtomicUsize::new(0)),
                Arc::new(AtomicUsize::new(0)),
                Arc::new(AtomicBool::new(false)),
                Arc::new(AtomicBool::new(false)),
            )
        };
        let client = |provider: &'static str, c: &Counters| {
            counting_client_for(
                provider,
                c.0.clone(),
                c.3.clone(),
                Arc::new(AtomicBool::new(false)),
                Arc::new(AtomicBool::new(true)),
                c.1.clone(),
                c.2.clone(),
                Arc::new(AtomicBool::new(true)),
            )
        };
        let a_old = counters();
        let b_old = counters();
        let mut registry = ProviderRegistry::new();
        registry.register(Arc::new(client("prov-a", &a_old)));
        registry.set_fingerprint("prov-a", fp("prov-a", "old"));
        registry.register(Arc::new(client("prov-b", &b_old)));
        registry.set_fingerprint("prov-b", fp("prov-b", "same"));
        core.register_provider_registry(registry).await;
        core.start_with_mode(StartMode::Primary).await.unwrap();
        let mut records = Vec::new();
        for provider in ["prov-a", "prov-b"] {
            let record = core
                .create_agent(AgentSessionConfig {
                    provider: provider.into(),
                    cwd: home.path().to_string_lossy().into_owned(),
                    ..Default::default()
                })
                .await
                .unwrap();
            core.run_agent(&record.id, "hello").await.unwrap();
            records.push(record);
        }
        assert_eq!(a_old.0.load(Ordering::SeqCst), 1);
        assert_eq!(b_old.0.load(Ordering::SeqCst), 1);

        // Rebuild-all, fingerprints unchanged: nobody evicts,
        // next turns reuse the old sessions.
        let a_rebuilt = counters();
        let b_rebuilt = counters();
        let mut registry = ProviderRegistry::new();
        registry.register(Arc::new(client("prov-a", &a_rebuilt)));
        registry.set_fingerprint("prov-a", fp("prov-a", "old"));
        registry.register(Arc::new(client("prov-b", &b_rebuilt)));
        registry.set_fingerprint("prov-b", fp("prov-b", "same"));
        core.replace_provider_registry(registry).await;
        assert_eq!(a_old.1.load(Ordering::SeqCst), 0, "unchanged A kept");
        assert_eq!(b_old.1.load(Ordering::SeqCst), 0, "unchanged B kept");
        core.run_agent(&records[0].id, "again").await.unwrap();
        assert_eq!(a_rebuilt.0.load(Ordering::SeqCst), 0, "A session reused");

        // A's env changes while A is mid-turn with a pending
        // permission: no eviction at replace.
        a_old.2.store(true, Ordering::SeqCst);
        a_old.3.store(true, Ordering::SeqCst);
        let a_new = counters();
        let b_new = counters();
        let mut registry = ProviderRegistry::new();
        registry.register(Arc::new(client("prov-a", &a_new)));
        registry.set_fingerprint("prov-a", fp("prov-a", "new"));
        registry.register(Arc::new(client("prov-b", &b_new)));
        registry.set_fingerprint("prov-b", fp("prov-b", "same"));
        core.replace_provider_registry(registry).await;
        assert_eq!(a_old.1.load(Ordering::SeqCst), 0, "mid-turn A kept");
        assert_eq!(b_old.1.load(Ordering::SeqCst), 0, "B untouched");

        // Once idle, the next A turn evicts the old session
        // and respawns under the new client (new env).
        a_old.2.store(false, Ordering::SeqCst);
        a_old.3.store(false, Ordering::SeqCst);
        core.run_agent(&records[0].id, "new env").await.unwrap();
        assert_eq!(a_old.1.load(Ordering::SeqCst), 1, "stale A evicted");
        assert_eq!(a_new.0.load(Ordering::SeqCst), 1, "A respawned new");
        // B never respawned: its old session still serves.
        core.run_agent(&records[1].id, "still").await.unwrap();
        assert_eq!(b_old.1.load(Ordering::SeqCst), 0, "B session kept");
        assert_eq!(b_new.0.load(Ordering::SeqCst), 0, "B not respawned");
        assert_eq!(b_old.0.load(Ordering::SeqCst), 1);
        // Idle at replace time: B's fingerprint change evicts
        // immediately, without waiting for the next turn.
        let b_changed = counters();
        let mut registry = ProviderRegistry::new();
        registry.register(Arc::new(client("prov-a", &counters())));
        registry.set_fingerprint("prov-a", fp("prov-a", "new"));
        registry.register(Arc::new(client("prov-b", &b_changed)));
        registry.set_fingerprint("prov-b", fp("prov-b", "changed"));
        core.replace_provider_registry(registry).await;
        assert_eq!(b_old.1.load(Ordering::SeqCst), 1, "idle stale B evicted");
        core.run_agent(&records[1].id, "new env").await.unwrap();
        assert_eq!(b_changed.0.load(Ordering::SeqCst), 1, "B respawned new");
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn registry_replace_twice_prunes_unbacked_retired_instance() {
        // Session backed by client2; replacing client2->client3
        // keeps client2, replacing client3->client4 prunes
        // client3 immediately (no session ever used it) even
        // though a live session for the provider exists.
        // Provider-id pruning kept every retired instance.
        let home = tempfile::tempdir().unwrap();
        let flags: Vec<Arc<AtomicBool>> =
            (0..4).map(|_| Arc::new(AtomicBool::new(false))).collect();
        let make = |flag: Arc<AtomicBool>| {
            counting_client(
                flag,
                Arc::new(AtomicBool::new(true)),
                Arc::new(AtomicUsize::new(0)),
                Arc::new(AtomicBool::new(false)),
                Arc::new(AtomicBool::new(true)),
            )
        };
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(make(flags[0].clone())))
            .await;
        core.start_with_mode(StartMode::Primary).await.unwrap();
        let record = core.create_agent(mock_config(home.path())).await.unwrap();
        core.run_agent(&record.id, "hello").await.unwrap();
        for flag in &flags[1..] {
            let mut registry = ProviderRegistry::new();
            registry.register(Arc::new(make(flag.clone())));
            core.replace_provider_registry(registry).await;
        }
        assert!(
            !flags[0].load(Ordering::SeqCst),
            "client1 backs the live session"
        );
        assert!(
            flags[1].load(Ordering::SeqCst) && flags[2].load(Ordering::SeqCst),
            "unbacked retired instances pruned across replaces"
        );
        assert!(!flags[3].load(Ordering::SeqCst), "current client live");
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn stop_closes_sessions_and_clients_in_parallel() {
        // Two live sessions whose closes block on a gate, plus a
        // retired and a current client whose shutdowns block:
        // both phases must start every close/shutdown before any
        // is released (sequential teardown would start only one).
        let home = tempfile::tempdir().unwrap();
        let closes = Arc::new(AtomicUsize::new(0));
        let close_release = Arc::new(AtomicBool::new(false));
        let shutdown_release = Arc::new(AtomicBool::new(false));
        let old_shutdown = Arc::new(AtomicBool::new(false));
        let new_shutdown = Arc::new(AtomicBool::new(false));
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(counting_client(
            old_shutdown.clone(),
            shutdown_release.clone(),
            closes.clone(),
            Arc::new(AtomicBool::new(false)),
            close_release.clone(),
        )))
        .await;
        core.start_with_mode(StartMode::Primary).await.unwrap();
        for _ in 0..2 {
            let record = core.create_agent(mock_config(home.path())).await.unwrap();
            core.run_agent(&record.id, "hello").await.unwrap();
        }
        // Rebuild the provider: old client retires (kept, live
        // sessions), new client is current at stop.
        let mut registry = ProviderRegistry::new();
        registry.register(Arc::new(counting_client(
            new_shutdown.clone(),
            shutdown_release.clone(),
            closes.clone(),
            Arc::new(AtomicBool::new(false)),
            close_release.clone(),
        )));
        core.replace_provider_registry(registry).await;
        assert!(!old_shutdown.load(Ordering::SeqCst));

        let stop_core = core.clone();
        let stop = tokio::spawn(async move { stop_core.stop().await });
        // Session phase: both closes start while gated.
        for _ in 0..200 {
            if closes.load(Ordering::SeqCst) >= 2 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(
            closes.load(Ordering::SeqCst),
            2,
            "both session closes started in parallel"
        );
        close_release.store(true, Ordering::SeqCst);
        // Client phase: both shutdowns start while gated.
        for _ in 0..200 {
            if old_shutdown.load(Ordering::SeqCst) && new_shutdown.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!(
            old_shutdown.load(Ordering::SeqCst) && new_shutdown.load(Ordering::SeqCst),
            "retired + current client shutdowns started in parallel"
        );
        shutdown_release.store(true, Ordering::SeqCst);
        stop.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn weak_per_id_maps_prune_dead_entries() {
        let home = tempfile::tempdir().unwrap();
        let (core, _sessions, _turns) = counting_core(home.path()).await;
        // Same lock while a holder lives; pruned once dropped.
        let lock = core.agent_op_lock("agent-a").await;
        let same = core.agent_op_lock("agent-a").await;
        assert!(Arc::ptr_eq(&lock, &same), "live lock is shared");
        drop(lock);
        drop(same);
        let _other = core.agent_op_lock("agent-b").await;
        assert_eq!(
            core.inner.op_locks.lock().await.len(),
            1,
            "dead op_lock entry pruned on access"
        );
        // Same for workspace lanes.
        let lane = core.workspace_lane("ws-a").await;
        let same_lane = core.workspace_lane("ws-a").await;
        assert!(Arc::ptr_eq(&lane, &same_lane), "live lane is shared");
        drop(lane);
        drop(same_lane);
        let _other_lane = core.workspace_lane("ws-b").await;
        assert_eq!(
            core.inner.workspace_lanes.lock().await.len(),
            1,
            "dead workspace lane entry pruned on access"
        );
    }

    #[tokio::test]
    async fn queue_version_pruned_on_delete_and_cursor_never_reused() {
        let home = tempfile::tempdir().unwrap();
        let (core, _sessions, _turns) = counting_core(home.path()).await;
        core.start_with_mode(StartMode::Primary).await.unwrap();
        let record = core.create_agent(mock_config(home.path())).await.unwrap();
        core.publish_queue_changed(&record.id);
        let cursor_before = core.queue_cursor(&record.id);
        core.delete_agent(&record.id).await.unwrap();
        assert!(
            !core
                .inner
                .queue_versions
                .lock()
                .unwrap()
                .contains_key(&record.id),
            "queue version entry pruned on delete"
        );
        // A stray publish for the gone id mints a fresh global
        // version, never the cursor a client already holds.
        core.publish_queue_changed(&record.id);
        assert_ne!(core.queue_cursor(&record.id), cursor_before);
        core.stop().await.unwrap();
    }

    #[test]
    fn finish_and_schedule_ids_do_not_collide_on_clock() {
        // Same child, back-to-back: uuid suffix, never equal.
        let a = finish_notice_message_id("child-1");
        let b = finish_notice_message_id("child-1");
        assert_ne!(a, b);
        assert!(a.starts_with("finish-child-1-"), "{a}");
        let suffix = a.rsplit('-').next().unwrap();
        assert!(uuid::Uuid::parse_str(suffix).is_ok(), "uuid suffix: {a}");
        // Same instant, different schedules: distinct run ids
        // carrying the schedule id.
        let at = Utc::now();
        let run_a = schedule_run_id("sched-a", at);
        let run_b = schedule_run_id("sched-b", at);
        assert_ne!(run_a, run_b);
        assert!(run_a.starts_with("run-sched-a-"), "{run_a}");
        assert!(run_b.starts_with("run-sched-b-"), "{run_b}");
    }

    /// Parent + child (notify-on-finish at its default) on a
    /// started primary core, for the finish-notice tests.
    async fn parent_child_core(home: &std::path::Path) -> (AgentsCore, AgentRecord, AgentRecord) {
        let (core, _sessions, _turns) = counting_core(home).await;
        core.start_with_mode(StartMode::Primary).await.unwrap();
        let parent = core.create_agent(mock_config(home)).await.unwrap();
        let child = core
            .create_agent(AgentSessionConfig {
                parent_agent_id: Some(parent.id.clone()),
                ..mock_config(home)
            })
            .await
            .unwrap();
        (core, parent, child)
    }

    #[tokio::test]
    async fn finish_notice_skips_missing_and_archived_parent_without_ghost_queue() {
        let home = tempfile::tempdir().unwrap();
        let (core, parent, child) = parent_child_core(home.path()).await;
        // Archived while still recorded running (the archive
        // race the notice can land in): no queue entry and no
        // durable queue row for the parent.
        {
            let owned_id = parent.id.clone();
            core.registry_blocking(move |registry| {
                let record = registry.get_mut(&owned_id).unwrap();
                record.archived_at = Some(Utc::now());
                record.last_status = AgentStatus::Running;
            })
            .await;
        }
        core.run_agent(&child.id, "hi").await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert!(
            core.queued_messages(&parent.id).await.is_empty(),
            "archived parent must not queue a finish notice"
        );
        assert!(
            !core.inner.queues.lock().await.contains_key(&parent.id),
            "archived parent must not mint a queue entry"
        );
        #[cfg(feature = "sqlite")]
        assert_eq!(persisted_queue_len(home.path(), &parent.id), 0);

        // Parent gone entirely: a missing parent used to read
        // as "running" and mint the same ghost queue + row.
        core.delete_agent(&parent.id).await.unwrap();
        core.run_agent(&child.id, "again").await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert!(
            !core.inner.queues.lock().await.contains_key(&parent.id),
            "missing parent must not mint a queue entry"
        );
        #[cfg(feature = "sqlite")]
        assert_eq!(persisted_queue_len(home.path(), &parent.id), 0);
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn finish_notice_generation_rechecked_in_spawn_queues_for_running_parent() {
        let home = tempfile::tempdir().unwrap();
        let (core, parent, child) = parent_child_core(home.path()).await;
        // Idle parent, live epoch: the notice runs a turn at
        // once under the captured generation, as before.
        let generation = core.current_generation().unwrap();
        core.notify_parent_finished(&child.id, true, generation);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let timeline = core.timeline_snapshot(&parent.id).await;
            if timeline
                .iter()
                .any(|item| format!("{:?}", item.kind).contains("finished its work"))
            {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "idle parent never got the finish turn: {timeline:?}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        {
            let owned_id = parent.id.clone();
            core.registry_blocking(move |registry| {
                registry.get_mut(&owned_id).unwrap().last_status = AgentStatus::Running;
            })
            .await;
        }
        // A superseded epoch's notice (stop+restart landed
        // between the child's settle and the spawn running)
        // queues nothing in the live epoch.
        core.notify_parent_finished(&child.id, true, generation.wrapping_add(1));
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert!(
            core.queued_messages(&parent.id).await.is_empty(),
            "stale-generation notice must not queue"
        );
        // The live epoch's notice queues behind the running
        // parent, as before.
        core.notify_parent_finished(&child.id, true, generation);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let queued = core.queued_messages(&parent.id).await;
            if queued.len() == 1 {
                assert!(
                    queued[0].text.contains("finished its work"),
                    "{}",
                    queued[0].text
                );
                assert_eq!(queued[0].sender, MessageSenderKind::Agent);
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "finish notice never queued: {queued:?}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn finish_notice_queue_full_admit_error_not_published_as_queued() {
        let home = tempfile::tempdir().unwrap();
        let (core, parent, child) = parent_child_core(home.path()).await;
        {
            let owned_id = parent.id.clone();
            core.registry_blocking(move |registry| {
                registry.get_mut(&owned_id).unwrap().last_status = AgentStatus::Running;
            })
            .await;
        }
        // Fill the parent queue to its 100-message cap so the
        // notice admit fails.
        {
            let mut queues = core.inner.queues.lock().await;
            let queue = queues
                .entry(parent.id.clone())
                .or_insert_with(MessageQueue::new);
            for i in 0..100 {
                queue
                    .admit(QueuedMessage {
                        message_id: format!("fill-{i}"),
                        text: "queued".into(),
                        sender: MessageSenderKind::Human,
                        behavior: ActiveTurnBehavior::Queue,
                        seq: 0,
                        provider_switch: None,
                        dispatching: false,
                        has_receipt: false,
                    })
                    .unwrap();
            }
        }
        let cursor_before = core.queue_cursor(&parent.id);
        let generation = core.current_generation().unwrap();
        core.notify_parent_finished(&child.id, true, generation);
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let queued = core.queued_messages(&parent.id).await;
        assert_eq!(queued.len(), 100);
        assert!(
            queued.iter().all(|m| !m.text.contains("finished its work")),
            "refused notice must not be in the queue"
        );
        // The admit error is logged, not swallowed into a
        // persist+publish that reads as a queued notice.
        assert_eq!(
            core.queue_cursor(&parent.id),
            cursor_before,
            "failed admit must not publish a queue change"
        );
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn secondary_and_readonly_load_without_recovery() {
        for mode in [StartMode::Secondary, StartMode::ReadOnly] {
            let home = tempfile::tempdir().unwrap();
            let seeded = seed_home(home.path());
            let (core, sessions, turns) = counting_core(home.path()).await;
            core.start_with_mode(mode).await.unwrap();
            // Give any (wrongly) spawned resume/queue/ticker work
            // a chance to run before asserting nothing happened.
            tokio::time::sleep(std::time::Duration::from_millis(150)).await;

            assert_eq!(core.start_mode(), Some(mode));
            let snapshot = core.snapshot(&seeded.agent_id).unwrap();
            assert_eq!(snapshot.record.last_status, AgentStatus::Running);
            assert!(
                core.queued_messages(&seeded.agent_id).await.is_empty(),
                "queue must not be restored into memory"
            );
            assert_eq!(core.due_schedules(Utc::now()).await.len(), 1);
            // Explicit background sweeps are primary-only no-ops.
            core.tick_schedules(Utc::now()).await;
            assert!(core.collect_idle_runtimes(Utc::now()).await.is_empty());
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;

            assert_eq!(
                sessions.load(Ordering::SeqCst),
                0,
                "{mode:?} created a session"
            );
            assert_eq!(turns.load(Ordering::SeqCst), 0, "{mode:?} ran a turn");
            assert!(core.inner.observations.lock().await.is_empty());
            assert!(!home.path().join("schedules").join(".claims").exists());
            assert_seeded_untouched(&seeded);
            #[cfg(feature = "sqlite")]
            assert_eq!(persisted_queue_len(home.path(), &seeded.agent_id), 1);
            core.stop().await.unwrap();
        }
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn secondary_persist_queue_never_wipes_daemon_rows() {
        // A secondary core's in-memory queue map starts empty;
        // mirroring it would erase the primary's persisted
        // queue for the agent (switch/archive/delete paths all
        // persist after mutating).
        let home = tempfile::tempdir().unwrap();
        let seeded = seed_home(home.path());
        assert_eq!(persisted_queue_len(home.path(), &seeded.agent_id), 1);
        let (core, _sessions, _turns) = counting_core(home.path()).await;
        core.start_with_mode(StartMode::Secondary).await.unwrap();
        core.persist_queue(&seeded.agent_id).await.unwrap();
        assert_eq!(persisted_queue_len(home.path(), &seeded.agent_id), 1);
        core.stop().await.unwrap();
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn persist_queue_skips_unchanged_and_retries_after_failure() {
        let home = tempfile::tempdir().unwrap();
        let (core, _sessions, _turns) = counting_core(home.path()).await;
        core.start_with_mode(StartMode::Primary).await.unwrap();
        let agent_id = core
            .create_agent(mock_config(home.path()))
            .await
            .unwrap()
            .id;
        {
            let mut queues = core.inner.queues.lock().await;
            queues
                .entry(agent_id.clone())
                .or_insert_with(MessageQueue::new)
                .admit(seed_queued("q1", false))
                .unwrap();
        }
        core.persist_queue(&agent_id).await.unwrap();
        assert_eq!(persisted_queue_len(home.path(), &agent_id), 1);

        // External row appears behind the core's back: an
        // unchanged persist must skip the whole-queue replace
        // (the external row survives), proving no sync ran.
        let enqueue_external = |recipient: &str| {
            let ensured = crate::store::ensure_sqlite_store(home.path()).unwrap();
            ensured
                .store
                .queue_store()
                .enqueue(agents_store::EnqueueStoreInput {
                    id: "external".into(),
                    recipient_id: recipient.to_string(),
                    enqueued_at: Utc::now().to_rfc3339(),
                    text: "external".into(),
                    attachments: serde_json::json!([]),
                    source: None,
                    session_mode: None,
                    provider_switch: None,
                    unarchive: false,
                    clear_pending_permissions: false,
                    urgency: None,
                    held: false,
                    fingerprint: None,
                    insert_before_id: None,
                })
                .unwrap();
        };
        enqueue_external(&agent_id);
        assert_eq!(persisted_queue_len(home.path(), &agent_id), 2);
        core.persist_queue(&agent_id).await.unwrap();
        assert_eq!(
            persisted_queue_len(home.path(), &agent_id),
            2,
            "unchanged queue+held persist must skip the sync"
        );

        // A dispatching flip alone also skips: the durable
        // mirror lands desired rows queued either way, so the
        // external row still survives the persist.
        core.inner
            .queues
            .lock()
            .await
            .get_mut(&agent_id)
            .unwrap()
            .set_dispatching("q1", true);
        core.persist_queue(&agent_id).await.unwrap();
        assert_eq!(
            persisted_queue_len(home.path(), &agent_id),
            2,
            "dispatching-only persist must skip the sync"
        );
        core.inner
            .queues
            .lock()
            .await
            .get_mut(&agent_id)
            .unwrap()
            .set_dispatching("q1", false);

        // Held flip (Stop, then reopen) is a change: both sync.
        core.inner
            .queues
            .lock()
            .await
            .get_mut(&agent_id)
            .unwrap()
            .hold();
        core.persist_queue(&agent_id).await.unwrap();
        assert_eq!(persisted_queue_len(home.path(), &agent_id), 1);
        core.inner
            .queues
            .lock()
            .await
            .get_mut(&agent_id)
            .unwrap()
            .reopen();
        core.persist_queue(&agent_id).await.unwrap();
        assert_eq!(persisted_queue_len(home.path(), &agent_id), 1);

        // A failed persist records no fingerprint: the same
        // mutated queue retries and lands once the freeze lifts.
        {
            let mut queues = core.inner.queues.lock().await;
            queues
                .get_mut(&agent_id)
                .unwrap()
                .admit(seed_queued("q2", false))
                .unwrap();
        }
        *core.inner.queue_store_error.lock().await = Some("boom".into());
        assert!(core.persist_queue(&agent_id).await.is_err());
        *core.inner.queue_store_error.lock().await = None;
        enqueue_external(&agent_id);
        core.persist_queue(&agent_id).await.unwrap();
        let ensured = crate::store::ensure_sqlite_store(home.path()).unwrap();
        let timeline = crate::store::SqliteTimeline::from_store(ensured.store);
        let ids: Vec<String> = timeline
            .load_queues()
            .unwrap()
            .into_iter()
            .filter(|(id, _, _)| id == &agent_id)
            .flat_map(|(_, items, _)| items.into_iter().map(|item| item.message_id))
            .collect();
        assert_eq!(ids, vec!["q1".to_string(), "q2".to_string()]);

        // Claim-path sync updates the fingerprint too: admit
        // q3 through the receipt claim, withdraw it back to
        // the q1+q2 queue, and the persist must write (the
        // durable rows hold q3), not skip on the older
        // q1+q2 fingerprint.
        {
            let mut queues = core.inner.queues.lock().await;
            queues
                .get_mut(&agent_id)
                .unwrap()
                .admit(seed_queued("q3", true))
                .unwrap();
        }
        {
            let _guard = core.inner.queue_persist_lock.lock().await;
            let claimed = core
                .persist_queue_claiming_receipt(
                    &agent_id,
                    None,
                    Some((
                        "q3",
                        "text q3",
                        MessageSenderKind::Human,
                        ActiveTurnBehavior::Queue,
                    )),
                )
                .await
                .unwrap();
            assert!(claimed.is_none(), "fresh claim owns dispatch");
        }
        assert_eq!(persisted_queue_len(home.path(), &agent_id), 3);
        core.inner
            .queues
            .lock()
            .await
            .get_mut(&agent_id)
            .unwrap()
            .withdraw("q3")
            .unwrap();
        core.persist_queue(&agent_id).await.unwrap();
        assert_eq!(
            persisted_queue_len(home.path(), &agent_id),
            2,
            "revert after claim-sync must not skip"
        );

        // Restart semantics: fingerprints clear on restore, so
        // rows for an unknown agent are cleared by the restore
        // re-sync even though this core persisted that id empty
        // (and would skip) before the restart.
        core.persist_queue("ghost").await.unwrap();
        enqueue_external("ghost");
        assert_eq!(persisted_queue_len(home.path(), "ghost"), 1);
        core.stop().await.unwrap();
        core.start_with_mode(StartMode::Primary).await.unwrap();
        assert_eq!(
            persisted_queue_len(home.path(), "ghost"),
            0,
            "restore re-sync must not skip on a stale fingerprint"
        );
        core.stop().await.unwrap();
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn timeline_count_reads_head_active_count_past_fetch_cap() {
        let home = tempfile::tempdir().unwrap();
        let (core, _sessions, _turns) = counting_core(home.path()).await;
        core.start_with_mode(StartMode::Primary).await.unwrap();
        let agent_id = core
            .create_agent(mock_config(home.path()))
            .await
            .unwrap()
            .id;
        assert_eq!(core.timeline_count(&agent_id).await, 0);
        assert_eq!(core.timeline_count("no-such-agent").await, 0);
        let items: Vec<TimelineItem> = (0..10_001)
            .map(|i| {
                TimelineItem::new(
                    None,
                    TimelineKind::UserMessage {
                        message_id: format!("m{i}"),
                        text: format!("row {i}"),
                    },
                )
            })
            .collect();
        let owned_id = agent_id.clone();
        core.sqlite_blocking(move |sqlite| sqlite.append_items(&owned_id, &items))
            .await
            .unwrap()
            .unwrap();
        // Exact past the old 10,000-row fetch cap.
        assert_eq!(core.timeline_count(&agent_id).await, 10_001);
        assert_eq!(
            core.timeline_head(&agent_id).await.unwrap().active_count,
            10_001
        );
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn archive_cascade_uses_children_snapshot_semantics() {
        let home = tempfile::tempdir().unwrap();
        let (core, _sessions, _turns) = counting_core(home.path()).await;
        core.start_with_mode(StartMode::Primary).await.unwrap();
        let parent = core.create_agent(mock_config(home.path())).await.unwrap();
        let make_child = |parent_id: String| {
            let core = core.clone();
            let home_path = home.path().to_path_buf();
            async move {
                core.create_agent(AgentSessionConfig {
                    parent_agent_id: Some(parent_id),
                    notify_on_finish: Some(false),
                    ..mock_config(&home_path)
                })
                .await
                .unwrap()
            }
        };
        let child = make_child(parent.id.clone()).await;
        let grandchild = make_child(child.id.clone()).await;
        let cross = make_child(parent.id.clone()).await;
        let already = make_child(parent.id.clone()).await;
        let already_at = Utc::now() - chrono::Duration::hours(1);
        {
            let (parent_id, child_id, grandchild_id, cross_id, already_id) = (
                parent.id.clone(),
                child.id.clone(),
                grandchild.id.clone(),
                cross.id.clone(),
                already.id.clone(),
            );
            core.registry_blocking(move |registry| {
                for id in [&parent_id, &child_id, &grandchild_id, &already_id] {
                    registry.get_mut(id).unwrap().workspace_id = Some("ws-1".into());
                }
                registry.get_mut(&cross_id).unwrap().workspace_id = Some("ws-2".into());
                registry.get_mut(&already_id).unwrap().archived_at = Some(already_at);
            })
            .await;
        }
        core.archive_agent(&parent.id).await.unwrap();
        for id in [&parent.id, &child.id, &grandchild.id] {
            assert!(
                core.snapshot(id).unwrap().record.archived_at.is_some(),
                "{id} archived by cascade"
            );
        }
        // Cross-workspace child detaches instead of archiving.
        let cross_record = core.snapshot(&cross.id).unwrap().record;
        assert!(cross_record.archived_at.is_none());
        assert_eq!(cross_record.parent_agent_id(), None);
        // Already-archived child is excluded from the snapshot:
        // its archived_at is untouched.
        assert_eq!(
            core.snapshot(&already.id).unwrap().record.archived_at,
            Some(already_at)
        );

        // Parent-label cycle: the cascade terminates via the
        // visiting set instead of deadlocking/re-entering.
        let a = core.create_agent(mock_config(home.path())).await.unwrap();
        let b = make_child(a.id.clone()).await;
        {
            let (a_id, b_id) = (a.id.clone(), b.id.clone());
            core.registry_blocking(move |registry| {
                label_insert_both(
                    &mut registry.get_mut(&a_id).unwrap().labels,
                    "parent-agent-id",
                    b_id,
                );
            })
            .await;
        }
        core.archive_agent(&a.id).await.unwrap();
        assert!(core.snapshot(&a.id).unwrap().record.archived_at.is_some());
        assert!(core.snapshot(&b.id).unwrap().record.archived_at.is_some());
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn readonly_missing_home_creates_nothing_and_refuses_mutations() {
        let base = tempfile::tempdir().unwrap();
        let home = base.path().join("missing").join("home");
        let (core, _sessions, _turns) = counting_core(&home).await;
        core.start_with_mode(StartMode::ReadOnly).await.unwrap();

        assert!(!home.exists(), "read-only start created the home");
        assert!(core.list_snapshots(true, true).is_empty());
        assert!(core.list_workspaces(true).await.is_empty());
        assert!(core.list_schedules().await.is_empty());

        let create = core
            .create_agent(AgentSessionConfig {
                provider: "mock".into(),
                cwd: "/tmp".into(),
                ..Default::default()
            })
            .await;
        assert!(
            matches!(create, Err(AgentsError::ReadOnly(_))),
            "{create:?}"
        );
        // Schedule/config paths historically bypassed
        // require_started; read-only must still refuse them.
        let schedule = core
            .create_schedule(
                "x".into(),
                ScheduleCadence::Every { every_ms: 1_000 },
                ScheduleTarget::Agent {
                    agent_id: "a".into(),
                },
            )
            .await;
        assert!(matches!(schedule, Err(AgentsError::ReadOnly(_))));
        assert!(matches!(
            core.save_daemon_config(&DaemonConfig::default()),
            Err(AgentsError::ReadOnly(_))
        ));
        assert!(matches!(
            core.create_project("/tmp").await,
            Err(AgentsError::ReadOnly(_))
        ));
        assert!(matches!(
            core.delete_schedule("deadbeef").await,
            Err(AgentsError::ReadOnly(_))
        ));
        assert!(!home.exists(), "read-only mutation created the home");

        // A read-only core is never upgraded in-process.
        assert!(matches!(
            core.start_with_mode(StartMode::Secondary).await,
            Err(AgentsError::AlreadyStarted)
        ));
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn readonly_mutations_on_seeded_home_all_refuse() {
        let home = tempfile::tempdir().unwrap();
        let seeded = seed_home(home.path());
        let (core, _sessions, turns) = counting_core(home.path()).await;
        core.start_with_mode(StartMode::ReadOnly).await.unwrap();
        let id = &seeded.agent_id;
        for result in [
            core.run_agent(id, "hi").await.map(|_| ()),
            core.archive_agent(id).await.map(|_| ()),
            core.delete_agent(id).await.map(|_| ()),
            core.close_agent(id).await,
            core.interrupt_agent(id).await.map(|_| ()),
            core.set_model(id, Some("m")).await,
            core.set_mode(id, "plan").await,
            core.acknowledge_attention(id).await,
            core.fork_agent(id, None).await.map(|_| ()),
            core.rewind_agent(id, "m1").await.map(|_| ()),
            core.create_workspace("p", "/tmp".into(), WorkspaceKind::Directory)
                .await
                .map(|_| ()),
            core.archive_workspace("w").await.map(|_| ()),
            core.restore_workspace("w").await.map(|_| ()),
        ] {
            assert!(
                matches!(result, Err(AgentsError::ReadOnly(_))),
                "{result:?}"
            );
        }
        let schedule_id = core.list_schedules().await[0].id.clone();
        assert!(matches!(
            core.pause_schedule(&schedule_id).await,
            Err(AgentsError::ReadOnly(_))
        ));
        assert!(matches!(
            core.update_schedule(
                &schedule_id,
                ScheduleUpdate {
                    prompt: Some("y".into()),
                    ..Default::default()
                },
            )
            .await,
            Err(AgentsError::ReadOnly(_))
        ));
        assert_eq!(turns.load(Ordering::SeqCst), 0);
        assert_seeded_untouched(&seeded);
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn secondary_explicit_create_works_without_repair() {
        let home = tempfile::tempdir().unwrap();
        let seeded = seed_home(home.path());
        let (core, _sessions, turns) = counting_core(home.path()).await;
        core.start_with_mode(StartMode::Secondary).await.unwrap();

        let created = core
            .create_agent(AgentSessionConfig {
                provider: "mock".into(),
                cwd: home.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        // Explicit work runs; the seeded running record is still
        // not repaired and its queue/schedule are untouched.
        core.run_agent(&created.id, "hello").await.unwrap();
        assert_eq!(turns.load(Ordering::SeqCst), 1);
        let schedule = core
            .create_schedule(
                "later".into(),
                ScheduleCadence::Every { every_ms: 60_000 },
                ScheduleTarget::Agent {
                    agent_id: created.id.clone(),
                },
            )
            .await
            .unwrap();
        assert!(core.get_schedule(&schedule.id).await.is_some());
        assert_eq!(
            core.snapshot(&seeded.agent_id).unwrap().record.last_status,
            AgentStatus::Running
        );
        assert_seeded_untouched(&seeded);
        #[cfg(feature = "sqlite")]
        assert_eq!(persisted_queue_len(home.path(), &seeded.agent_id), 1);
        core.stop().await.unwrap();
    }

    #[test]
    fn parallel_map_ordered_preserves_order() {
        let items: Vec<u64> = (0..100).collect();
        let out = parallel_map_ordered(items, 8, |i| i * 2);
        assert_eq!(out, (0..100).map(|i| i * 2).collect::<Vec<_>>());
        assert!(parallel_map_ordered(Vec::<u64>::new(), 8, |i| i).is_empty());
        assert_eq!(parallel_map_ordered(vec![1], 8, |i| i + 1), vec![2]);
    }

    #[test]
    fn external_state_fingerprint_tracks_registry_files() {
        let home = tempfile::tempdir().unwrap();
        let empty = external_state_fingerprint(home.path());
        assert_eq!(empty, external_state_fingerprint(home.path()));
        let agents = home.path().join("agents").join("proj");
        std::fs::create_dir_all(&agents).unwrap();
        std::fs::write(agents.join("a.json"), "{}").unwrap();
        let with_agent = external_state_fingerprint(home.path());
        assert_ne!(empty, with_agent);
        std::fs::write(agents.join("a.json"), "{\"x\":1}").unwrap();
        assert_ne!(with_agent, external_state_fingerprint(home.path()));
        std::fs::remove_file(agents.join("a.json")).unwrap();
        let projects = home.path().join("projects");
        std::fs::create_dir_all(&projects).unwrap();
        std::fs::write(projects.join("workspaces.json"), "[]").unwrap();
        assert_ne!(empty, external_state_fingerprint(home.path()));
    }

    #[tokio::test]
    async fn primary_refresh_sees_secondary_created_agent_and_workspace() {
        let home = tempfile::tempdir().unwrap();
        let (primary, _s, _t) = counting_core(home.path()).await;
        primary.start_with_mode(StartMode::Primary).await.unwrap();
        let (secondary, _s2, _t2) = counting_core(home.path()).await;
        secondary
            .start_with_mode(StartMode::Secondary)
            .await
            .unwrap();
        let created = secondary
            .create_agent(AgentSessionConfig {
                provider: "mock".into(),
                cwd: home.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        let project = secondary
            .create_project(&home.path().to_string_lossy())
            .await
            .unwrap();
        let ws = secondary
            .create_workspace(
                &project.project_id,
                home.path().to_string_lossy().into_owned(),
                WorkspaceKind::Directory,
            )
            .await
            .unwrap();
        assert!(primary.snapshot(&created.id).is_none());
        primary.refresh_external_state().await;
        assert!(primary.snapshot(&created.id).is_some());
        // Unchanged disk: the fingerprint skip still serves
        // the merged state (and concurrent refreshes coalesce).
        tokio::join!(
            primary.refresh_external_state(),
            primary.refresh_external_state()
        );
        assert!(primary.snapshot(&created.id).is_some());
        assert!(primary
            .list_workspaces(false)
            .await
            .iter()
            .any(|w| w.workspace_id == ws.workspace_id));
        // Secondary delete tombstones on next refresh.
        secondary.delete_agent(&created.id).await.unwrap();
        primary.refresh_external_state().await;
        assert!(primary.snapshot(&created.id).is_none());
        primary.stop().await.unwrap();
        secondary.stop().await.unwrap();
    }

    #[tokio::test]
    async fn readonly_reload_state_sees_external_change() {
        let home = tempfile::tempdir().unwrap();
        let seeded = seed_home(home.path());
        let (core, _sessions, _turns) = counting_core(home.path()).await;
        core.start_with_mode(StartMode::ReadOnly).await.unwrap();
        assert_eq!(
            core.snapshot(&seeded.agent_id).unwrap().record.last_status,
            AgentStatus::Running
        );
        // The daemon settles the agent in another process.
        {
            let mut registry = AgentRegistry::new(home.path().to_path_buf());
            registry.load_from_disk_without_migration().unwrap();
            let record = registry.get_mut(&seeded.agent_id).unwrap();
            record.last_status = AgentStatus::Idle;
            let snapshot = record.clone();
            registry.save(&snapshot).unwrap();
        }
        // Stale until reload (what `agents wait` does per poll).
        assert_eq!(
            core.snapshot(&seeded.agent_id).unwrap().record.last_status,
            AgentStatus::Running
        );
        core.reload_state().await.unwrap();
        assert_eq!(
            core.snapshot(&seeded.agent_id).unwrap().record.last_status,
            AgentStatus::Idle
        );
        core.stop().await.unwrap();
    }

    /// Plant every in-memory residue kind an externally
    /// removed agent can leave behind: queue, timeline
    /// projection, pending permission, idle-collection
    /// deferral, session-client entry, queue version.
    async fn plant_external_residue(core: &AgentsCore, agent_id: &str) {
        let mut queue = MessageQueue::new();
        queue
            .admit(QueuedMessage {
                message_id: "planted-1".into(),
                text: "follow up".into(),
                sender: MessageSenderKind::Human,
                behavior: ActiveTurnBehavior::Queue,
                seq: 0,
                provider_switch: None,
                dispatching: false,
                has_receipt: false,
            })
            .unwrap();
        core.inner
            .queues
            .lock()
            .await
            .insert(agent_id.to_string(), queue);
        core.inner
            .projections
            .lock()
            .await
            .insert(agent_id.to_string(), TimelineProjection::new());
        core.inner.pending_permissions.lock().await.insert(
            agent_id.to_string(),
            vec![PendingPermission {
                turn_generation: 1,
                turn_id: Some("turn-1".into()),
                request: crate::provider::AgentPermissionRequest {
                    id: "perm-planted".into(),
                    provider: "mock".into(),
                    name: "tool".into(),
                    kind: "tool".into(),
                    title: None,
                    description: None,
                    input: None,
                    detail: None,
                },
            }],
        );
        core.inner
            .idle_collect_not_before
            .lock()
            .await
            .insert(agent_id.to_string(), Utc::now());
        let client = core
            .inner
            .providers
            .read()
            .await
            .clients
            .values()
            .next()
            .cloned()
            .expect("mock client registered");
        core.inner
            .session_clients
            .lock()
            .await
            .insert(agent_id.to_string(), client);
        core.inner
            .queue_versions
            .lock()
            .unwrap()
            .insert(agent_id.to_string(), 7);
    }

    async fn assert_external_residue_gone(core: &AgentsCore, agent_id: &str) {
        assert!(
            !core.inner.queues.lock().await.contains_key(agent_id),
            "queue residue leaked for {agent_id}"
        );
        assert!(
            !core.inner.projections.lock().await.contains_key(agent_id),
            "projection residue leaked for {agent_id}"
        );
        assert!(
            !core
                .inner
                .pending_permissions
                .lock()
                .await
                .contains_key(agent_id),
            "pending-permission residue leaked for {agent_id}"
        );
        assert!(
            !core
                .inner
                .idle_collect_not_before
                .lock()
                .await
                .contains_key(agent_id),
            "idle-collect residue leaked for {agent_id}"
        );
        assert!(
            !core
                .inner
                .session_clients
                .lock()
                .await
                .contains_key(agent_id),
            "session-client residue leaked for {agent_id}"
        );
        assert!(
            !core
                .inner
                .queue_versions
                .lock()
                .unwrap()
                .contains_key(agent_id),
            "queue-version residue leaked for {agent_id}"
        );
    }

    /// Drain queued events, returning (resolved-deny request
    /// ids in order, index of the `AgentRemoved` for
    /// `agent_id`, index of its resolved deny).
    fn drain_removal_events(
        events: &mut crate::events::EventReceiver,
        agent_id: &str,
    ) -> (Vec<String>, Option<usize>, Option<usize>) {
        let mut resolved = Vec::new();
        let mut removed_at = None;
        let mut resolved_at = None;
        let mut index = 0;
        while let Ok(event) = events.try_recv() {
            match event {
                CoreEvent::AgentStream {
                    agent_id: id,
                    event:
                        AgentStreamEvent::PermissionResolved {
                            request_id,
                            resolution: AgentPermissionResponse::Deny { .. },
                            ..
                        },
                } if id == agent_id => {
                    resolved.push(request_id);
                    resolved_at = Some(index);
                }
                CoreEvent::AgentRemoved { agent_id: id } if id == agent_id => {
                    removed_at = Some(index);
                }
                _ => {}
            }
            index += 1;
        }
        (resolved, removed_at, resolved_at)
    }

    #[tokio::test]
    async fn primary_refresh_prunes_external_removal_residue() {
        let home = tempfile::tempdir().unwrap();
        let (primary, _s, _t) = counting_core(home.path()).await;
        primary.start_with_mode(StartMode::Primary).await.unwrap();
        let (secondary, _s2, _t2) = counting_core(home.path()).await;
        secondary
            .start_with_mode(StartMode::Secondary)
            .await
            .unwrap();
        let mut created = Vec::new();
        for _ in 0..2 {
            created.push(
                secondary
                    .create_agent(AgentSessionConfig {
                        provider: "mock".into(),
                        cwd: home.path().to_string_lossy().into_owned(),
                        ..Default::default()
                    })
                    .await
                    .unwrap(),
            );
        }
        let (removed, kept) = (&created[0], &created[1]);
        primary.refresh_external_state().await;
        assert!(primary.snapshot(&removed.id).is_some());
        assert!(primary.snapshot(&kept.id).is_some());
        plant_external_residue(&primary, &removed.id).await;
        plant_external_residue(&primary, &kept.id).await;
        // The planted queue is durable too: pruning the
        // in-memory mirror must not touch the persisted row
        // (the removing process owns durable teardown).
        primary.persist_queue(&removed.id).await.unwrap();
        #[cfg(feature = "sqlite")]
        assert_eq!(persisted_queue_len(home.path(), &removed.id), 1);
        let mut events = primary.subscribe();
        // External removal: the record file goes away under
        // the primary (another process deleted the agent).
        let record = primary.snapshot(&removed.id).unwrap().record;
        let record_path = AgentRegistry::new(home.path().to_path_buf()).path_for(&record);
        std::fs::remove_file(&record_path).unwrap();
        primary.refresh_external_state().await;

        assert!(primary.snapshot(&removed.id).is_none());
        assert!(primary.snapshot(&kept.id).is_some());
        assert_external_residue_gone(&primary, &removed.id).await;
        assert!(
            !primary
                .inner
                .machines
                .lock()
                .await
                .contains_key(&removed.id),
            "machine leaked for externally removed agent"
        );
        // The surviving agent's residue is untouched.
        assert!(primary.inner.queues.lock().await.contains_key(&kept.id));
        assert!(primary
            .inner
            .pending_permissions
            .lock()
            .await
            .contains_key(&kept.id));
        // Pending clear published its resolved deny, before
        // `AgentRemoved`, like `delete_agent`.
        let (resolved, removed_at, resolved_at) = drain_removal_events(&mut events, &removed.id);
        assert_eq!(resolved, vec!["perm-planted".to_string()]);
        assert!(
            resolved_at < removed_at,
            "resolved deny must precede AgentRemoved: {resolved_at:?} vs {removed_at:?}"
        );
        #[cfg(feature = "sqlite")]
        assert_eq!(
            persisted_queue_len(home.path(), &removed.id),
            1,
            "prune touched the durable queue"
        );
        primary.stop().await.unwrap();
        secondary.stop().await.unwrap();
    }

    #[tokio::test]
    async fn reload_prunes_external_removal_residue_keeps_active_machine() {
        let home = tempfile::tempdir().unwrap();
        let seeded = seed_home(home.path());
        let (core, _sessions, _turns) = counting_core(home.path()).await;
        core.start_with_mode(StartMode::ReadOnly).await.unwrap();
        plant_external_residue(&core, &seeded.agent_id).await;
        // A turn is live in this process when the agent
        // disappears from disk: its machine must survive the
        // prune (the settle path still expects it) while the
        // rest of the residue goes.
        core.inner
            .machines
            .lock()
            .await
            .get_mut(&seeded.agent_id)
            .expect("seeded machine")
            .active_turn_id = Some("turn-live".into());
        let mut events = core.subscribe();
        std::fs::remove_file(&seeded.record_path).unwrap();
        core.reload_state().await.unwrap();

        assert!(core.snapshot(&seeded.agent_id).is_none());
        assert_external_residue_gone(&core, &seeded.agent_id).await;
        {
            let machines = core.inner.machines.lock().await;
            let machine = machines
                .get(&seeded.agent_id)
                .expect("active-turn machine pruned on reload");
            assert_eq!(machine.active_turn_id.as_deref(), Some("turn-live"));
        }
        let (resolved, _removed_at, _resolved_at) =
            drain_removal_events(&mut events, &seeded.agent_id);
        assert_eq!(resolved, vec!["perm-planted".to_string()]);
        // No durable touch: the seeded persisted queue row
        // survives the in-memory prune.
        #[cfg(feature = "sqlite")]
        assert_eq!(persisted_queue_len(home.path(), &seeded.agent_id), 1);
        // Once the turn settles, the next reload prunes the
        // machine itself.
        core.inner
            .machines
            .lock()
            .await
            .get_mut(&seeded.agent_id)
            .unwrap()
            .active_turn_id = None;
        core.reload_state().await.unwrap();
        assert!(
            !core
                .inner
                .machines
                .lock()
                .await
                .contains_key(&seeded.agent_id),
            "settled machine leaked across reload"
        );
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn primary_start_still_repairs_running_records() {
        let home = tempfile::tempdir().unwrap();
        let seeded = seed_home(home.path());
        // No resume turn; the restored queue dispatch is the
        // turn that must still happen in primary mode.
        std::fs::write(
            home.path().join("config.json"),
            r#"{"agents":{"resumeOnStartup":false}}"#,
        )
        .unwrap();
        let (core, _sessions, turns) = counting_core(home.path()).await;
        core.start().await.unwrap();
        assert_eq!(core.start_mode(), Some(StartMode::Primary));
        // Repair is synchronous in start: the record already left
        // `running` (closed, or running again under the restored
        // queue's dispatch — never the seeded stale state, whose
        // file bytes primary rewrites).
        assert_ne!(
            std::fs::read(&seeded.record_path).unwrap(),
            seeded.record_bytes,
            "primary must repair the running record"
        );
        // Restored queue dispatches on primary startup.
        for _ in 0..100 {
            if turns.load(Ordering::SeqCst) >= 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(turns.load(Ordering::SeqCst) >= 1, "primary queue dispatch");
        core.stop().await.unwrap();
    }

    /// Provider whose turns block until released, tracking how
    /// many run at once, for the startup-recovery cap test.
    struct GatedClient {
        entered: Arc<AtomicUsize>,
        current: Arc<AtomicUsize>,
        max_current: Arc<AtomicUsize>,
        release: Arc<AtomicBool>,
        flags: crate::provider::AgentCapabilityFlags,
    }

    struct GatedSession {
        entered: Arc<AtomicUsize>,
        current: Arc<AtomicUsize>,
        max_current: Arc<AtomicUsize>,
        release: Arc<AtomicBool>,
        flags: crate::provider::AgentCapabilityFlags,
    }

    #[async_trait::async_trait]
    impl AgentSession for GatedSession {
        fn provider(&self) -> &str {
            "mock"
        }
        fn id(&self) -> Option<String> {
            Some("gated".into())
        }
        fn capabilities(&self) -> &crate::provider::AgentCapabilityFlags {
            &self.flags
        }
        async fn run(
            &self,
            _p: &str,
            _e: &crate::provider::AgentEventSink,
        ) -> Result<AgentRunResult> {
            self.entered.fetch_add(1, Ordering::SeqCst);
            let now = self.current.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_current.fetch_max(now, Ordering::SeqCst);
            while !self.release.load(Ordering::SeqCst) {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            self.current.fetch_sub(1, Ordering::SeqCst);
            Ok(AgentRunResult {
                session_id: "gated".into(),
                final_text: "ok".into(),
                usage: None,
                timeline: vec![],
                canceled: false,
                error: None,
                code: None,
            })
        }
        async fn start_turn(&self, _p: &str) -> Result<String> {
            Ok("t".into())
        }
        async fn steer_active_turn(&self, _p: &str, _t: &str) -> Result<bool> {
            Ok(false)
        }
        async fn interrupt(&self) -> Result<()> {
            Ok(())
        }
        async fn close(&self) -> Result<()> {
            Ok(())
        }
        async fn get_runtime_info(&self) -> Result<RuntimeInfo> {
            Ok(RuntimeInfo {
                provider: "mock".into(),
                session_id: None,
                model: None,
                thinking_option_id: None,
                mode_id: None,
                extra: None,
            })
        }
        async fn get_available_modes(&self) -> Result<Vec<AgentMode>> {
            Ok(vec![])
        }
        async fn get_current_mode(&self) -> Result<Option<String>> {
            Ok(None)
        }
        async fn set_mode(&self, _m: &str) -> Result<()> {
            Ok(())
        }
        async fn set_model(&self, _m: Option<&str>) -> Result<()> {
            Ok(())
        }
        fn get_pending_permissions(&self) -> Vec<crate::provider::AgentPermissionRequest> {
            vec![]
        }
        async fn respond_to_permission(
            &self,
            _r: &str,
            _x: AgentPermissionResponse,
        ) -> Result<Option<String>> {
            Ok(None)
        }
        fn describe_persistence(&self) -> Option<crate::PersistenceHandle> {
            None
        }
    }

    #[async_trait::async_trait]
    impl AgentClient for GatedClient {
        fn provider(&self) -> &str {
            "mock"
        }
        fn capabilities(&self) -> &crate::provider::AgentCapabilityFlags {
            &self.flags
        }
        async fn create_session(&self, _c: &AgentSessionConfig) -> Result<Arc<dyn AgentSession>> {
            Ok(Arc::new(GatedSession {
                entered: self.entered.clone(),
                current: self.current.clone(),
                max_current: self.max_current.clone(),
                release: self.release.clone(),
                flags: self.flags.clone(),
            }))
        }
        async fn resume_session(
            &self,
            _h: &crate::PersistenceHandle,
            c: &AgentSessionConfig,
        ) -> Result<Arc<dyn AgentSession>> {
            self.create_session(c).await
        }
        async fn fetch_catalog(&self) -> Result<crate::provider::ProviderCatalog> {
            Ok(Default::default())
        }
        async fn is_available(&self) -> bool {
            true
        }
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn startup_recovery_caps_concurrent_runs_and_loses_none() {
        // Crash-recovery fan-out: 6 stale-running agents to
        // resume plus 4 restored queues to dispatch must share
        // one cap of 4 concurrent provider runs, and every job
        // must still run once slots free up.
        let home = tempfile::tempdir().unwrap();
        for dir in ["agents", "projects", "schedules", "timeline"] {
            std::fs::create_dir_all(home.path().join(dir)).unwrap();
        }
        std::fs::write(
            home.path().join("config.json"),
            r#"{"agents":{"resumeOnStartup":true}}"#,
        )
        .unwrap();
        let mut registry = AgentRegistry::new(home.path().to_path_buf());
        for i in 0..6 {
            let mut record = AgentRecord::new(
                format!("stale-running-{i}"),
                "mock".into(),
                home.path().to_string_lossy().into_owned(),
            );
            record.last_status = AgentStatus::Running;
            registry.insert(record).unwrap();
        }
        let ensured = crate::store::ensure_sqlite_store(home.path()).unwrap();
        let timeline = crate::store::SqliteTimeline::from_store(ensured.store);
        for i in 0..4 {
            let agent_id = format!("queued-agent-{i}");
            registry
                .insert(AgentRecord::new(
                    agent_id.clone(),
                    "mock".into(),
                    home.path().to_string_lossy().into_owned(),
                ))
                .unwrap();
            timeline
                .sync_queue(
                    &agent_id,
                    &[QueuedMessage {
                        message_id: format!("queued-{i}"),
                        text: "follow up".into(),
                        sender: MessageSenderKind::Human,
                        behavior: ActiveTurnBehavior::Queue,
                        seq: 0,
                        provider_switch: None,
                        dispatching: false,
                        has_receipt: false,
                    }],
                    false,
                )
                .unwrap();
        }
        drop(timeline);
        drop(registry);

        let entered = Arc::new(AtomicUsize::new(0));
        let current = Arc::new(AtomicUsize::new(0));
        let max_current = Arc::new(AtomicUsize::new(0));
        let release = Arc::new(AtomicBool::new(false));
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(GatedClient {
            entered: entered.clone(),
            current: current.clone(),
            max_current: max_current.clone(),
            release: release.clone(),
            flags: Default::default(),
        }))
        .await;
        core.start().await.unwrap();

        for _ in 0..250 {
            if entered.load(Ordering::SeqCst) >= MAX_STARTUP_RECOVERY_RUNS {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(
            entered.load(Ordering::SeqCst),
            MAX_STARTUP_RECOVERY_RUNS,
            "recovery runs up to the cap"
        );
        // Held at the cap: no further job starts while the
        // first runs are blocked.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert_eq!(
            entered.load(Ordering::SeqCst),
            MAX_STARTUP_RECOVERY_RUNS,
            "recovery must not start past the cap"
        );
        assert!(max_current.load(Ordering::SeqCst) <= MAX_STARTUP_RECOVERY_RUNS);

        release.store(true, Ordering::SeqCst);
        for _ in 0..250 {
            if entered.load(Ordering::SeqCst) >= 10 && current.load(Ordering::SeqCst) == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(
            entered.load(Ordering::SeqCst),
            10,
            "6 resume turns + 4 restored-queue turns, none lost"
        );
        assert!(
            max_current.load(Ordering::SeqCst) <= MAX_STARTUP_RECOVERY_RUNS,
            "concurrency stayed capped: {}",
            max_current.load(Ordering::SeqCst)
        );
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn concurrent_starts_run_recovery_once() {
        // Eight racing starts: exactly one runs recovery
        // (resume turn + restored-queue turn), the rest no-op.
        // Before lifecycle serialization each racer spawned its
        // own resume/tickers.
        let home = tempfile::tempdir().unwrap();
        let _seeded = seed_home(home.path());
        std::fs::write(
            home.path().join("config.json"),
            r#"{"agents":{"resumeOnStartup":true}}"#,
        )
        .unwrap();
        let (core, _sessions, turns) = counting_core(home.path()).await;
        let mut handles = Vec::new();
        for _ in 0..8 {
            let core = core.clone();
            handles.push(tokio::spawn(async move { core.start().await }));
        }
        for handle in handles {
            handle.await.unwrap().unwrap();
        }
        assert!(core.is_started());
        assert_eq!(core.lifecycle_phase(), CoreLifecycle::Started);
        assert_eq!(
            core.inner.lifecycle.lock().unwrap().generation,
            1,
            "one start epoch"
        );
        for _ in 0..100 {
            if turns.load(Ordering::SeqCst) >= 2 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert_eq!(
            turns.load(Ordering::SeqCst),
            2,
            "one resume turn + one restored-queue turn, no duplicates"
        );
        // Concurrent stops likewise serialize to one teardown.
        let mut handles = Vec::new();
        for _ in 0..4 {
            let core = core.clone();
            handles.push(tokio::spawn(async move { core.stop().await }));
        }
        for handle in handles {
            handle.await.unwrap().unwrap();
        }
        assert_eq!(core.lifecycle_phase(), CoreLifecycle::Stopped);
        assert!(!core.is_started());
    }

    #[tokio::test]
    async fn start_during_stop_waits_and_ends_started() {
        let home = tempfile::tempdir().unwrap();
        let shutdown_started = Arc::new(AtomicBool::new(false));
        let shutdown_release = Arc::new(AtomicBool::new(false));
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(CountingClient {
            provider: "mock",
            pending: Arc::new(AtomicBool::new(false)),
            sessions: Arc::new(AtomicUsize::new(0)),
            turns: Arc::new(AtomicUsize::new(0)),
            flags: Default::default(),
            dead_first: false,
            shutdown_started: shutdown_started.clone(),
            shutdown_release: shutdown_release.clone(),
            resume_failure: Arc::new(AtomicUsize::new(0)),
            closes: Arc::new(AtomicUsize::new(0)),
            active: Arc::new(AtomicBool::new(false)),
            close_release: Arc::new(AtomicBool::new(true)),
        }))
        .await;
        core.start().await.unwrap();

        let stopping = {
            let core = core.clone();
            tokio::spawn(async move { core.stop().await })
        };
        for _ in 0..200 {
            if shutdown_started.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!(shutdown_started.load(Ordering::SeqCst), "stop in teardown");
        // Stopping is visible first: not started, new work refused.
        assert_eq!(core.lifecycle_phase(), CoreLifecycle::Stopping);
        assert!(!core.is_started());
        assert!(matches!(
            core.require_started(),
            Err(AgentsError::NotStarted)
        ));

        let starting = {
            let core = core.clone();
            tokio::spawn(async move { core.start().await })
        };
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(!starting.is_finished(), "start waits for the stop");
        shutdown_release.store(true, Ordering::SeqCst);
        stopping.await.unwrap().unwrap();
        starting.await.unwrap().unwrap();
        assert_eq!(core.lifecycle_phase(), CoreLifecycle::Started);
        assert!(core.is_started(), "start during stop ends started");
        core.stop().await.unwrap();
        assert_eq!(core.lifecycle_phase(), CoreLifecycle::Stopped);
    }

    #[tokio::test]
    async fn stop_refuses_in_flight_run_and_queue_dispatch() {
        // Work admitted before stop but still awaiting the
        // agent op lock must not spawn a provider session or
        // dispatch a queue batch after stop returns.
        let home = tempfile::tempdir().unwrap();
        let (core, sessions, turns) = counting_core(home.path()).await;
        core.start().await.unwrap();
        let record = core
            .create_agent(AgentSessionConfig {
                provider: "mock".into(),
                cwd: home.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();

        // run_agent queued on the op lock across stop.
        let lock = core.agent_op_lock(&record.id).await;
        let guard = lock.lock().await;
        let run = {
            let core = core.clone();
            let id = record.id.clone();
            tokio::spawn(async move { core.run_agent(&id, "hi").await })
        };
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        core.stop().await.unwrap();
        drop(guard);
        let outcome = run.await.unwrap();
        assert!(
            matches!(outcome, Err(AgentsError::NotStarted)),
            "{outcome:?}"
        );
        assert_eq!(sessions.load(Ordering::SeqCst), 0, "no session spawned");
        assert_eq!(turns.load(Ordering::SeqCst), 0, "no turn ran");

        // Queue dispatch spawned before stop, waiting on the
        // op lock: same refusal, message stays queued.
        core.start().await.unwrap();
        let lock = core.agent_op_lock(&record.id).await;
        let guard = lock.lock().await;
        let admission = core
            .admit_message(
                &record.id,
                "queued hi",
                MessageSenderKind::Human,
                None,
                None,
            )
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        core.stop().await.unwrap();
        drop(guard);
        assert!(matches!(
            admission.wait().await,
            Err(AgentsError::NotStarted)
        ));
        assert_eq!(turns.load(Ordering::SeqCst), 0, "queue never dispatched");
        assert_eq!(sessions.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn stop_blocks_schedule_claim_and_outcome_merge() {
        let home = tempfile::tempdir().unwrap();
        let (core, _sessions, turns) = counting_core(home.path()).await;
        core.start().await.unwrap();
        let record = core
            .create_agent(AgentSessionConfig {
                provider: "mock".into(),
                cwd: home.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        let schedule = core
            .create_schedule(
                "scheduled hi".into(),
                ScheduleCadence::Every { every_ms: 1_000 },
                ScheduleTarget::Agent {
                    agent_id: record.id.clone(),
                },
            )
            .await
            .unwrap();

        // Claim + fire, but the run waits on the op lock;
        // stop lands before it executes.
        let lock = core.agent_op_lock(&record.id).await;
        let guard = lock.lock().await;
        core.tick_schedules(Utc::now() + chrono::Duration::seconds(2))
            .await;
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        core.stop().await.unwrap();
        drop(guard);
        for _ in 0..100 {
            if core.inner.schedule_running.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(turns.load(Ordering::SeqCst), 0, "schedule never fired");
        let after = core.get_schedule(&schedule.id).await.unwrap();
        assert_eq!(after.runs.len(), 1, "claim was recorded before stop");
        assert_eq!(
            after.runs[0].status,
            ScheduleRunStatus::Running,
            "no outcome merge after stop; next start repairs it"
        );

        // A tick after stop claims nothing new.
        core.tick_schedules(Utc::now() + chrono::Duration::seconds(10))
            .await;
        let after = core.get_schedule(&schedule.id).await.unwrap();
        assert_eq!(after.runs.len(), 1, "no claim after stop");
        assert_eq!(turns.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn drop_without_stop_frees_core_and_schedule_never_fires() {
        // Embedder drop: the periodic workers (WAL checkpoint,
        // 15s schedule ticker, idle collector) must not keep
        // the core alive or fire schedules after the last clone
        // is dropped without `stop()`. Paused time lets the
        // test cross several ticker intervals without waiting.
        let home = tempfile::tempdir().unwrap();
        let (core, _sessions, turns) = counting_core(home.path()).await;
        core.start().await.unwrap();
        let record = core
            .create_agent(AgentSessionConfig {
                provider: "mock".into(),
                cwd: home.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        let schedule = core
            .create_schedule(
                "scheduled hi".into(),
                ScheduleCadence::Every { every_ms: 1_000 },
                ScheduleTarget::Agent {
                    agent_id: record.id.clone(),
                },
            )
            .await
            .unwrap();
        // Backdate the persisted schedule so it is long due:
        // a leaked ticker would fire it on its next tick (the
        // ticker reloads schedule files each tick).
        let schedule_path = home
            .path()
            .join("schedules")
            .join(format!("{}.json", schedule.id));
        let mut stored: Schedule =
            serde_json::from_str(&std::fs::read_to_string(&schedule_path).unwrap()).unwrap();
        stored.created_at = Utc::now() - chrono::Duration::hours(1);
        stored.updated_at = stored.created_at;
        stored.next_run_at = Some(stored.created_at);
        write_json_atomic(&schedule_path, &stored).unwrap();
        let schedule_bytes = std::fs::read(&schedule_path).unwrap();

        // Let the workers register their sleeps before the
        // drop, so the drop interrupts a live ticker.
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        let weak = core.downgrade();
        drop(core);
        // Bounded: the weak ref dies without waiting out any
        // worker interval (before the fix the workers' strong
        // clones kept it alive indefinitely).
        for _ in 0..100 {
            if weak.upgrade().is_none() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(weak.upgrade().is_none(), "dropped core must be freed");

        // Cross the schedule (15s), WAL (30s), and idle (60s)
        // intervals: no worker may fire the due schedule.
        tokio::time::advance(std::time::Duration::from_secs(120)).await;
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        assert_eq!(turns.load(Ordering::SeqCst), 0, "schedule never fired");
        assert_eq!(
            std::fs::read(&schedule_path).unwrap(),
            schedule_bytes,
            "due schedule untouched after drop"
        );

        // A fresh core on the same home still starts, its
        // ticker fires the due schedule (fresh worker epoch),
        // and stop stays idempotent across a restart.
        let (core, _sessions, turns) = counting_core(home.path()).await;
        core.start().await.unwrap();
        // Register the ticker's sleep before advancing past it.
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        tokio::time::advance(std::time::Duration::from_secs(16)).await;
        // Real-time poll: the run path crosses spawn_blocking
        // (timeline append), which paused-clock yields cannot
        // wait out.
        for _ in 0..200 {
            if turns.load(Ordering::SeqCst) >= 1 {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
            tokio::task::yield_now().await;
        }
        assert!(turns.load(Ordering::SeqCst) >= 1, "restarted ticker fires");
        core.stop().await.unwrap();
        core.stop().await.unwrap();
        core.start().await.unwrap();
        assert!(core.is_started());
        core.stop().await.unwrap();
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn delete_refusal_leaves_record_timeline_and_queue_intact() {
        // Registry removal is first: when it refuses (record
        // changed on disk in another process), the agent must
        // not be hollowed out — timeline and queue survive, and
        // a retry after the refresh deletes everything.
        let home = tempfile::tempdir().unwrap();
        let (core, _sessions, _turns) = counting_core(home.path()).await;
        core.start().await.unwrap();
        let record = core
            .create_agent(AgentSessionConfig {
                provider: "mock".into(),
                cwd: home.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        core.run_agent(&record.id, "hello").await.unwrap();
        {
            let mut queues = core.inner.queues.lock().await;
            queues
                .entry(record.id.clone())
                .or_insert_with(MessageQueue::new)
                .admit(QueuedMessage {
                    message_id: "queued-keep".into(),
                    text: "keep me".into(),
                    sender: MessageSenderKind::Human,
                    behavior: ActiveTurnBehavior::Queue,
                    seq: 0,
                    provider_switch: None,
                    dispatching: false,
                    has_receipt: false,
                })
                .unwrap();
        }
        core.persist_queue(&record.id).await.unwrap();
        let timeline_before = core.fetch_timeline(&record.id, 0, 100).await.len();
        assert!(timeline_before > 0);

        // Another process rewrites the record: delete must refuse.
        let record_path = {
            let owned_id = record.id.clone();
            core.registry_read(move |registry| registry.path_for(registry.get(&owned_id).unwrap()))
                .await
        };
        let mut disk: AgentRecord =
            serde_json::from_str(&std::fs::read_to_string(&record_path).unwrap()).unwrap();
        disk.title = Some("changed elsewhere".into());
        std::fs::write(&record_path, serde_json::to_string_pretty(&disk).unwrap()).unwrap();

        let err = core.delete_agent(&record.id).await.unwrap_err();
        assert!(err.to_string().contains("changed on disk"), "{err}");
        assert!(
            core.snapshot(&record.id).is_some(),
            "record survives refused delete"
        );
        assert_eq!(
            core.fetch_timeline(&record.id, 0, 100).await.len(),
            timeline_before,
            "timeline survives refused delete"
        );
        assert_eq!(
            core.queued_messages(&record.id).await.len(),
            1,
            "queue survives refused delete"
        );

        // The refusal refreshed memory to the disk record, so
        // the retry succeeds and removes record+timeline+queue.
        core.delete_agent(&record.id).await.unwrap();
        assert!(core.snapshot(&record.id).is_none());
        assert!(core.fetch_timeline(&record.id, 0, 100).await.is_empty());
        assert!(core.queued_messages(&record.id).await.is_empty());
        assert!(!record_path.exists());
        core.stop().await.unwrap();
    }
}

#[cfg(test)]
mod provider_options_tests {
    use super::*;
    use crate::provider::{validate_known_provider_options, AgentCapabilityFlags};
    use serde_json::json;

    /// Client that owns a known option set (like Claude/Codex/
    /// OpenCode) and records every session config it receives.
    struct StrictClient {
        id: String,
        seen: Arc<std::sync::Mutex<Vec<AgentSessionConfig>>>,
        flags: AgentCapabilityFlags,
    }

    struct StrictSession {
        provider: String,
        flags: AgentCapabilityFlags,
    }

    #[async_trait::async_trait]
    impl AgentSession for StrictSession {
        fn provider(&self) -> &str {
            &self.provider
        }
        fn id(&self) -> Option<String> {
            Some("strict-session".into())
        }
        fn capabilities(&self) -> &AgentCapabilityFlags {
            &self.flags
        }
        async fn run(
            &self,
            _p: &str,
            _e: &crate::provider::AgentEventSink,
        ) -> Result<crate::provider::AgentRunResult> {
            Ok(crate::provider::AgentRunResult {
                session_id: "strict-session".into(),
                final_text: "ok".into(),
                usage: None,
                timeline: vec![],
                canceled: false,
                error: None,
                code: None,
            })
        }
        async fn start_turn(&self, _p: &str) -> Result<String> {
            Ok("t".into())
        }
        async fn steer_active_turn(&self, _p: &str, _t: &str) -> Result<bool> {
            Ok(false)
        }
        async fn interrupt(&self) -> Result<()> {
            Ok(())
        }
        async fn close(&self) -> Result<()> {
            Ok(())
        }
        async fn get_runtime_info(&self) -> Result<RuntimeInfo> {
            Ok(RuntimeInfo {
                provider: self.provider.clone(),
                session_id: Some("strict-session".into()),
                model: None,
                thinking_option_id: None,
                mode_id: None,
                extra: None,
            })
        }
        async fn get_available_modes(&self) -> Result<Vec<AgentMode>> {
            Ok(vec![])
        }
        async fn get_current_mode(&self) -> Result<Option<String>> {
            Ok(None)
        }
        async fn set_mode(&self, _m: &str) -> Result<()> {
            Ok(())
        }
        async fn set_model(&self, _m: Option<&str>) -> Result<()> {
            Ok(())
        }
        fn get_pending_permissions(&self) -> Vec<crate::provider::AgentPermissionRequest> {
            vec![]
        }
        async fn respond_to_permission(
            &self,
            _r: &str,
            _x: AgentPermissionResponse,
        ) -> Result<Option<String>> {
            Ok(None)
        }
        fn describe_persistence(&self) -> Option<crate::PersistenceHandle> {
            Some(crate::PersistenceHandle {
                provider: self.provider.clone(),
                session_id: "strict-session".into(),
                native_handle: None,
                metadata: None,
            })
        }
    }

    #[async_trait::async_trait]
    impl AgentClient for StrictClient {
        fn provider(&self) -> &str {
            &self.id
        }
        fn capabilities(&self) -> &AgentCapabilityFlags {
            &self.flags
        }
        fn validate_provider_options(
            &self,
            options: Option<&HashMap<String, serde_json::Value>>,
        ) -> Result<()> {
            validate_known_provider_options(&self.id, options, &["known", "nested"])
        }
        async fn create_session(
            &self,
            config: &AgentSessionConfig,
        ) -> Result<Arc<dyn AgentSession>> {
            self.seen.lock().unwrap().push(config.clone());
            Ok(Arc::new(StrictSession {
                provider: self.id.clone(),
                flags: self.flags.clone(),
            }))
        }
        async fn resume_session(
            &self,
            _h: &crate::PersistenceHandle,
            config: &AgentSessionConfig,
        ) -> Result<Arc<dyn AgentSession>> {
            self.create_session(config).await
        }
        async fn fetch_catalog(&self) -> Result<crate::provider::ProviderCatalog> {
            Ok(Default::default())
        }
        async fn is_available(&self) -> bool {
            true
        }
    }

    fn options(value: serde_json::Value) -> HashMap<String, serde_json::Value> {
        serde_json::from_value(value).unwrap()
    }

    fn write_config(home: &std::path::Path, strict_options: serde_json::Value) {
        let config = json!({
            "version": 1,
            "agents": { "providers": {
                "strict": { "options": strict_options },
                "strict-profile": { "extends": "strict", "label": "Profile" },
                "strict-own": {
                    "extends": "strict",
                    "label": "Own",
                    "options": { "known": "own-default" }
                }
            } }
        });
        std::fs::write(home.join("config.json"), config.to_string()).unwrap();
    }

    async fn started_core(
        home: &std::path::Path,
        seen: Arc<std::sync::Mutex<Vec<AgentSessionConfig>>>,
    ) -> AgentsCore {
        let core = AgentsCore::new(CoreConfig::new(home.to_path_buf()));
        for id in ["strict", "strict-profile", "strict-own"] {
            core.register_provider(Arc::new(StrictClient {
                id: id.to_string(),
                seen: seen.clone(),
                flags: Default::default(),
            }))
            .await;
        }
        core.start().await.unwrap();
        core
    }

    #[tokio::test]
    async fn options_persist_merge_and_resume_with_edited_defaults() {
        let home = tempfile::tempdir().unwrap();
        write_config(
            home.path(),
            json!({
                "known": "default",
                "nested": { "a": 1, "b": 2 },
                "supportsMcpServers": false,
                "rpcTimeoutMs": 5000,
                "clientCapabilities": { "fs": true }
            }),
        );
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let core = started_core(home.path(), seen.clone()).await;
        let agent_options = options(json!({ "known": "agent", "nested": { "b": 20, "c": 30 } }));
        let record = core
            .create_agent(AgentSessionConfig {
                provider: "strict".into(),
                cwd: home.path().to_string_lossy().into_owned(),
                provider_options: Some(agent_options.clone()),
                ..Default::default()
            })
            .await
            .unwrap();
        // Only the agent's own options persist.
        assert_eq!(
            record
                .config
                .as_ref()
                .and_then(|c| c.feature_values.clone()),
            Some(agent_options)
        );
        core.run_agent(&record.id, "hi").await.unwrap();
        let launched = seen
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .provider_options
            .clone();
        assert_eq!(
            launched,
            Some(options(json!({
                "known": "agent",
                "nested": { "a": 1, "b": 20, "c": 30 }
            }))),
            "agent wins, objects deep-merge, core keys excluded"
        );
        core.stop().await.unwrap();

        // Defaults edited while down apply on resume; the agent's
        // own values still win.
        write_config(
            home.path(),
            json!({ "known": "edited", "nested": { "a": 99, "b": 2 } }),
        );
        let core2 = started_core(home.path(), seen.clone()).await;
        core2.run_agent(&record.id, "again").await.unwrap();
        let resumed = seen
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .provider_options
            .clone();
        assert_eq!(
            resumed,
            Some(options(json!({
                "known": "agent",
                "nested": { "a": 99, "b": 20, "c": 30 }
            })))
        );
        core2.stop().await.unwrap();
    }

    #[tokio::test]
    async fn profile_inherits_base_options_unless_it_sets_its_own() {
        let home = tempfile::tempdir().unwrap();
        write_config(home.path(), json!({ "known": "base-default" }));
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let core = started_core(home.path(), seen.clone()).await;
        for (provider, expected) in [
            ("strict-profile", "base-default"),
            ("strict-own", "own-default"),
        ] {
            let record = core
                .create_agent(AgentSessionConfig {
                    provider: provider.into(),
                    cwd: home.path().to_string_lossy().into_owned(),
                    ..Default::default()
                })
                .await
                .unwrap();
            core.run_agent(&record.id, "hi").await.unwrap();
            let launched = seen
                .lock()
                .unwrap()
                .last()
                .unwrap()
                .provider_options
                .clone();
            assert_eq!(
                launched,
                Some(options(json!({ "known": expected }))),
                "{provider}"
            );
        }
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn schedule_tick_passes_full_target_config() {
        // Tick capture: every documented target config field
        // reaches the created agent and its provider session;
        // featureValues fold under providerOptions (options win).
        let home = tempfile::tempdir().unwrap();
        write_config(home.path(), json!({ "known": "default" }));
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let core = started_core(home.path(), seen.clone()).await;
        let schedule = core
            .create_schedule_detailed(
                "scheduled".into(),
                ScheduleCadence::Every { every_ms: 1_000 },
                ScheduleTarget::NewAgent {
                    provider: "strict".into(),
                    cwd: home.path().to_string_lossy().into_owned(),
                    model: Some("m1".into()),
                    mode_id: Some("plan".into()),
                    thinking_option_id: Some("high".into()),
                    title: Some("Nightly run".into()),
                    provider_options: Some(options(json!({
                        "known": "scheduled",
                        "nested": { "b": 20 }
                    }))),
                    feature_values: Some(options(json!({
                        "known": "feature",
                        "nested": { "a": 1, "b": 2 }
                    }))),
                    system_prompt: Some("be terse".into()),
                    mcp_servers: Some(HashMap::from([(
                        "docs".to_string(),
                        crate::provider::McpServerConfig::Stdio {
                            command: "docs-mcp".into(),
                            args: Some(vec!["--ro".into()]),
                            env: None,
                            always_load: Some(true),
                        },
                    )])),
                },
                Some("schedule name".into()),
                None,
            )
            .await
            .unwrap();
        // Persisted schedule uses the documented nested shape.
        let on_disk: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(
                home.path()
                    .join("schedules")
                    .join(format!("{}.json", schedule.id)),
            )
            .unwrap(),
        )
        .unwrap();
        assert_eq!(on_disk["target"]["config"]["thinkingOptionId"], "high");
        assert_eq!(on_disk["target"]["config"]["title"], "Nightly run");
        assert_eq!(on_disk["target"]["config"]["systemPrompt"], "be terse");
        assert_eq!(
            on_disk["target"]["config"]["mcpServers"]["docs"]["alwaysLoad"],
            true
        );
        core.tick_schedules(Utc::now() + chrono::Duration::seconds(2))
            .await;
        // The run spawns async; poll for the session capture.
        let mut captured = None;
        for _ in 0..100 {
            if let Some(config) = seen.lock().unwrap().last().cloned() {
                captured = Some(config);
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        let captured = captured.expect("schedule run created a session");
        assert_eq!(captured.provider, "strict");
        assert_eq!(captured.model.as_deref(), Some("m1"));
        assert_eq!(captured.mode_id.as_deref(), Some("plan"));
        assert_eq!(captured.thinking_option_id.as_deref(), Some("high"));
        assert_eq!(captured.title.as_deref(), Some("Nightly run"));
        assert_eq!(captured.system_prompt.as_deref(), Some("be terse"));
        assert_eq!(
            captured.provider_options,
            Some(options(json!({
                "known": "scheduled",
                "nested": { "a": 1, "b": 20 }
            }))),
            "featureValues under providerOptions, defaults under both"
        );
        assert!(matches!(
            captured
                .mcp_servers
                .as_ref()
                .and_then(|servers| servers.get("docs")),
            Some(crate::provider::McpServerConfig::Stdio { command, always_load: Some(true), .. })
                if command == "docs-mcp"
        ));
        let record = core
            .list_snapshots(true, true)
            .into_iter()
            .next()
            .expect("schedule run created an agent")
            .record;
        assert_eq!(record.title.as_deref(), Some("Nightly run"));
        let config = record.config.as_ref().expect("agent config persisted");
        assert_eq!(config.thinking_option_id.as_deref(), Some("high"));
        assert_eq!(config.system_prompt.as_deref(), Some("be terse"));
        assert_eq!(
            config.feature_values,
            Some(options(json!({
                "known": "scheduled",
                "nested": { "a": 1, "b": 20 }
            })))
        );
        assert_eq!(
            config
                .mcp_servers
                .as_ref()
                .and_then(|servers| servers.get("docs"))
                .map(|docs| docs["alwaysLoad"].clone()),
            Some(json!(true))
        );
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn schedule_tick_trims_runs_prunes_claims_and_skips_overlap() {
        let home = tempfile::tempdir().unwrap();
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let core = started_core(home.path(), seen).await;
        let schedule = core
            .create_schedule(
                "scheduled".into(),
                ScheduleCadence::Every { every_ms: 1_000 },
                ScheduleTarget::NewAgent {
                    provider: "strict".into(),
                    cwd: home.path().to_string_lossy().into_owned(),
                    model: None,
                    mode_id: None,
                    thinking_option_id: None,
                    title: None,
                    provider_options: None,
                    feature_values: None,
                    system_prompt: None,
                    mcp_servers: None,
                },
            )
            .await
            .unwrap();
        // Seed 60 historical runs and an ancient claim file.
        {
            let mut map = core.inner.schedules.lock().await;
            let stored = map.get_mut(&schedule.id).unwrap();
            for i in 0..60 {
                stored.runs.push(ScheduleRun {
                    id: format!("run-old-{i}"),
                    scheduled_for: Utc::now(),
                    started_at: None,
                    ended_at: None,
                    status: ScheduleRunStatus::Succeeded,
                    agent_id: None,
                    output: None,
                    error: None,
                });
            }
            let snapshot = stored.clone();
            drop(map);
            core.persist_schedule(&snapshot).unwrap();
        }
        let claims = home.path().join("schedules").join(".claims");
        std::fs::create_dir_all(&claims).unwrap();
        let old_claim = claims.join(format!("{}-1000000000.lock", schedule.id));
        std::fs::write(&old_claim, "").unwrap();
        // Overlap: a run already executing in this process skips.
        core.inner
            .schedule_running
            .lock()
            .unwrap()
            .insert(schedule.id.clone());
        core.tick_schedules(Utc::now() + chrono::Duration::seconds(2))
            .await;
        assert!(!old_claim.exists(), "ancient claim pruned");
        let runs = core.get_schedule(&schedule.id).await.unwrap().runs;
        assert_eq!(
            runs.len(),
            50,
            "overlap tick fired nothing; loaded history normalized to newest 50"
        );
        core.inner
            .schedule_running
            .lock()
            .unwrap()
            .remove(&schedule.id);
        core.tick_schedules(Utc::now() + chrono::Duration::seconds(2))
            .await;
        let runs = core.get_schedule(&schedule.id).await.unwrap().runs;
        assert!(runs.len() <= 50, "history trimmed: {}", runs.len());
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn schedule_orphan_claim_reclaimed_and_running_run_repaired() {
        let home = tempfile::tempdir().unwrap();
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let core = started_core(home.path(), seen.clone()).await;
        let target = ScheduleTarget::NewAgent {
            provider: "strict".into(),
            cwd: home.path().to_string_lossy().into_owned(),
            model: None,
            mode_id: None,
            thinking_option_id: None,
            title: None,
            provider_options: None,
            feature_values: None,
            system_prompt: None,
            mcp_servers: None,
        };
        let schedule = core
            .create_schedule(
                "scheduled".into(),
                ScheduleCadence::Every { every_ms: 1_000 },
                target.clone(),
            )
            .await
            .unwrap();
        // Orphan claim: created, then crash before persist.
        let scheduled_for = schedule.created_at + chrono::Duration::seconds(1);
        let claims = home.path().join("schedules").join(".claims");
        std::fs::create_dir_all(&claims).unwrap();
        std::fs::write(
            claims.join(format!(
                "{}-{}.lock",
                schedule.id,
                scheduled_for.timestamp()
            )),
            "",
        )
        .unwrap();
        core.tick_schedules(schedule.created_at + chrono::Duration::seconds(2))
            .await;
        let runs = core.get_schedule(&schedule.id).await.unwrap().runs;
        assert_eq!(runs.len(), 1, "orphan claim must not wedge the schedule");
        core.stop().await.unwrap();

        // A run left Running by a crash is repaired on primary start.
        let mut crashed = core.get_schedule(&schedule.id).await.unwrap();
        crashed.runs[0].status = ScheduleRunStatus::Running;
        crashed.runs[0].ended_at = None;
        core.persist_schedule(&crashed).unwrap();
        let core2 = started_core(home.path(), seen).await;
        let repaired = core2.get_schedule(&schedule.id).await.unwrap();
        assert_eq!(repaired.runs[0].status, ScheduleRunStatus::Failed);
        assert!(repaired.runs[0]
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("interrupted"));
        assert!(repaired.runs[0].ended_at.is_some());
        let on_disk = core2.read_schedule_file(&schedule.id).unwrap().unwrap();
        assert_eq!(on_disk.runs[0].status, ScheduleRunStatus::Failed);
        core2.stop().await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn schedule_persist_failure_removes_claim_and_does_not_fire() {
        use std::os::unix::fs::PermissionsExt;
        // Root bypasses mode bits, so the read-only-dir fault
        // cannot be injected as euid 0; non-root CI exercises it.
        if unsafe { libc::geteuid() } == 0 {
            return;
        }
        let home = tempfile::tempdir().unwrap();
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let core = started_core(home.path(), seen).await;
        let schedule = core
            .create_schedule(
                "scheduled".into(),
                ScheduleCadence::Every { every_ms: 1_000 },
                ScheduleTarget::NewAgent {
                    provider: "strict".into(),
                    cwd: home.path().to_string_lossy().into_owned(),
                    model: None,
                    mode_id: None,
                    thinking_option_id: None,
                    title: None,
                    provider_options: None,
                    feature_values: None,
                    system_prompt: None,
                    mcp_servers: None,
                },
            )
            .await
            .unwrap();
        let claims = home.path().join("schedules").join(".claims");
        std::fs::create_dir_all(&claims).unwrap();
        // Claims dir writable, schedules dir not: claim succeeds,
        // the atomic schedule persist cannot create its temp file.
        let schedules_dir = home.path().join("schedules");
        std::fs::set_permissions(&schedules_dir, std::fs::Permissions::from_mode(0o555)).unwrap();
        core.tick_schedules(schedule.created_at + chrono::Duration::seconds(2))
            .await;
        std::fs::set_permissions(&schedules_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(
            std::fs::read_dir(&claims).unwrap().count(),
            0,
            "persist failure must remove the claim"
        );
        assert!(
            core.get_schedule(&schedule.id)
                .await
                .unwrap()
                .runs
                .is_empty(),
            "unrecorded run must not fire"
        );
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn unknown_option_key_rejected_before_record() {
        let home = tempfile::tempdir().unwrap();
        write_config(home.path(), json!({ "known": "default" }));
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let core = started_core(home.path(), seen.clone()).await;
        // Unknown agent option.
        let err = core
            .create_agent(AgentSessionConfig {
                provider: "strict".into(),
                cwd: home.path().to_string_lossy().into_owned(),
                provider_options: Some(options(json!({ "bogus": 1 }))),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(err.to_string().contains("providerOptions.bogus"), "{err}");
        assert!(
            core.list_snapshots(true, true).is_empty(),
            "no record created"
        );
        // Unknown key in provider defaults is also a creation error.
        write_config(home.path(), json!({ "bogus": 1 }));
        let err = core
            .create_agent(AgentSessionConfig {
                provider: "strict".into(),
                cwd: home.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(err.to_string().contains("providerOptions.bogus"), "{err}");
        assert!(
            core.list_snapshots(true, true).is_empty(),
            "no record created"
        );
        core.stop().await.unwrap();
    }
}

#[cfg(test)]
mod turn_event_budget_tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    /// First session floods large timeline events then hangs;
    /// later sessions answer normally. Proves the budget abort
    /// evicts/closes the flooding session and the core stays up.
    struct FloodingClient {
        sessions: Arc<AtomicUsize>,
        closed: Arc<AtomicUsize>,
        flags: crate::provider::AgentCapabilityFlags,
    }

    struct FloodingSession {
        index: usize,
        closed: Arc<AtomicUsize>,
        flags: crate::provider::AgentCapabilityFlags,
    }

    #[async_trait::async_trait]
    impl AgentSession for FloodingSession {
        fn provider(&self) -> &str {
            "mock"
        }
        fn id(&self) -> Option<String> {
            Some(format!("flood-{}", self.index))
        }
        fn capabilities(&self) -> &crate::provider::AgentCapabilityFlags {
            &self.flags
        }
        async fn run(
            &self,
            _p: &str,
            events: &crate::provider::AgentEventSink,
        ) -> Result<AgentRunResult> {
            if self.index == 1 {
                // 80 MiB of timeline events with no await between
                // sends: the consumer cannot drain concurrently,
                // so the queued-byte budget must refuse the tail.
                for _ in 0..80 {
                    let _ = events.send(AgentStreamEvent::Timeline {
                        item: TimelineItem::new(
                            Some("t".into()),
                            TimelineKind::AssistantMessage {
                                message_id: "m".into(),
                                text: "x".repeat(1024 * 1024),
                            },
                        ),
                        provider: "mock".into(),
                        turn_id: Some("t".into()),
                        timestamp: None,
                        turn_metrics: None,
                    });
                }
                // Hang: only the orchestrator's budget abort can
                // end this turn.
                tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            }
            Ok(AgentRunResult {
                session_id: format!("flood-{}", self.index),
                final_text: "ok".into(),
                usage: None,
                timeline: vec![],
                canceled: false,
                error: None,
                code: None,
            })
        }
        async fn start_turn(&self, _p: &str) -> Result<String> {
            Ok("t".into())
        }
        async fn steer_active_turn(&self, _p: &str, _t: &str) -> Result<bool> {
            Ok(false)
        }
        async fn interrupt(&self) -> Result<()> {
            Ok(())
        }
        async fn close(&self) -> Result<()> {
            self.closed.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        async fn get_runtime_info(&self) -> Result<RuntimeInfo> {
            Ok(RuntimeInfo {
                provider: "mock".into(),
                session_id: None,
                model: None,
                thinking_option_id: None,
                mode_id: None,
                extra: None,
            })
        }
        async fn get_available_modes(&self) -> Result<Vec<AgentMode>> {
            Ok(vec![])
        }
        async fn get_current_mode(&self) -> Result<Option<String>> {
            Ok(None)
        }
        async fn set_mode(&self, _m: &str) -> Result<()> {
            Ok(())
        }
        async fn set_model(&self, _m: Option<&str>) -> Result<()> {
            Ok(())
        }
        fn get_pending_permissions(&self) -> Vec<crate::provider::AgentPermissionRequest> {
            vec![]
        }
        async fn respond_to_permission(
            &self,
            _r: &str,
            _x: AgentPermissionResponse,
        ) -> Result<Option<String>> {
            Ok(None)
        }
        fn describe_persistence(&self) -> Option<crate::PersistenceHandle> {
            None
        }
    }

    #[async_trait::async_trait]
    impl AgentClient for FloodingClient {
        fn provider(&self) -> &str {
            "mock"
        }
        fn capabilities(&self) -> &crate::provider::AgentCapabilityFlags {
            &self.flags
        }
        async fn create_session(&self, _c: &AgentSessionConfig) -> Result<Arc<dyn AgentSession>> {
            let index = self.sessions.fetch_add(1, Ordering::SeqCst) + 1;
            Ok(Arc::new(FloodingSession {
                index,
                closed: self.closed.clone(),
                flags: self.flags.clone(),
            }))
        }
        async fn resume_session(
            &self,
            _h: &crate::PersistenceHandle,
            c: &AgentSessionConfig,
        ) -> Result<Arc<dyn AgentSession>> {
            self.create_session(c).await
        }
        async fn fetch_catalog(&self) -> Result<crate::provider::ProviderCatalog> {
            Ok(Default::default())
        }
        async fn is_available(&self) -> bool {
            true
        }
    }

    #[tokio::test]
    async fn large_turn_events_budget_error_and_core_stays_alive() {
        let home = tempfile::tempdir().unwrap();
        let sessions = Arc::new(AtomicUsize::new(0));
        let closed = Arc::new(AtomicUsize::new(0));
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(FloodingClient {
            sessions: sessions.clone(),
            closed: closed.clone(),
            flags: Default::default(),
        }))
        .await;
        core.start().await.unwrap();
        let record = core
            .create_agent(AgentSessionConfig {
                provider: "mock".into(),
                cwd: home.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();

        // The flooding turn fails with the budget error instead
        // of hanging or buffering 80 MiB in the daemon.
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            core.run_agent(&record.id, "flood"),
        )
        .await
        .expect("budget abort must end the turn")
        .unwrap();
        assert_ne!(result.final_text, "ok");
        let snapshot = core.snapshot(&record.id).unwrap();
        assert_eq!(snapshot.record.last_status, AgentStatus::Error);
        let last_error = snapshot.record.last_error.clone().unwrap_or_default();
        assert!(
            last_error.contains("turn event budget exceeded"),
            "{last_error}"
        );
        // Flooding session evicted + closed.
        assert_eq!(closed.load(Ordering::SeqCst), 1);
        assert!(!core.inner.sessions.lock().await.contains_key(&record.id));

        // Core/daemon alive: the next turn creates a fresh
        // session and completes normally.
        let result = core.run_agent(&record.id, "again").await.unwrap();
        assert_eq!(result.final_text, "ok");
        assert_eq!(sessions.load(Ordering::SeqCst), 2);
        let snapshot = core.snapshot(&record.id).unwrap();
        assert_eq!(snapshot.record.last_status, AgentStatus::Idle);
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn pending_permissions_capped_per_agent() {
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        let mut final_text = String::new();
        let mut final_message_id = None;
        let mut usage = None;
        for i in 0..(crate::provider::MAX_PENDING_PERMISSIONS + 10) {
            core.handle_stream_event(
                "agent-1",
                1,
                &AgentStreamEvent::PermissionRequested {
                    provider: "mock".into(),
                    request: crate::provider::AgentPermissionRequest {
                        id: format!("perm-{i}"),
                        provider: "mock".into(),
                        name: "tool".into(),
                        kind: "tool".into(),
                        title: None,
                        description: None,
                        input: None,
                        detail: None,
                    },
                    turn_id: Some("t".into()),
                },
                &mut final_text,
                &mut final_message_id,
                &mut usage,
            )
            .await;
        }
        // Duplicate ids do not grow the list either.
        core.handle_stream_event(
            "agent-1",
            1,
            &AgentStreamEvent::PermissionRequested {
                provider: "mock".into(),
                request: crate::provider::AgentPermissionRequest {
                    id: "perm-0".into(),
                    provider: "mock".into(),
                    name: "tool".into(),
                    kind: "tool".into(),
                    title: None,
                    description: None,
                    input: None,
                    detail: None,
                },
                turn_id: Some("t".into()),
            },
            &mut final_text,
            &mut final_message_id,
            &mut usage,
        )
        .await;
        let pending = core.inner.pending_permissions.lock().await;
        assert_eq!(
            pending["agent-1"].len(),
            crate::provider::MAX_PENDING_PERMISSIONS
        );
    }
}

#[cfg(test)]
mod pending_permission_settle_tests {
    use super::*;

    /// Session that raises one permission request per turn and
    /// then settles however the prompt names, without ever
    /// emitting `PermissionResolved` or keeping the request in
    /// its own pending list — the ACP/Codex/OpenCode shape.
    struct UnansweredPermissionSession {
        flags: crate::provider::AgentCapabilityFlags,
    }

    fn permission_request(id: &str) -> crate::provider::AgentPermissionRequest {
        crate::provider::AgentPermissionRequest {
            id: id.to_string(),
            provider: "mock".into(),
            name: "tool".into(),
            kind: "tool".into(),
            title: None,
            description: None,
            input: None,
            detail: None,
        }
    }

    #[async_trait::async_trait]
    impl AgentSession for UnansweredPermissionSession {
        fn provider(&self) -> &str {
            "mock"
        }
        fn id(&self) -> Option<String> {
            Some("unanswered".into())
        }
        fn capabilities(&self) -> &crate::provider::AgentCapabilityFlags {
            &self.flags
        }
        async fn run(
            &self,
            prompt: &str,
            events: &crate::provider::AgentEventSink,
        ) -> Result<AgentRunResult> {
            let _ = events.send(AgentStreamEvent::PermissionRequested {
                provider: "mock".into(),
                request: permission_request(&format!("perm-{prompt}")),
                turn_id: Some(format!("turn-{prompt}")),
            });
            let result = |canceled: bool, error: Option<String>| AgentRunResult {
                session_id: "unanswered".into(),
                final_text: String::new(),
                usage: None,
                timeline: vec![],
                canceled,
                error,
                code: None,
            };
            match prompt {
                "complete" => {
                    let _ = events.send(AgentStreamEvent::TurnCompleted {
                        provider: "mock".into(),
                        usage: None,
                        turn_id: Some("turn-complete".into()),
                        metrics: None,
                    });
                    Ok(result(false, None))
                }
                "fail" => {
                    let _ = events.send(AgentStreamEvent::TurnFailed {
                        provider: "mock".into(),
                        error: "boom".into(),
                        code: None,
                        turn_id: Some("turn-fail".into()),
                    });
                    Ok(result(false, Some("boom".into())))
                }
                "cancel" => {
                    let _ = events.send(AgentStreamEvent::TurnCanceled {
                        provider: "mock".into(),
                        reason: "cancelled".into(),
                        turn_id: Some("turn-cancel".into()),
                    });
                    Ok(result(true, None))
                }
                // Provider death: the run errors with no
                // terminal stream event at all.
                _ => Err(AgentsError::Other("provider died".into())),
            }
        }
        async fn start_turn(&self, _p: &str) -> Result<String> {
            Ok("t".into())
        }
        async fn steer_active_turn(&self, _p: &str, _t: &str) -> Result<bool> {
            Ok(false)
        }
        async fn interrupt(&self) -> Result<()> {
            Ok(())
        }
        async fn close(&self) -> Result<()> {
            Ok(())
        }
        async fn get_runtime_info(&self) -> Result<RuntimeInfo> {
            Ok(RuntimeInfo {
                provider: "mock".into(),
                session_id: None,
                model: None,
                thinking_option_id: None,
                mode_id: None,
                extra: None,
            })
        }
        async fn get_available_modes(&self) -> Result<Vec<AgentMode>> {
            Ok(vec![])
        }
        async fn get_current_mode(&self) -> Result<Option<String>> {
            Ok(None)
        }
        async fn set_mode(&self, _m: &str) -> Result<()> {
            Ok(())
        }
        async fn set_model(&self, _m: Option<&str>) -> Result<()> {
            Ok(())
        }
        fn get_pending_permissions(&self) -> Vec<crate::provider::AgentPermissionRequest> {
            vec![]
        }
        async fn respond_to_permission(
            &self,
            _r: &str,
            _x: AgentPermissionResponse,
        ) -> Result<Option<String>> {
            Ok(None)
        }
        fn describe_persistence(&self) -> Option<crate::PersistenceHandle> {
            None
        }
    }

    struct UnansweredPermissionClient {
        session: Arc<UnansweredPermissionSession>,
        flags: crate::provider::AgentCapabilityFlags,
    }

    #[async_trait::async_trait]
    impl AgentClient for UnansweredPermissionClient {
        fn provider(&self) -> &str {
            "mock"
        }
        fn capabilities(&self) -> &crate::provider::AgentCapabilityFlags {
            &self.flags
        }
        async fn create_session(&self, _c: &AgentSessionConfig) -> Result<Arc<dyn AgentSession>> {
            Ok(self.session.clone())
        }
        async fn resume_session(
            &self,
            _h: &crate::PersistenceHandle,
            _c: &AgentSessionConfig,
        ) -> Result<Arc<dyn AgentSession>> {
            Ok(self.session.clone())
        }
        async fn fetch_catalog(&self) -> Result<crate::provider::ProviderCatalog> {
            Ok(Default::default())
        }
        async fn is_available(&self) -> bool {
            true
        }
    }

    async fn fixture() -> (AgentsCore, String, tempfile::TempDir) {
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(UnansweredPermissionClient {
            session: Arc::new(UnansweredPermissionSession {
                flags: Default::default(),
            }),
            flags: Default::default(),
        }))
        .await;
        core.start().await.unwrap();
        let record = core
            .create_agent(AgentSessionConfig {
                provider: "mock".into(),
                cwd: home.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        (core, record.id, home)
    }

    fn resolved_denies(events: &mut crate::events::EventReceiver) -> Vec<(String, Option<String>)> {
        let mut resolved = Vec::new();
        while let Ok(event) = events.try_recv() {
            if let CoreEvent::AgentStream {
                event:
                    AgentStreamEvent::PermissionResolved {
                        request_id,
                        resolution: AgentPermissionResponse::Deny { .. },
                        turn_id,
                        ..
                    },
                ..
            } = event
            {
                resolved.push((request_id, turn_id));
            }
        }
        resolved
    }

    #[tokio::test]
    async fn unanswered_permission_clears_at_every_turn_settle() {
        let (core, agent_id, _home) = fixture().await;
        let mut events = core.subscribe();
        for prompt in ["complete", "fail", "cancel", "die"] {
            core.run_agent(&agent_id, prompt).await.unwrap();
            assert!(
                !core
                    .inner
                    .pending_permissions
                    .lock()
                    .await
                    .contains_key(&agent_id),
                "{prompt}: pending entry leaked past turn settle"
            );
            assert_eq!(
                core.snapshot(&agent_id).unwrap().pending_permissions,
                0,
                "{prompt}: snapshot pending count"
            );
            assert!(
                !core.has_idle_protected_work(&agent_id, &[]).await,
                "{prompt}: stale permission vetoes idle collection"
            );
            // The stale id is no longer treated as known.
            assert!(matches!(
                core.respond_to_permission(
                    &agent_id,
                    &format!("perm-{prompt}"),
                    AgentPermissionResponse::Allow {
                        selected_action_id: None,
                        updated_input: None,
                    },
                )
                .await,
                Err(AgentsError::PermissionRequestNotFound(_))
            ));
            // Subscribers were told, with the raising turn id.
            assert_eq!(
                resolved_denies(&mut events),
                vec![(format!("perm-{prompt}"), Some(format!("turn-{prompt}")))],
                "{prompt}: PermissionResolved deny published"
            );
        }
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn settle_drain_keeps_next_turn_permissions() {
        let (core, agent_id, _home) = fixture().await;
        let mut events = core.subscribe();
        let mut final_text = String::new();
        let mut final_message_id = None;
        let mut usage = None;
        for (generation, request_id) in [(1, "perm-old"), (2, "perm-next")] {
            core.handle_stream_event(
                &agent_id,
                generation,
                &AgentStreamEvent::PermissionRequested {
                    provider: "mock".into(),
                    request: permission_request(request_id),
                    turn_id: Some(format!("turn-{generation}")),
                },
                &mut final_text,
                &mut final_message_id,
                &mut usage,
            )
            .await;
        }
        core.clear_pending_permissions(&agent_id, Some(1), "turn ended")
            .await;
        let pending = core.inner.pending_permissions.lock().await;
        let kept: Vec<&str> = pending[&agent_id]
            .iter()
            .map(|entry| entry.request.id.as_str())
            .collect();
        assert_eq!(kept, vec!["perm-next"]);
        drop(pending);
        assert_eq!(
            resolved_denies(&mut events),
            vec![("perm-old".to_string(), Some("turn-1".to_string()))]
        );
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn delete_agent_removes_pending_permissions() {
        let (core, agent_id, _home) = fixture().await;
        let mut final_text = String::new();
        let mut final_message_id = None;
        let mut usage = None;
        core.handle_stream_event(
            &agent_id,
            1,
            &AgentStreamEvent::PermissionRequested {
                provider: "mock".into(),
                request: permission_request("perm-delete"),
                turn_id: Some("turn-1".into()),
            },
            &mut final_text,
            &mut final_message_id,
            &mut usage,
        )
        .await;
        assert_eq!(core.snapshot(&agent_id).unwrap().pending_permissions, 1);
        let mut events = core.subscribe();
        core.delete_agent(&agent_id).await.unwrap();
        assert!(
            !core
                .inner
                .pending_permissions
                .lock()
                .await
                .contains_key(&agent_id),
            "delete leaked the pending entry"
        );
        assert_eq!(
            resolved_denies(&mut events),
            vec![("perm-delete".to_string(), Some("turn-1".to_string()))]
        );
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn delete_agent_clears_its_residue() {
        let (core, agent_id, home) = fixture().await;
        // Plant every per-agent residue kind: session-client
        // entry, idle-collection deferral, journaled rewind
        // intent, in-process receipt claim, and (sqlite) the
        // agent-scoped prompt receipts. A second agent's prompt
        // receipt and the daemon-wide creation receipt must
        // survive: only the deleted agent's own scope goes.
        core.inner.session_clients.lock().await.insert(
            agent_id.clone(),
            Arc::new(UnansweredPermissionClient {
                session: Arc::new(UnansweredPermissionSession {
                    flags: Default::default(),
                }),
                flags: Default::default(),
            }),
        );
        core.inner
            .idle_collect_not_before
            .lock()
            .await
            .insert(agent_id.clone(), Utc::now());
        core.write_rewind_intent(&RewindIntent {
            agent_id: agent_id.clone(),
            message_id: "m1".into(),
            cut_seq: 1,
            child_ids: vec![],
            phase: "prepared".into(),
            handle: None,
        })
        .unwrap();
        assert!(core.read_rewind_intent(&agent_id).is_some());
        core.inner.receipt_claims.lock().unwrap().insert((
            PROMPT_RECEIPT_NAMESPACE.to_string(),
            agent_id.clone(),
            "msg-1".to_string(),
        ));
        #[cfg(feature = "sqlite")]
        {
            let now = Utc::now().to_rfc3339();
            let agent_owned = agent_id.clone();
            core.sqlite_blocking(move |sqlite| {
                for (namespace, scope, key) in [
                    (PROMPT_RECEIPT_NAMESPACE, agent_owned.as_str(), "msg-1"),
                    (PROMPT_RECEIPT_NAMESPACE, agent_owned.as_str(), "msg-2"),
                    (PROMPT_RECEIPT_NAMESPACE, "other-agent", "msg-1"),
                    (
                        AGENT_CREATE_RECEIPT_NAMESPACE,
                        CREATION_RECEIPT_SCOPE,
                        "create-1",
                    ),
                ] {
                    sqlite
                        .claim_receipt(namespace, scope, key, "hash", None, &now)
                        .unwrap();
                }
            })
            .await
            .unwrap();
        }

        core.delete_agent(&agent_id).await.unwrap();

        assert!(
            !core
                .inner
                .session_clients
                .lock()
                .await
                .contains_key(&agent_id),
            "delete leaked the session_clients entry"
        );
        assert!(
            !core
                .inner
                .idle_collect_not_before
                .lock()
                .await
                .contains_key(&agent_id),
            "delete leaked the idle_collect_not_before entry"
        );
        assert!(
            core.read_rewind_intent(&agent_id).is_none(),
            "delete leaked the rewind intent"
        );
        assert!(
            !home
                .path()
                .join("rewind-intents")
                .join(format!("{agent_id}.json"))
                .exists(),
            "rewind intent file still on disk"
        );
        assert!(
            core.inner
                .receipt_claims
                .lock()
                .unwrap()
                .iter()
                .all(|(_, scope, _)| scope != &agent_id),
            "delete leaked an in-process receipt claim"
        );
        #[cfg(feature = "sqlite")]
        {
            let agent_owned = agent_id.clone();
            let (own, other, creation) = core
                .sqlite_blocking(move |sqlite| {
                    (
                        sqlite
                            .get_receipt(PROMPT_RECEIPT_NAMESPACE, &agent_owned, "msg-1")
                            .unwrap(),
                        sqlite
                            .get_receipt(PROMPT_RECEIPT_NAMESPACE, "other-agent", "msg-1")
                            .unwrap(),
                        sqlite
                            .get_receipt(
                                AGENT_CREATE_RECEIPT_NAMESPACE,
                                CREATION_RECEIPT_SCOPE,
                                "create-1",
                            )
                            .unwrap(),
                    )
                })
                .await
                .unwrap();
            assert!(own.is_none(), "delete leaked the agent's prompt receipts");
            assert!(other.is_some(), "another agent's receipt was deleted");
            assert!(
                creation.is_some(),
                "creation receipt deleted: the key would become reusable"
            );
        }
        core.stop().await.unwrap();
    }
}

#[cfg(test)]
mod queue_track_tests {
    use super::*;
    use std::sync::atomic::AtomicBool;

    /// Rewind-journal probe: the test points `path` at the
    /// agent's journal file once the agent exists, and the
    /// session records the journal phase found on disk at
    /// provider-call time, in call order.
    #[derive(Default)]
    struct RewindProbe {
        path: Option<PathBuf>,
        phases_at_call: Vec<Option<String>>,
        targets: Vec<(String, String, Option<usize>)>,
    }

    /// Fork-journal probe: the test points `home` at the core
    /// home once the agent exists, and the session records the
    /// fork-journal scopes found in the store at provider-call
    /// time, in call order.
    #[derive(Default)]
    struct ForkProbe {
        home: Option<PathBuf>,
        journal_scopes_at_call: Vec<Vec<String>>,
    }

    /// Session whose runs block while `block` is set (interrupt or
    /// clearing `block` releases them) and whose steer outcome is
    /// configurable, so queue rows can be observed mid-turn and
    /// mid-dispatch.
    struct QueueFakeSession {
        block: Arc<AtomicBool>,
        steer_ok: Arc<AtomicBool>,
        runs: Arc<std::sync::Mutex<Vec<String>>>,
        steered: Arc<std::sync::Mutex<Vec<String>>>,
        rewind_probe: Arc<std::sync::Mutex<RewindProbe>>,
        fork_probe: Arc<std::sync::Mutex<ForkProbe>>,
        flags: crate::provider::AgentCapabilityFlags,
    }
    #[async_trait::async_trait]
    impl AgentSession for QueueFakeSession {
        fn provider(&self) -> &str {
            "mock"
        }
        fn id(&self) -> Option<String> {
            Some("queue-fake".into())
        }
        fn capabilities(&self) -> &crate::provider::AgentCapabilityFlags {
            &self.flags
        }
        async fn run(
            &self,
            prompt: &str,
            _events: &crate::provider::AgentEventSink,
        ) -> Result<AgentRunResult> {
            self.runs.lock().unwrap().push(prompt.to_string());
            while self.block.load(Ordering::SeqCst) {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            Ok(AgentRunResult {
                session_id: "queue-fake".into(),
                final_text: format!("done: {prompt}"),
                usage: None,
                timeline: vec![],
                canceled: false,
                error: None,
                code: None,
            })
        }
        async fn start_turn(&self, _p: &str) -> Result<String> {
            Ok("t".into())
        }
        async fn steer_active_turn(&self, prompt: &str, _t: &str) -> Result<bool> {
            if self.steer_ok.load(Ordering::SeqCst) {
                self.steered.lock().unwrap().push(prompt.to_string());
                Ok(true)
            } else {
                Ok(false)
            }
        }
        async fn interrupt(&self) -> Result<()> {
            self.block.store(false, Ordering::SeqCst);
            Ok(())
        }
        async fn close(&self) -> Result<()> {
            Ok(())
        }
        async fn get_runtime_info(&self) -> Result<RuntimeInfo> {
            Ok(RuntimeInfo {
                provider: "mock".into(),
                session_id: None,
                model: None,
                thinking_option_id: None,
                mode_id: None,
                extra: None,
            })
        }
        async fn get_available_modes(&self) -> Result<Vec<crate::AgentMode>> {
            Ok(vec![])
        }
        async fn get_current_mode(&self) -> Result<Option<String>> {
            Ok(None)
        }
        async fn set_mode(&self, _m: &str) -> Result<()> {
            Ok(())
        }
        async fn set_model(&self, _m: Option<&str>) -> Result<()> {
            Ok(())
        }
        fn get_pending_permissions(&self) -> Vec<crate::provider::AgentPermissionRequest> {
            vec![]
        }
        async fn respond_to_permission(
            &self,
            _r: &str,
            _x: AgentPermissionResponse,
        ) -> Result<Option<String>> {
            Ok(None)
        }
        fn describe_persistence(&self) -> Option<crate::PersistenceHandle> {
            None
        }
        async fn rewind_conversation(
            &self,
            target: &RewindTarget,
        ) -> Result<Option<crate::PersistenceHandle>> {
            // Record the journal exactly as it stands on disk
            // when the provider is called: the core must have
            // awaited the `prepared` write before this point.
            let mut probe = self.rewind_probe.lock().unwrap();
            let phase = probe
                .path
                .as_deref()
                .and_then(AgentsCore::read_rewind_intent_at)
                .map(|intent| intent.phase);
            probe.phases_at_call.push(phase);
            probe.targets.push((
                target.message_id.clone(),
                target.text.clone(),
                target.ordinal,
            ));
            Ok(Some(crate::PersistenceHandle {
                provider: "mock".into(),
                session_id: "rewound-session".into(),
                native_handle: None,
                metadata: None,
            }))
        }
        async fn fork_current(&self) -> Result<crate::PersistenceHandle> {
            // Record the fork journal exactly as it stands in
            // the store when the provider is called: the core
            // must have claimed it before this point (and so
            // before the timeline copy that follows).
            #[cfg(feature = "sqlite")]
            {
                let mut probe = self.fork_probe.lock().unwrap();
                if let Some(home) = &probe.home {
                    let scopes = crate::store::open_sqlite_store_read_only(home)
                        .ok()
                        .flatten()
                        .and_then(|store| {
                            store.receipts().list_namespace(FORK_JOURNAL_NAMESPACE).ok()
                        })
                        .map(|rows| rows.into_iter().map(|row| row.scope_id).collect())
                        .unwrap_or_default();
                    probe.journal_scopes_at_call.push(scopes);
                }
            }
            Ok(crate::PersistenceHandle {
                provider: "mock".into(),
                session_id: "forked-session".into(),
                native_handle: None,
                metadata: None,
            })
        }
    }

    struct QueueFakeClient {
        session: Arc<QueueFakeSession>,
        flags: crate::provider::AgentCapabilityFlags,
    }
    #[async_trait::async_trait]
    impl AgentClient for QueueFakeClient {
        fn provider(&self) -> &str {
            "mock"
        }
        fn capabilities(&self) -> &crate::provider::AgentCapabilityFlags {
            &self.flags
        }
        async fn create_session(&self, _c: &AgentSessionConfig) -> Result<Arc<dyn AgentSession>> {
            Ok(self.session.clone())
        }
        async fn resume_session(
            &self,
            _h: &crate::PersistenceHandle,
            _c: &AgentSessionConfig,
        ) -> Result<Arc<dyn AgentSession>> {
            Ok(self.session.clone())
        }
        async fn fetch_catalog(&self) -> Result<crate::provider::ProviderCatalog> {
            Ok(Default::default())
        }
        async fn is_available(&self) -> bool {
            true
        }
    }

    struct Fixture {
        core: AgentsCore,
        agent_id: String,
        block: Arc<AtomicBool>,
        steer_ok: Arc<AtomicBool>,
        runs: Arc<std::sync::Mutex<Vec<String>>>,
        steered: Arc<std::sync::Mutex<Vec<String>>>,
        rewind_probe: Arc<std::sync::Mutex<RewindProbe>>,
        fork_probe: Arc<std::sync::Mutex<ForkProbe>>,
        home: PathBuf,
        _home: tempfile::TempDir,
    }

    async fn fixture() -> Fixture {
        fixture_inner(false, false).await
    }

    /// Fixture whose session/client advertise rewind support,
    /// for the journal-ordering test.
    async fn rewind_fixture() -> Fixture {
        fixture_inner(true, false).await
    }

    /// Fixture whose session/client advertise fork support,
    /// for the fork-journal tests.
    async fn fork_fixture() -> Fixture {
        fixture_inner(false, true).await
    }

    async fn fixture_inner(rewind: bool, fork: bool) -> Fixture {
        let home = tempfile::tempdir().unwrap();
        let block = Arc::new(AtomicBool::new(false));
        let steer_ok = Arc::new(AtomicBool::new(true));
        let runs = Arc::new(std::sync::Mutex::new(Vec::new()));
        let steered = Arc::new(std::sync::Mutex::new(Vec::new()));
        let rewind_probe = Arc::new(std::sync::Mutex::new(RewindProbe::default()));
        let fork_probe = Arc::new(std::sync::Mutex::new(ForkProbe::default()));
        let flags = crate::provider::AgentCapabilityFlags {
            supports_rewind_conversation: rewind.then_some(true),
            supports_fork_current: fork.then_some(true),
            ..Default::default()
        };
        let session = Arc::new(QueueFakeSession {
            block: block.clone(),
            steer_ok: steer_ok.clone(),
            runs: runs.clone(),
            steered: steered.clone(),
            rewind_probe: rewind_probe.clone(),
            fork_probe: fork_probe.clone(),
            flags: flags.clone(),
        });
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(QueueFakeClient { session, flags }))
            .await;
        core.start().await.unwrap();
        let record = core
            .create_agent(AgentSessionConfig {
                provider: "mock".into(),
                cwd: home.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        Fixture {
            core,
            agent_id: record.id,
            block,
            steer_ok,
            runs,
            steered,
            rewind_probe,
            fork_probe,
            home: home.path().to_path_buf(),
            _home: home,
        }
    }

    async fn wait_running(f: &Fixture) {
        for _ in 0..200 {
            if f.core
                .snapshot(&f.agent_id)
                .is_some_and(|s| s.record.last_status == AgentStatus::Running)
            {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        panic!("agent never reached running");
    }

    async fn admit_queued(f: &Fixture, message_id: &str, text: &str) {
        let admission = f
            .core
            .admit_message(
                &f.agent_id,
                text,
                MessageSenderKind::Human,
                Some(ActiveTurnBehavior::Queue),
                Some(message_id),
            )
            .await
            .unwrap();
        assert_eq!(admission.receipt.status, SendMessageStatus::Queued);
    }

    #[tokio::test]
    async fn queue_snapshot_withdraw_receipt_spent_and_promote_steer() {
        let f = fixture().await;
        f.block.store(true, Ordering::SeqCst);
        let core = f.core.clone();
        let agent_id = f.agent_id.clone();
        let running = tokio::spawn(async move { core.run_agent(&agent_id, "first").await });
        wait_running(&f).await;
        admit_queued(&f, "q1", "later one").await;
        admit_queued(&f, "q2", "later two").await;

        let snapshot = f.core.queue_snapshot(&f.agent_id).await.unwrap();
        assert!(!snapshot.held);
        assert_eq!(
            snapshot
                .messages
                .iter()
                .map(|m| m.message_id.as_str())
                .collect::<Vec<_>>(),
            vec!["q1", "q2"]
        );
        assert!(snapshot.messages.iter().all(|m| !m.dispatching));
        // Cursor is stable without a mutation and changes on one.
        let cursor = snapshot.cursor.clone();
        assert_eq!(
            f.core.queue_snapshot(&f.agent_id).await.unwrap().cursor,
            cursor
        );

        // Withdraw returns the row, announces the change, and the
        // receipt stays spent: the same messageId answers duplicate
        // and resubmits nothing.
        let mut events = f.core.subscribe();
        let withdrawn = f.core.withdraw_queued(&f.agent_id, "q1").await.unwrap();
        assert_eq!(&*withdrawn.text, "later one");
        let event = tokio::time::timeout(std::time::Duration::from_secs(5), events.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(event, CoreEvent::QueueChanged { ref agent_id } if agent_id == &f.agent_id),
            "{event:?}"
        );
        assert!(matches!(
            f.core.withdraw_queued(&f.agent_id, "q1").await,
            Err(AgentsError::QueuedMessageNotFound { .. })
        ));
        let retry = f
            .core
            .admit_message(
                &f.agent_id,
                "later one",
                MessageSenderKind::Human,
                Some(ActiveTurnBehavior::Queue),
                Some("q1"),
            )
            .await
            .unwrap();
        assert_eq!(retry.receipt.status, SendMessageStatus::Duplicate);
        let after_withdraw = f.core.queue_snapshot(&f.agent_id).await.unwrap();
        assert_eq!(after_withdraw.messages.len(), 1);
        assert_ne!(after_withdraw.cursor, cursor, "mutation bumps cursor");

        // Cannot-steer keeps the row queued; steer then delivers it.
        f.steer_ok.store(false, Ordering::SeqCst);
        let receipt = f
            .core
            .promote_queued(&f.agent_id, "q2", ActiveTurnBehavior::Steer)
            .await
            .unwrap();
        assert!(receipt.queued);
        assert_eq!(receipt.status, SendMessageStatus::Queued);
        f.steer_ok.store(true, Ordering::SeqCst);
        let receipt = f
            .core
            .promote_queued(&f.agent_id, "q2", ActiveTurnBehavior::Steer)
            .await
            .unwrap();
        assert!(!receipt.queued);
        assert_eq!(receipt.status, SendMessageStatus::Dispatched);
        assert_eq!(f.steered.lock().unwrap().clone(), vec!["later two"]);
        assert!(f
            .core
            .queue_snapshot(&f.agent_id)
            .await
            .unwrap()
            .messages
            .is_empty());

        // Unknown rows and a queue-behaviour promote refuse.
        assert!(matches!(
            f.core
                .promote_queued(&f.agent_id, "nope", ActiveTurnBehavior::Steer)
                .await,
            Err(AgentsError::QueuedMessageNotFound { .. })
        ));
        assert!(matches!(
            f.core
                .promote_queued(&f.agent_id, "q2", ActiveTurnBehavior::Queue)
                .await,
            Err(AgentsError::InvalidConfig(_))
        ));
        assert!(matches!(
            f.core.queue_snapshot("missing-agent").await,
            Err(AgentsError::AgentNotFound(_))
        ));

        f.block.store(false, Ordering::SeqCst);
        running.await.unwrap().unwrap();
        f.core.stop().await.unwrap();
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn steer_admission_fails_closed_when_receipt_transition_refused() {
        // Receipt transition refused (seam): the prompt must not
        // reach the provider's steer while its receipt still
        // reads admitted; it stays queued and dispatches at
        // drain once the running turn settles.
        let f = fixture().await;
        f.block.store(true, Ordering::SeqCst);
        let core = f.core.clone();
        let agent_id = f.agent_id.clone();
        let running = tokio::spawn(async move { core.run_agent(&agent_id, "first").await });
        wait_running(&f).await;
        f.core
            .inner
            .fail_next_steer_receipt_transition
            .store(true, Ordering::SeqCst);
        let admission = f
            .core
            .admit_message(
                &f.agent_id,
                "steer text",
                MessageSenderKind::Human,
                Some(ActiveTurnBehavior::Steer),
                Some("s1"),
            )
            .await
            .unwrap();
        assert_eq!(admission.receipt.status, SendMessageStatus::Queued);
        assert!(
            f.steered.lock().unwrap().is_empty(),
            "provider steer must not be called"
        );
        let snapshot = f.core.queue_snapshot(&f.agent_id).await.unwrap();
        assert_eq!(snapshot.messages.len(), 1);
        assert_eq!(snapshot.messages[0].message_id, "s1");
        assert!(!snapshot.messages[0].dispatching);
        assert!(!snapshot.held);
        // Receipt never left admitted.
        let agent_owned = f.agent_id.clone();
        let record = f
            .core
            .sqlite_blocking(move |sqlite| {
                sqlite.get_receipt(PROMPT_RECEIPT_NAMESPACE, &agent_owned, "s1")
            })
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(record.state, agents_store::ReceiptState::Admitted);
        // Turn settles: the queued row drains as a batch and
        // its receipt completes through the normal path.
        f.block.store(false, Ordering::SeqCst);
        running.await.unwrap().unwrap();
        for _ in 0..200 {
            if f.core
                .queue_snapshot(&f.agent_id)
                .await
                .unwrap()
                .messages
                .is_empty()
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!(
            f.core
                .queue_snapshot(&f.agent_id)
                .await
                .unwrap()
                .messages
                .is_empty(),
            "queued steer row dispatched at drain"
        );
        assert!(f
            .runs
            .lock()
            .unwrap()
            .iter()
            .any(|prompt| prompt == "steer text"));
        f.core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn promote_interrupt_reopens_held_queue_and_dispatches_in_order() {
        let f = fixture().await;
        f.block.store(true, Ordering::SeqCst);
        let core = f.core.clone();
        let agent_id = f.agent_id.clone();
        let running = tokio::spawn(async move { core.run_agent(&agent_id, "first").await });
        wait_running(&f).await;
        admit_queued(&f, "q1", "held one").await;
        admit_queued(&f, "q2", "held two").await;
        // Stop holds the queue; the running turn settles.
        f.core.interrupt_agent(&f.agent_id).await.unwrap();
        running.await.unwrap().unwrap();
        let snapshot = f.core.queue_snapshot(&f.agent_id).await.unwrap();
        assert!(snapshot.held, "{snapshot:?}");
        assert_eq!(snapshot.messages.len(), 2);

        // Promoting q2 as interrupt reopens and dispatches in
        // queue order: q1 still goes first, joined in one batch.
        let receipt = f
            .core
            .promote_queued(&f.agent_id, "q2", ActiveTurnBehavior::Interrupt)
            .await
            .unwrap();
        assert!(!receipt.queued);
        assert_eq!(receipt.behavior, ActiveTurnBehavior::Interrupt);
        assert!(f
            .runs
            .lock()
            .unwrap()
            .iter()
            .any(|prompt| prompt == "held one\nheld two"));
        let snapshot = f.core.queue_snapshot(&f.agent_id).await.unwrap();
        assert!(!snapshot.held);
        assert!(snapshot.messages.is_empty());
        f.core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn auto_archive_does_not_deadlock_against_workspace_archive() {
        // Lock order is workspace lane -> agent op lock. The
        // autoArchive hook used to take the lane (via
        // archive_workspace) while holding the op lock, so a
        // concurrent workspace archive waiting on that op lock
        // deadlocked the turn.
        let f = fixture().await;
        let cwd = f._home.path().to_string_lossy().into_owned();
        let project = f.core.create_project(&cwd).await.unwrap();
        let workspace = f
            .core
            .create_workspace(&project.project_id, cwd.clone(), WorkspaceKind::Worktree)
            .await
            .unwrap();
        let record = f
            .core
            .create_agent(AgentSessionConfig {
                provider: "mock".into(),
                cwd,
                workspace_id: Some(workspace.workspace_id.clone()),
                auto_archive: Some(true),
                ..Default::default()
            })
            .await
            .unwrap();
        f.block.store(true, Ordering::SeqCst);
        let core = f.core.clone();
        let agent_id = record.id.clone();
        let run = tokio::spawn(async move { core.run_agent(&agent_id, "work").await });
        // Wait for the turn to be running (op lock held).
        for _ in 0..200 {
            if f.core
                .snapshot(&record.id)
                .is_some_and(|s| s.record.last_status == AgentStatus::Running)
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let core = f.core.clone();
        let workspace_id = workspace.workspace_id.clone();
        let archive = tokio::spawn(async move { core.archive_workspace(&workspace_id).await });
        // Let the archive take the lane and wait on the op lock,
        // then let the turn settle into autoArchive.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        f.block.store(false, Ordering::SeqCst);
        let done = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            (run.await, archive.await)
        })
        .await;
        assert!(
            done.is_ok(),
            "autoArchive deadlocked against workspace archive"
        );
        let (run, archive) = done.unwrap();
        run.unwrap().unwrap();
        archive.unwrap().unwrap();
    }

    #[tokio::test]
    async fn aborted_dispatch_clears_marker_and_holds_queue() {
        let f = fixture().await;
        f.block.store(true, Ordering::SeqCst);
        let admission = f
            .core
            .admit_message(
                &f.agent_id,
                "dispatch me",
                MessageSenderKind::Human,
                Some(ActiveTurnBehavior::Queue),
                Some("a1"),
            )
            .await
            .unwrap();
        // Wait until the batch is dispatching inside the blocked run.
        for _ in 0..200 {
            let snapshot = f.core.queue_snapshot(&f.agent_id).await.unwrap();
            if snapshot.messages.iter().any(|m| m.dispatching) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        // Abort the drain task mid-dispatch: the cleanup guard
        // must clear the marker and hold the queue instead of
        // wedging the queue track until restart.
        admission.dispatch.as_ref().unwrap().abort();
        let mut snapshot = f.core.queue_snapshot(&f.agent_id).await.unwrap();
        for _ in 0..200 {
            if snapshot.held && snapshot.messages.iter().all(|m| !m.dispatching) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            snapshot = f.core.queue_snapshot(&f.agent_id).await.unwrap();
        }
        assert!(snapshot.held, "{snapshot:?}");
        assert!(
            snapshot.messages.iter().all(|m| !m.dispatching),
            "{snapshot:?}"
        );
        // The receipt stays dispatching and the in-process claim
        // is forgotten: a retry answers outcome-unknown, never a
        // duplicate ack or a blind resubmission.
        let retry = f
            .core
            .admit_message(
                &f.agent_id,
                "dispatch me",
                MessageSenderKind::Human,
                Some(ActiveTurnBehavior::Queue),
                Some("a1"),
            )
            .await;
        assert!(
            matches!(retry, Err(AgentsError::RequestOutcomeUnknown { .. })),
            "retry must answer outcome-unknown"
        );
        f.block.store(false, Ordering::SeqCst);
    }

    /// Install the one-shot persist gate: the next queue
    /// persist/claim sync blocks in its blocking closure.
    fn install_persist_gate(f: &Fixture) -> Arc<QueuePersistTestGate> {
        let gate = Arc::new(QueuePersistTestGate::new());
        *f.core.inner.queue_persist_test_gate.lock().unwrap() = Some(gate.clone());
        gate
    }

    async fn wait_gate_entered(gate: &QueuePersistTestGate) {
        for _ in 0..400 {
            if gate.entered() {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        panic!("queue persist never reached the test gate");
    }

    async fn wait_snapshot(f: &Fixture, pred: impl Fn(&QueueSnapshot) -> bool) -> QueueSnapshot {
        let mut snapshot = f.core.queue_snapshot(&f.agent_id).await.unwrap();
        for _ in 0..400 {
            if pred(&snapshot) {
                return snapshot;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            snapshot = f.core.queue_snapshot(&f.agent_id).await.unwrap();
        }
        panic!("queue snapshot never matched: {snapshot:?}");
    }

    /// Durable queue rows (ids, held) as a restart would load.
    async fn durable_queue(f: &Fixture) -> (Vec<String>, bool) {
        let agent_id = f.agent_id.clone();
        f.core
            .sqlite_blocking(move |sqlite| sqlite.load_queues())
            .await
            .unwrap()
            .unwrap()
            .into_iter()
            .find(|(id, _, _)| id == &agent_id)
            .map(|(_, items, held)| (items.iter().map(|m| m.message_id.clone()).collect(), held))
            .unwrap_or_default()
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn aborted_drain_persist_returns_batch_to_held_queue() {
        // Abort while the drain's pre-dispatch persist is in
        // its blocking closure: the batch was already taken
        // from the queue, and the guard used to be installed
        // only after that persist, so the batch wedged in
        // the dispatching map forever.
        let f = fixture().await;
        f.block.store(true, Ordering::SeqCst);
        let core = f.core.clone();
        let agent_id = f.agent_id.clone();
        let running = tokio::spawn(async move { core.run_agent(&agent_id, "first").await });
        wait_running(&f).await;
        admit_queued(&f, "q1", "queued one").await;
        let gate = install_persist_gate(&f);
        // Turn settles and drains: the drain persist blocks.
        f.block.store(false, Ordering::SeqCst);
        wait_gate_entered(&gate).await;
        running.abort();
        gate.release();
        let snapshot = wait_snapshot(&f, |s| {
            s.held
                && s.messages.len() == 1
                && s.messages[0].message_id == "q1"
                && !s.messages[0].dispatching
        })
        .await;
        assert!(snapshot.held, "{snapshot:?}");
        // Provider never saw the queued prompt; receipt stays
        // admitted and a retry answers duplicate.
        assert_eq!(f.runs.lock().unwrap().clone(), vec!["first".to_string()]);
        let (durable, durable_held) = durable_queue(&f).await;
        assert_eq!(durable, vec!["q1".to_string()]);
        assert!(durable_held);
        let retry = f
            .core
            .admit_message(
                &f.agent_id,
                "queued one",
                MessageSenderKind::Human,
                Some(ActiveTurnBehavior::Queue),
                Some("q1"),
            )
            .await
            .unwrap();
        assert_eq!(retry.receipt.status, SendMessageStatus::Duplicate);
        f.core.stop().await.unwrap();
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn aborted_promote_steer_persist_unmarks_and_restores_behavior() {
        let f = fixture().await;
        f.block.store(true, Ordering::SeqCst);
        let core = f.core.clone();
        let agent_id = f.agent_id.clone();
        let running = tokio::spawn(async move { core.run_agent(&agent_id, "first").await });
        wait_running(&f).await;
        admit_queued(&f, "q1", "steer me").await;
        let gate = install_persist_gate(&f);
        let core = f.core.clone();
        let agent_id = f.agent_id.clone();
        let promote = tokio::spawn(async move {
            core.promote_queued(&agent_id, "q1", ActiveTurnBehavior::Steer)
                .await
        });
        wait_gate_entered(&gate).await;
        promote.abort();
        gate.release();
        let snapshot = wait_snapshot(&f, |s| {
            s.messages.len() == 1
                && !s.messages[0].dispatching
                && s.messages[0].behavior == ActiveTurnBehavior::Queue
        })
        .await;
        assert!(!snapshot.held, "{snapshot:?}");
        assert!(f.steered.lock().unwrap().is_empty());
        let (durable, _) = durable_queue(&f).await;
        assert_eq!(durable, vec!["q1".to_string()]);
        f.block.store(false, Ordering::SeqCst);
        running.await.unwrap().unwrap();
        f.core.stop().await.unwrap();
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn aborted_withdraw_persist_restores_row_in_order() {
        let f = fixture().await;
        f.block.store(true, Ordering::SeqCst);
        let core = f.core.clone();
        let agent_id = f.agent_id.clone();
        let running = tokio::spawn(async move { core.run_agent(&agent_id, "first").await });
        wait_running(&f).await;
        admit_queued(&f, "q1", "one").await;
        admit_queued(&f, "q2", "two").await;
        let gate = install_persist_gate(&f);
        let core = f.core.clone();
        let agent_id = f.agent_id.clone();
        let withdraw = tokio::spawn(async move { core.withdraw_queued(&agent_id, "q1").await });
        wait_gate_entered(&gate).await;
        withdraw.abort();
        gate.release();
        // The detached sync (without q1) lands first; the
        // rollback persist must overwrite it, in memory and
        // durably, with q1 back at its old position. Poll
        // the durable side too: the in-memory row returns
        // before the rollback sync lands.
        let mut durable = Vec::new();
        for _ in 0..400 {
            durable = durable_queue(&f).await.0;
            if durable == vec!["q1".to_string(), "q2".to_string()] {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(durable, vec!["q1".to_string(), "q2".to_string()]);
        let snapshot = f.core.queue_snapshot(&f.agent_id).await.unwrap();
        assert_eq!(
            snapshot
                .messages
                .iter()
                .map(|m| m.message_id.as_str())
                .collect::<Vec<_>>(),
            vec!["q1", "q2"]
        );
        // Fingerprint tracks the rolled-back durable queue.
        let fingerprint = f
            .core
            .inner
            .queue_persisted_fingerprints
            .lock()
            .unwrap()
            .get(&f.agent_id)
            .copied();
        assert_eq!(
            fingerprint,
            Some(queue_persist_fingerprint(&snapshot.messages, snapshot.held))
        );
        f.block.store(false, Ordering::SeqCst);
        running.await.unwrap().unwrap();
        f.core.stop().await.unwrap();
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn aborted_switch_admit_persist_withdraws_switch_row() {
        let f = fixture().await;
        let gate = install_persist_gate(&f);
        let core = f.core.clone();
        let agent_id = f.agent_id.clone();
        let switch = tokio::spawn(async move {
            core.queue_provider_switch(
                &agent_id,
                "mock",
                ProviderSwitchSettings::default(),
                "switch prompt",
                ProviderSwitchBehavior::Queue,
            )
            .await
        });
        wait_gate_entered(&gate).await;
        switch.abort();
        gate.release();
        let snapshot = wait_snapshot(&f, |s| s.messages.is_empty()).await;
        assert!(snapshot.messages.is_empty(), "{snapshot:?}");
        // Durable side settles empty too (rollback sync after
        // the detached admit sync).
        let mut durable = vec!["pending".to_string()];
        for _ in 0..400 {
            durable = durable_queue(&f).await.0;
            if durable.is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!(durable.is_empty(), "{durable:?}");
        assert!(f.runs.lock().unwrap().is_empty());
        f.core.stop().await.unwrap();
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn aborted_admit_claim_holds_row_and_records_claim_and_fingerprint() {
        // Abort at the claim+sync await: the detached
        // transaction still commits, so the row is claimed
        // work — it stays queued and held (no drain was
        // spawned), and the in-process claim + persist
        // fingerprint are recorded by the blocking closure.
        let f = fixture().await;
        f.block.store(true, Ordering::SeqCst);
        let core = f.core.clone();
        let agent_id = f.agent_id.clone();
        let running = tokio::spawn(async move { core.run_agent(&agent_id, "first").await });
        wait_running(&f).await;
        let gate = install_persist_gate(&f);
        let core = f.core.clone();
        let agent_id = f.agent_id.clone();
        let admit = tokio::spawn(async move {
            core.admit_message(
                &agent_id,
                "claimed one",
                MessageSenderKind::Human,
                Some(ActiveTurnBehavior::Queue),
                Some("c1"),
            )
            .await
        });
        wait_gate_entered(&gate).await;
        admit.abort();
        gate.release();
        let snapshot = wait_snapshot(&f, |s| {
            s.held && s.messages.len() == 1 && !s.messages[0].dispatching
        })
        .await;
        assert_eq!(snapshot.messages[0].message_id, "c1");
        assert!(
            f.core.inner.receipt_claims.lock().unwrap().contains(&(
                PROMPT_RECEIPT_NAMESPACE.to_string(),
                f.agent_id.clone(),
                "c1".to_string(),
            )),
            "claim recorded inside the blocking closure"
        );
        let fingerprint = f
            .core
            .inner
            .queue_persisted_fingerprints
            .lock()
            .unwrap()
            .get(&f.agent_id)
            .copied();
        assert_eq!(
            fingerprint,
            Some(queue_persist_fingerprint(&snapshot.messages, snapshot.held))
        );
        let (durable, durable_held) = durable_queue(&f).await;
        assert_eq!(durable, vec!["c1".to_string()]);
        assert!(durable_held);
        let retry = f
            .core
            .admit_message(
                &f.agent_id,
                "claimed one",
                MessageSenderKind::Human,
                Some(ActiveTurnBehavior::Queue),
                Some("c1"),
            )
            .await
            .unwrap();
        assert_eq!(retry.receipt.status, SendMessageStatus::Duplicate);
        f.block.store(false, Ordering::SeqCst);
        running.await.unwrap().unwrap();
        f.core.stop().await.unwrap();
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn aborted_steer_admit_claim_unmarks_and_holds_row() {
        let f = fixture().await;
        f.block.store(true, Ordering::SeqCst);
        let core = f.core.clone();
        let agent_id = f.agent_id.clone();
        let running = tokio::spawn(async move { core.run_agent(&agent_id, "first").await });
        wait_running(&f).await;
        let gate = install_persist_gate(&f);
        let core = f.core.clone();
        let agent_id = f.agent_id.clone();
        let admit = tokio::spawn(async move {
            core.admit_message(
                &agent_id,
                "steer claimed",
                MessageSenderKind::Human,
                Some(ActiveTurnBehavior::Steer),
                Some("s1"),
            )
            .await
        });
        wait_gate_entered(&gate).await;
        admit.abort();
        gate.release();
        let snapshot = wait_snapshot(&f, |s| {
            s.held
                && s.messages.len() == 1
                && s.messages[0].message_id == "s1"
                && !s.messages[0].dispatching
        })
        .await;
        assert!(snapshot.held, "{snapshot:?}");
        assert!(f.steered.lock().unwrap().is_empty());
        f.block.store(false, Ordering::SeqCst);
        running.await.unwrap().unwrap();
        f.core.stop().await.unwrap();
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn aborted_promote_interrupt_restores_behavior_and_holds() {
        let f = fixture().await;
        f.block.store(true, Ordering::SeqCst);
        let core = f.core.clone();
        let agent_id = f.agent_id.clone();
        let running = tokio::spawn(async move { core.run_agent(&agent_id, "first").await });
        wait_running(&f).await;
        admit_queued(&f, "q1", "promote me").await;
        let gate = install_persist_gate(&f);
        let core = f.core.clone();
        let agent_id = f.agent_id.clone();
        let promote = tokio::spawn(async move {
            core.promote_queued(&agent_id, "q1", ActiveTurnBehavior::Interrupt)
                .await
        });
        // The gate blocks the interrupt's queue-hold persist,
        // after the row was restamped to interrupt.
        wait_gate_entered(&gate).await;
        promote.abort();
        gate.release();
        let snapshot = wait_snapshot(&f, |s| {
            s.held
                && s.messages.len() == 1
                && s.messages[0].behavior == ActiveTurnBehavior::Queue
                && !s.messages[0].dispatching
        })
        .await;
        assert!(snapshot.held, "{snapshot:?}");
        running.await.unwrap().unwrap();
        f.core.stop().await.unwrap();
    }

    #[test]
    fn schedule_running_guard_removes_on_drop() {
        let set = Arc::new(std::sync::Mutex::new(HashSet::from(["s1".to_string()])));
        let guard = ScheduleRunningGuard {
            set: set.clone(),
            id: "s1".to_string(),
        };
        drop(guard);
        assert!(set.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn rewind_intent_provider_done_reconciles_rows_and_handle() {
        let f = fixture().await;
        for (message_id, text) in [("m1", "first"), ("m2", "second")] {
            f.core
                .append_timeline_item(
                    &f.agent_id,
                    TimelineItem::new(
                        None,
                        TimelineKind::UserMessage {
                            message_id: message_id.into(),
                            text: text.into(),
                        },
                    ),
                )
                .await;
        }
        let rows = f.core.fork_timeline_rows(&f.agent_id).await.unwrap();
        assert_eq!(rows.len(), 2, "{rows:?}");
        // Simulate a crash after the provider fork returned its
        // handle but before the record/rows moved.
        let intent = RewindIntent {
            agent_id: f.agent_id.clone(),
            message_id: "m2".into(),
            cut_seq: rows[1].seq,
            child_ids: vec![],
            phase: "provider_done".into(),
            handle: Some(crate::PersistenceHandle {
                provider: "mock".into(),
                session_id: "cut-session".into(),
                native_handle: None,
                metadata: None,
            }),
        };
        f.core.write_rewind_intent(&intent).unwrap();
        assert!(f.core.reconcile_rewind_intent(&f.agent_id).await.unwrap());
        let rows = f.core.fork_timeline_rows(&f.agent_id).await.unwrap();
        assert_eq!(rows.len(), 1, "{rows:?}");
        let record = f.core.snapshot(&f.agent_id).unwrap().record;
        assert_eq!(
            record.persistence.as_ref().map(|h| h.session_id.as_str()),
            Some("cut-session")
        );
        assert!(f.core.read_rewind_intent(&f.agent_id).is_none());
        // A prepared intent (provider outcome never journaled)
        // is discarded without touching rows or handle.
        let mut prepared = intent.clone();
        prepared.phase = "prepared".into();
        prepared.handle = None;
        f.core.write_rewind_intent(&prepared).unwrap();
        assert!(!f.core.reconcile_rewind_intent(&f.agent_id).await.unwrap());
        assert_eq!(
            f.core.fork_timeline_rows(&f.agent_id).await.unwrap().len(),
            1
        );
        assert!(f.core.read_rewind_intent(&f.agent_id).is_none());
    }

    /// The journal writes run on the blocking pool, but both
    /// are awaited in place: `prepared` is on disk when the
    /// provider is called, and `provider_done` is on disk
    /// before the record (and then the rows) move. The second
    /// half is observed by making the record save after the
    /// provider call fail deterministically (corrupt on-disk
    /// record): the journal must already read `provider_done`
    /// with the returned handle, and no row may have retired.
    #[tokio::test]
    async fn rewind_journals_prepared_before_provider_and_provider_done_before_record_move() {
        let f = rewind_fixture().await;
        for (message_id, text) in [("m1", "first"), ("m2", "second")] {
            f.core
                .append_timeline_item(
                    &f.agent_id,
                    TimelineItem::new(
                        None,
                        TimelineKind::UserMessage {
                            message_id: message_id.into(),
                            text: text.into(),
                        },
                    ),
                )
                .await;
        }
        f.rewind_probe.lock().unwrap().path = f.core.rewind_intent_path(&f.agent_id);
        let record_path = {
            let owned_id = f.agent_id.clone();
            f.core
                .registry_read(move |registry| registry.path_for(registry.get(&owned_id).unwrap()))
                .await
        };
        std::fs::write(&record_path, "not json").unwrap();

        let err = f.core.rewind_agent(&f.agent_id, "m2").await.unwrap_err();
        assert!(
            matches!(err, AgentsError::AgentRecordCorrupt { .. }),
            "{err:?}"
        );
        assert_eq!(
            f.rewind_probe.lock().unwrap().phases_at_call,
            vec![Some("prepared".to_string())],
            "prepared intent was not on disk at provider-call time"
        );
        let intent = f
            .core
            .read_rewind_intent(&f.agent_id)
            .expect("provider_done intent kept for reconcile");
        assert_eq!(intent.phase, "provider_done");
        assert_eq!(
            intent.handle.as_ref().map(|h| h.session_id.as_str()),
            Some("rewound-session")
        );
        assert_eq!(
            f.core.fork_timeline_rows(&f.agent_id).await.unwrap().len(),
            2,
            "rows retired before the record move succeeded"
        );
    }

    /// Targeted cut resolution matches the full-load oracle
    /// (`rewind_cut` over every row) for duplicate, first,
    /// middle, and last user ids; unknown and non-user ids
    /// answer not-found before the provider is called.
    #[tokio::test]
    async fn rewind_targeted_cut_equivalence_duplicate_unknown_first_last() {
        let f = rewind_fixture().await;
        for (kind, message_id, text) in [
            ("user", "m1", "first"),
            ("assistant", "a1", "hi"),
            ("user", "m2", "second"),
            ("user", "m1", "duplicate"),
            ("user", "m3", "last"),
        ] {
            let kind = if kind == "user" {
                TimelineKind::UserMessage {
                    message_id: message_id.into(),
                    text: text.into(),
                }
            } else {
                TimelineKind::AssistantMessage {
                    message_id: message_id.into(),
                    text: text.into(),
                }
            };
            f.core
                .append_timeline_item(&f.agent_id, TimelineItem::new(None, kind))
                .await;
        }
        let rows = f.core.fork_timeline_rows(&f.agent_id).await.unwrap();
        assert_eq!(rows.len(), 5);
        for message_id in ["m1", "m2", "m3"] {
            let (pos, oracle) = AgentsCore::rewind_cut(&rows, message_id).unwrap();
            let resolved = f
                .core
                .resolve_rewind_cut(&f.agent_id, message_id, false)
                .await
                .unwrap();
            assert_eq!(resolved.cut_seq, rows[pos].seq, "{message_id}");
            assert_eq!(resolved.cut_at, rows[pos].timestamp, "{message_id}");
            assert_eq!(resolved.target.text, oracle.text, "{message_id}");
            assert_eq!(resolved.target.ordinal, oracle.ordinal, "{message_id}");
            assert_eq!(resolved.removed, rows.len() - pos, "{message_id}");
        }
        for message_id in ["a1", "nope"] {
            assert!(matches!(
                f.core.rewind_agent(&f.agent_id, message_id).await,
                Err(AgentsError::RewindMessageNotFound { .. })
            ));
        }
        assert!(
            f.rewind_probe.lock().unwrap().targets.is_empty(),
            "provider called for a not-found cut"
        );
        // Last row first, then the first duplicate: removed
        // counts and provider targets follow the oracle.
        assert_eq!(f.core.rewind_agent(&f.agent_id, "m3").await.unwrap(), 1);
        assert_eq!(f.core.rewind_agent(&f.agent_id, "m1").await.unwrap(), 4);
        assert_eq!(
            f.rewind_probe.lock().unwrap().targets,
            vec![
                ("m3".to_string(), "last".to_string(), Some(3)),
                ("m1".to_string(), "first".to_string(), Some(0)),
            ]
        );
        assert!(f
            .core
            .fork_timeline_rows(&f.agent_id)
            .await
            .unwrap()
            .is_empty());
    }

    /// JSONL fallback end to end: the streaming scan cuts
    /// pre-restart on-disk rows the mirror never held, the
    /// mirror rebuilds from the tail before the cut, and
    /// the next append does not reuse a retired seq.
    #[tokio::test]
    async fn rewind_jsonl_fallback_scan_tail_and_next_seq() {
        let f = rewind_fixture().await;
        #[cfg(feature = "sqlite")]
        {
            *f.core.inner.sqlite_timeline.lock().await = None;
        }
        f.core.inner.projections.lock().await.remove(&f.agent_id);
        for (seq, kind) in [
            (
                1,
                TimelineKind::UserMessage {
                    message_id: "m1".into(),
                    text: "first".into(),
                },
            ),
            (
                2,
                TimelineKind::AssistantMessage {
                    message_id: "a1".into(),
                    text: "hi".into(),
                },
            ),
            (
                3,
                TimelineKind::UserMessage {
                    message_id: "m2".into(),
                    text: "second".into(),
                },
            ),
            (
                4,
                TimelineKind::UserMessage {
                    message_id: "m1".into(),
                    text: "duplicate".into(),
                },
            ),
            (
                5,
                TimelineKind::UserMessage {
                    message_id: "m3".into(),
                    text: "last".into(),
                },
            ),
        ] {
            let mut item = TimelineItem::new(None, kind);
            item.seq = seq;
            f.core.inner.timelines.append(&f.agent_id, &item).unwrap();
        }
        assert!(matches!(
            f.core.rewind_agent(&f.agent_id, "nope").await,
            Err(AgentsError::RewindMessageNotFound { .. })
        ));
        assert_eq!(f.core.rewind_agent(&f.agent_id, "m2").await.unwrap(), 3);
        assert_eq!(
            f.rewind_probe.lock().unwrap().targets,
            vec![("m2".to_string(), "second".to_string(), Some(1))]
        );
        let mirror = f.core.timeline_snapshot(&f.agent_id).await;
        assert_eq!(mirror.iter().map(|r| r.seq).collect::<Vec<_>>(), vec![1, 2]);
        let next_seq = f
            .core
            .inner
            .projections
            .lock()
            .await
            .get(&f.agent_id)
            .unwrap()
            .next_seq();
        assert_eq!(next_seq, 5, "counter regressed below the pre-cut max");
        f.core
            .append_timeline_item(
                &f.agent_id,
                TimelineItem::new(
                    None,
                    TimelineKind::UserMessage {
                        message_id: "after".into(),
                        text: "after".into(),
                    },
                ),
            )
            .await;
        let mirror = f.core.timeline_snapshot(&f.agent_id).await;
        assert_eq!(
            mirror.iter().map(|r| r.seq).collect::<Vec<_>>(),
            vec![1, 2, 6]
        );
    }

    /// The mirror-only fallback resolution (corrupt JSONL)
    /// follows the same duplicate/ordinal/removed/tail
    /// semantics as the targeted paths.
    #[test]
    fn resolve_cut_from_rows_matches_oracle() {
        let user = |seq: u64, id: &str, text: &str| {
            let mut item = TimelineItem::new(
                None,
                TimelineKind::UserMessage {
                    message_id: id.into(),
                    text: text.into(),
                },
            );
            item.seq = seq;
            item
        };
        let rows = vec![
            user(1, "m1", "first"),
            user(2, "m2", "second"),
            user(3, "m1", "duplicate"),
            user(4, "m3", "last"),
        ];
        for message_id in ["m1", "m2", "m3"] {
            let (pos, oracle) = AgentsCore::rewind_cut(&rows, message_id).unwrap();
            let resolved = AgentsCore::resolve_cut_from_rows(&rows, message_id, 1).unwrap();
            assert_eq!(resolved.cut_seq, rows[pos].seq);
            assert_eq!(resolved.target.text, oracle.text);
            assert_eq!(resolved.target.ordinal, oracle.ordinal);
            assert_eq!(resolved.removed, rows.len() - pos);
            let tail = resolved.jsonl_tail.unwrap();
            assert_eq!(tail.floor, 4);
            assert_eq!(tail.tail.len(), pos.min(1));
        }
        assert!(matches!(
            AgentsCore::resolve_cut_from_rows(&rows, "nope", 1),
            Err(AgentsError::RewindMessageNotFound { .. })
        ));
    }

    /// Large history: the mirror rebuild after a rewind
    /// retains only the mirror-capped tail of what remains,
    /// and the projection counter floors at the retirement
    /// seq — the next append continues past every retired
    /// seq instead of reusing one.
    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn rewind_large_history_mirror_tail_and_next_seq() {
        use agents_store::TimelineStore as _;
        let f = rewind_fixture().await;
        let total = crate::timeline::MAX_MIRROR_ROWS + 500;
        let owned_id = f.agent_id.clone();
        f.core
            .sqlite_blocking(move |sqlite| {
                sqlite
                    .store()
                    .create_timeline(&owned_id, agents_store::TimelineSeed::default())
                    .unwrap();
                let entries: Vec<agents_store::TimelineEntry> = (1..=total)
                    .map(|i| {
                        agents_store::TimelineEntry::with_turn(
                            serde_json::json!({
                                "type": "user_message",
                                "text": format!("row {i}"),
                                "messageId": format!("u{i}"),
                                "clientMessageId": format!("u{i}"),
                            }),
                            "t1",
                            "2026-12-11T10:00:00.000Z",
                        )
                    })
                    .collect();
                sqlite.store().append(&owned_id, &entries).unwrap();
            })
            .await
            .expect("store open");
        // Cut 11 rows from the end.
        let cut_id = format!("u{}", total - 10);
        assert_eq!(f.core.rewind_agent(&f.agent_id, &cut_id).await.unwrap(), 11);
        assert_eq!(
            f.rewind_probe.lock().unwrap().targets,
            vec![(cut_id, format!("row {}", total - 10), Some(total - 11))]
        );
        let remaining = total - 11;
        let mirror = f.core.timeline_snapshot(&f.agent_id).await;
        assert_eq!(mirror.len(), crate::timeline::MAX_MIRROR_ROWS);
        assert_eq!(
            mirror.first().unwrap().seq,
            (remaining - crate::timeline::MAX_MIRROR_ROWS + 1) as u64
        );
        assert_eq!(mirror.last().unwrap().seq, remaining as u64);
        // Counter floored at the retirement seq (total + 1),
        // not regressed to the tail's last seq.
        let next_seq = f
            .core
            .inner
            .projections
            .lock()
            .await
            .get(&f.agent_id)
            .unwrap()
            .next_seq();
        assert_eq!(next_seq, (total + 1) as u64);
        // The next append lands past every retired seq.
        f.core
            .append_timeline_item(
                &f.agent_id,
                TimelineItem::new(
                    None,
                    TimelineKind::UserMessage {
                        message_id: "after".into(),
                        text: "after".into(),
                    },
                ),
            )
            .await;
        let mirror = f.core.timeline_snapshot(&f.agent_id).await;
        assert_eq!(mirror.len(), crate::timeline::MAX_MIRROR_ROWS);
        assert_eq!(mirror.last().unwrap().seq, (total + 2) as u64);
        let rows = f.core.fork_timeline_rows(&f.agent_id).await.unwrap();
        assert_eq!(rows.len(), remaining + 1);
        assert_eq!(rows.last().unwrap().seq, (total + 2) as u64);
    }

    /// Plant a fork journal plus one copied timeline row under
    /// `forked_id`, as a crash mid-fork (or, when a record for
    /// `forked_id` exists, a crash between record insert and
    /// journal delete) would leave them.
    #[cfg(feature = "sqlite")]
    async fn plant_fork_journal(core: &AgentsCore, forked_id: &str, source_id: &str) {
        let (scope, key) = (forked_id.to_string(), source_id.to_string());
        let hash = creation_request_hash(&[FORK_JOURNAL_NAMESPACE, source_id]);
        let now = Utc::now().to_rfc3339();
        let claim = core
            .sqlite_blocking(move |sqlite| {
                sqlite.claim_receipt(FORK_JOURNAL_NAMESPACE, &scope, &key, &hash, None, &now)
            })
            .await
            .expect("store open")
            .unwrap();
        assert!(matches!(claim, agents_store::ReceiptClaim::Claimed(_)));
        core.append_timeline_item(
            forked_id,
            TimelineItem::new(
                None,
                TimelineKind::UserMessage {
                    message_id: "copied".into(),
                    text: "copied row".into(),
                },
            ),
        )
        .await;
    }

    #[cfg(feature = "sqlite")]
    async fn fork_journal_scopes(core: &AgentsCore) -> Vec<String> {
        core.sqlite_blocking(|sqlite| sqlite.list_receipt_namespace(FORK_JOURNAL_NAMESPACE))
            .await
            .expect("store open")
            .unwrap()
            .into_iter()
            .map(|row| row.scope_id)
            .collect()
    }

    #[cfg(feature = "sqlite")]
    async fn stored_timeline_len(core: &AgentsCore, agent_id: &str) -> usize {
        let owned_id = agent_id.to_string();
        core.sqlite_blocking(move |sqlite| sqlite.load_items(&owned_id))
            .await
            .expect("store open")
            .unwrap()
            .len()
    }

    /// A normal fork claims its journal before the provider
    /// fork (hence before the timeline copy) and leaves no
    /// journal behind once the record is inserted.
    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn fork_agent_journals_before_copy_and_clears_after_insert() {
        let f = fork_fixture().await;
        f.core
            .append_timeline_item(
                &f.agent_id,
                TimelineItem::new(
                    None,
                    TimelineKind::UserMessage {
                        message_id: "m1".into(),
                        text: "remember alpha".into(),
                    },
                ),
            )
            .await;
        f.fork_probe.lock().unwrap().home = Some(f.home.clone());

        let forked = f.core.fork_agent(&f.agent_id, None).await.unwrap();

        assert_eq!(
            f.fork_probe.lock().unwrap().journal_scopes_at_call,
            vec![vec![forked.id.clone()]],
            "fork journal was not claimed before the provider fork"
        );
        assert!(
            fork_journal_scopes(&f.core).await.is_empty(),
            "normal fork left a journal behind"
        );
        assert_eq!(
            stored_timeline_len(&f.core, &forked.id).await,
            stored_timeline_len(&f.core, &f.agent_id).await
        );
        assert!(stored_timeline_len(&f.core, &forked.id).await >= 1);
    }

    /// Startup reconciliation, both planted shapes: a journal
    /// with no record loses its orphan timeline and journal; a
    /// journal whose record exists loses only the journal. A
    /// secondary start first must touch neither — journal
    /// without record is also an in-flight fork's shape, and
    /// the primary may still be copying it.
    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn fork_journal_reconcile_orphan_vs_published_primary_only() {
        let f = fixture().await;
        let orphan_id = new_agent_id();
        // Crash mid-copy: journal + copied rows, no record.
        plant_fork_journal(&f.core, &orphan_id, &f.agent_id).await;
        // Crash after insert: journal + rows, record exists.
        plant_fork_journal(&f.core, &f.agent_id, "source-agent").await;
        let published_rows = stored_timeline_len(&f.core, &f.agent_id).await;
        assert!(published_rows >= 1);
        assert_eq!(stored_timeline_len(&f.core, &orphan_id).await, 1);
        let mut planted = vec![orphan_id.clone(), f.agent_id.clone()];
        planted.sort();
        f.core.stop().await.unwrap();

        // Secondary: pure load, no repair of either shape.
        let secondary = AgentsCore::new(CoreConfig::new(f.home.clone()));
        secondary
            .start_with_mode(StartMode::Secondary)
            .await
            .unwrap();
        assert_eq!(fork_journal_scopes(&secondary).await, planted);
        assert_eq!(stored_timeline_len(&secondary, &orphan_id).await, 1);
        assert_eq!(
            stored_timeline_len(&secondary, &f.agent_id).await,
            published_rows
        );
        secondary.stop().await.unwrap();

        // Primary: orphan timeline + journal deleted, published
        // timeline kept and only its journal deleted.
        let primary = AgentsCore::new(CoreConfig::new(f.home.clone()));
        primary.start_with_mode(StartMode::Primary).await.unwrap();
        assert!(fork_journal_scopes(&primary).await.is_empty());
        assert_eq!(stored_timeline_len(&primary, &orphan_id).await, 0);
        assert_eq!(
            stored_timeline_len(&primary, &f.agent_id).await,
            published_rows
        );
        assert!(primary.snapshot(&f.agent_id).is_some());
        assert!(primary.snapshot(&orphan_id).is_none());
        primary.stop().await.unwrap();
    }

    /// Plant a source timeline directly in the store (one
    /// batch append), replacing any existing scope.
    #[cfg(feature = "sqlite")]
    async fn plant_source_entries(
        core: &AgentsCore,
        agent_id: &str,
        entries: Vec<agents_store::TimelineEntry>,
    ) {
        use agents_store::TimelineStore as _;
        let owned_id = agent_id.to_string();
        core.sqlite_blocking(move |sqlite| {
            sqlite
                .store()
                .create_timeline(&owned_id, agents_store::TimelineSeed::default())
                .unwrap();
            sqlite.store().append(&owned_id, &entries).unwrap();
        })
        .await
        .expect("store open");
    }

    /// Fork equivalence over a history spanning multiple
    /// copy chunks: the forked timeline and its mirror match
    /// the source row for row (seqs reassigned in order),
    /// including a provider switch as the last row of a
    /// chunk with the same tool call_id reopening in the
    /// next chunk (segment reset must survive the chunk
    /// boundary, not fold into the pre-switch row), plus
    /// assistant/tool folds already projected in the source.
    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn fork_chunked_copy_equivalence_over_multiple_chunks() {
        let f = fork_fixture().await;
        let entry = |item: serde_json::Value| {
            agents_store::TimelineEntry::with_turn(item, "t1", "2026-12-11T10:00:00.000Z")
        };
        let tool = |call_id: &str, version: u64, status: &str| {
            entry(serde_json::json!({
                "type": "tool_call",
                "callId": call_id,
                "name": "bash",
                "input": { "version": version },
                "status": status,
            }))
        };
        let total = FORK_COPY_CHUNK_ROWS * 2 + 108;
        let mut entries = Vec::new();
        for pos in 1..=total {
            match pos {
                10 => entries.push(tool("call-boundary", 1, "completed")),
                // Last row of chunk 1: the switch; first row
                // of chunk 2 reuses the pre-switch call_id.
                p if p == FORK_COPY_CHUNK_ROWS => entries.push(entry(serde_json::json!({
                    "type": "provider_switch",
                    "fromProvider": "mock-a",
                    "toProvider": "mock-b",
                }))),
                p if p == FORK_COPY_CHUNK_ROWS + 1 => {
                    entries.push(tool("call-boundary", 2, "completed"))
                }
                300 => {
                    entries.push(entry(serde_json::json!({
                        "type": "assistant_message",
                        "messageId": "a-fold",
                        "text": "Hel",
                    })));
                    entries.push(entry(serde_json::json!({
                        "type": "assistant_message",
                        "messageId": "a-fold",
                        "text": "lo",
                    })));
                }
                301 => {
                    entries.push(tool("call-fold", 1, "running"));
                    entries.push(tool("call-fold", 1, "completed"));
                }
                _ => entries.push(entry(serde_json::json!({
                    "type": "user_message",
                    "messageId": format!("u{pos}"),
                    "clientMessageId": format!("u{pos}"),
                    "text": format!("row {pos}"),
                }))),
            }
        }
        plant_source_entries(&f.core, &f.agent_id, entries).await;
        let source = f.core.fork_timeline_rows(&f.agent_id).await.unwrap();
        assert_eq!(
            source.len(),
            total,
            "planted history did not project as expected"
        );

        let forked = f.core.fork_agent(&f.agent_id, None).await.unwrap();

        assert!(f.core.snapshot(&forked.id).is_some());
        assert!(fork_journal_scopes(&f.core).await.is_empty());
        let copied = f.core.fork_timeline_rows(&forked.id).await.unwrap();
        // Row-for-row equivalence with seqs reassigned in
        // copy order (no destination fold merges a row).
        let mut expected = source.clone();
        for (index, row) in expected.iter_mut().enumerate() {
            row.seq = index as u64 + 1;
        }
        assert_eq!(
            serde_json::to_string(&copied).unwrap(),
            serde_json::to_string(&expected).unwrap()
        );
        // The mirror folded the same history.
        let mirror = f.core.timeline_snapshot(&forked.id).await;
        assert_eq!(
            serde_json::to_string(&mirror).unwrap(),
            serde_json::to_string(&copied).unwrap()
        );
        // Boundary rows explicitly: switch ends chunk 1, the
        // reused call_id opens a new row in chunk 2.
        assert!(matches!(
            copied[FORK_COPY_CHUNK_ROWS - 1].kind,
            TimelineKind::ProviderSwitch { .. }
        ));
        assert_eq!(
            copied[FORK_COPY_CHUNK_ROWS].tool_call_id(),
            Some("call-boundary")
        );
        assert_eq!(copied[299].assistant_text(), Some("Hello"));
        assert_eq!(copied[300].tool_call_id(), Some("call-fold"));
    }

    /// A malformed source row in the second chunk fails the
    /// copy mid-flight: chunk 1 already landed under the
    /// journaled fork id, so the fork must discard that
    /// timeline, clear the journal, and publish no record.
    /// Reconciliation afterwards finds nothing to repair.
    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn fork_chunk_failure_mid_copy_discards_and_clears_journal() {
        let f = fork_fixture().await;
        let entry = |item: serde_json::Value| {
            agents_store::TimelineEntry::with_turn(item, "t1", "2026-12-11T10:00:00.000Z")
        };
        let total = FORK_COPY_CHUNK_ROWS + 64;
        let mut entries = Vec::new();
        for pos in 1..=total {
            if pos == FORK_COPY_CHUNK_ROWS + 14 {
                // Known type, malformed field: typed page
                // conversion fails when chunk 2 loads.
                entries.push(entry(serde_json::json!({
                    "type": "user_message",
                    "messageId": "bad-row",
                    "text": 123,
                })));
            } else {
                entries.push(entry(serde_json::json!({
                    "type": "user_message",
                    "messageId": format!("u{pos}"),
                    "clientMessageId": format!("u{pos}"),
                    "text": format!("row {pos}"),
                })));
            }
        }
        plant_source_entries(&f.core, &f.agent_id, entries).await;
        f.fork_probe.lock().unwrap().home = Some(f.home.clone());

        let err = f.core.fork_agent(&f.agent_id, None).await.unwrap_err();
        assert!(!err.to_string().is_empty());

        // The provider fork ran under a claimed journal, so
        // the failure really was mid-copy, after chunk 1.
        let forked_id = f.fork_probe.lock().unwrap().journal_scopes_at_call[0][0].clone();
        assert!(
            f.core.snapshot(&forked_id).is_none(),
            "forked record published"
        );
        assert_eq!(
            stored_timeline_len(&f.core, &forked_id).await,
            0,
            "copied chunk was not discarded"
        );
        assert!(f.core.timeline_snapshot(&forked_id).await.is_empty());
        assert!(
            fork_journal_scopes(&f.core).await.is_empty(),
            "journal not cleared after discard"
        );
        // Startup reconciliation has nothing left to repair.
        f.core.reconcile_fork_journals().await;
        assert!(fork_journal_scopes(&f.core).await.is_empty());
        assert!(f.core.snapshot(&forked_id).is_none());
        assert_eq!(stored_timeline_len(&f.core, &forked_id).await, 0);
        // Source history untouched.
        use agents_store::TimelineStore as _;
        let owned_id = f.agent_id.clone();
        let raw_len = f
            .core
            .sqlite_blocking(move |sqlite| {
                sqlite.store().read_rows(&owned_id).map(|rows| rows.len())
            })
            .await
            .expect("store open")
            .unwrap();
        assert_eq!(raw_len, total);
    }

    /// JSONL fallback fork over multiple chunks: source
    /// pages by cursor, destination folds in place and
    /// batch-writes, and the provider-segment tool identity
    /// reset survives the chunk boundary in both the file
    /// and the mirror.
    #[tokio::test]
    async fn fork_jsonl_fallback_copies_chunked_history() {
        let f = fork_fixture().await;
        #[cfg(feature = "sqlite")]
        {
            *f.core.inner.sqlite_timeline.lock().await = None;
        }
        f.core.inner.projections.lock().await.remove(&f.agent_id);
        let total = FORK_COPY_CHUNK_ROWS + 44;
        let rows: Vec<TimelineItem> = (1..=total)
            .map(|pos| {
                let kind = match pos {
                    10 => TimelineKind::ToolCall {
                        call_id: "call-boundary".into(),
                        name: "bash".into(),
                        input: Some(serde_json::json!({ "version": 1 })),
                        status: Some("completed".into()),
                        error: None,
                    },
                    p if p == FORK_COPY_CHUNK_ROWS => TimelineKind::ProviderSwitch {
                        from_provider: "mock-a".into(),
                        to_provider: "mock-b".into(),
                        from_model: None,
                        to_model: None,
                        from_session_id: None,
                        to_session_id: None,
                        context: None,
                    },
                    p if p == FORK_COPY_CHUNK_ROWS + 1 => TimelineKind::ToolCall {
                        call_id: "call-boundary".into(),
                        name: "bash".into(),
                        input: Some(serde_json::json!({ "version": 2 })),
                        status: Some("completed".into()),
                        error: None,
                    },
                    _ => TimelineKind::UserMessage {
                        message_id: format!("u{pos}"),
                        text: format!("row {pos}"),
                    },
                };
                let mut item = TimelineItem::new(None, kind);
                item.seq = pos as u64;
                item
            })
            .collect();
        f.core
            .inner
            .timelines
            .append_batch(&f.agent_id, &rows)
            .unwrap();

        let forked = f.core.fork_agent(&f.agent_id, None).await.unwrap();

        assert!(f.core.snapshot(&forked.id).is_some());
        let loaded = f.core.inner.timelines.load(&forked.id).unwrap();
        assert_eq!(
            serde_json::to_string(&loaded).unwrap(),
            serde_json::to_string(&rows).unwrap()
        );
        let mirror = f.core.timeline_snapshot(&forked.id).await;
        assert_eq!(
            serde_json::to_string(&mirror).unwrap(),
            serde_json::to_string(&rows).unwrap()
        );
    }

    #[tokio::test]
    async fn dispatching_rows_are_visible_and_refuse_commands() {
        let f = fixture().await;
        f.block.store(true, Ordering::SeqCst);
        // Idle admission dispatches at once in a spawned drain; the
        // batch blocks inside the provider run.
        let admission = f
            .core
            .admit_message(
                &f.agent_id,
                "dispatch me",
                MessageSenderKind::Human,
                Some(ActiveTurnBehavior::Queue),
                Some("d1"),
            )
            .await
            .unwrap();
        assert_eq!(admission.receipt.status, SendMessageStatus::Dispatched);
        let mut snapshot = f.core.queue_snapshot(&f.agent_id).await.unwrap();
        for _ in 0..200 {
            if snapshot.messages.iter().any(|m| m.dispatching) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            snapshot = f.core.queue_snapshot(&f.agent_id).await.unwrap();
        }
        assert_eq!(snapshot.messages.len(), 1, "{snapshot:?}");
        assert!(snapshot.messages[0].dispatching);
        assert!(matches!(
            f.core.withdraw_queued(&f.agent_id, "d1").await,
            Err(AgentsError::QueuedMessageDispatching { .. })
        ));
        assert!(matches!(
            f.core
                .promote_queued(&f.agent_id, "d1", ActiveTurnBehavior::Interrupt)
                .await,
            Err(AgentsError::QueuedMessageDispatching { .. })
        ));
        f.block.store(false, Ordering::SeqCst);
        admission.wait().await.unwrap();
        assert!(f
            .core
            .queue_snapshot(&f.agent_id)
            .await
            .unwrap()
            .messages
            .is_empty());
        f.core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn promote_switch_row_delegates_and_steer_behind_switch_refuses() {
        let f = fixture().await;
        f.block.store(true, Ordering::SeqCst);
        let core = f.core.clone();
        let agent_id = f.agent_id.clone();
        let running = tokio::spawn(async move { core.run_agent(&agent_id, "first").await });
        wait_running(&f).await;
        let switch = f
            .core
            .queue_provider_switch(
                &f.agent_id,
                "mock",
                ProviderSwitchSettings::default(),
                "switch prompt",
                ProviderSwitchBehavior::Queue,
            )
            .await
            .unwrap();
        assert!(switch.queued);
        admit_queued(&f, "behind", "for the target").await;

        // Steering a row behind the divider would deliver it to
        // the current provider; refuse and keep it queued.
        let refused = f
            .core
            .promote_queued(&f.agent_id, "behind", ActiveTurnBehavior::Steer)
            .await;
        assert!(refused
            .unwrap_err()
            .to_string()
            .contains("staged provider switch"));
        f.core.withdraw_queued(&f.agent_id, "behind").await.unwrap();

        // Promoting the switch row (even as steer) delegates to
        // the switch promote: interrupt, then dispatch.
        let receipt = f
            .core
            .promote_queued(&f.agent_id, &switch.message_id, ActiveTurnBehavior::Steer)
            .await
            .unwrap();
        assert_eq!(receipt.behavior, ActiveTurnBehavior::Interrupt);
        assert!(!receipt.queued);
        assert!(f.runs.lock().unwrap().iter().any(|p| p == "switch prompt"));
        running.await.unwrap().unwrap();
        f.core.stop().await.unwrap();
    }
    async fn started_fake_core(home: &std::path::Path) -> AgentsCore {
        let core = AgentsCore::new(CoreConfig::new(home.to_path_buf()));
        core.register_provider(Arc::new(super::idle_collection_tests::FakeClient::new()))
            .await;
        core.start().await.unwrap();
        core
    }

    fn git_repo(dir: &std::path::Path) -> String {
        std::fs::create_dir_all(dir).unwrap();
        let cwd = dir.to_string_lossy().into_owned();
        git_text(&cwd, &["init", "-b", "main"]).unwrap();
        std::fs::write(dir.join("f.txt"), "hi\n").unwrap();
        git_text(&cwd, &["add", "."]).unwrap();
        git_text(
            &cwd,
            &[
                "-c",
                "user.name=t",
                "-c",
                "user.email=t@t",
                "commit",
                "-m",
                "init",
            ],
        )
        .unwrap();
        cwd
    }

    #[test]
    fn git_text_fails_on_truncated_stdout() {
        // A successful git whose stdout exceeds the bounded cap
        // must error, never return the partial text as complete.
        let dir = tempfile::tempdir().unwrap();
        let cwd = git_repo(dir.path());
        std::fs::write(dir.path().join("big"), vec![b'x'; 9 * 1024 * 1024]).unwrap();
        git_text(&cwd, &["add", "big"]).unwrap();
        let err = git_text(&cwd, &["show", ":big"]).unwrap_err();
        assert!(
            err.to_string().contains("stdout truncated"),
            "unexpected: {err}"
        );
    }

    #[tokio::test]
    async fn agent_idempotent_hash_covers_all_create_fields() {
        let home = tempfile::tempdir().unwrap();
        let core = started_fake_core(home.path()).await;
        let cwd = home.path().to_string_lossy().into_owned();
        let base = AgentSessionConfig {
            provider: "mock".into(),
            cwd: cwd.clone(),
            provider_options: Some(HashMap::from([(
                "nested".to_string(),
                serde_json::json!({"b": 1, "a": 2}),
            )])),
            ..Default::default()
        };
        let (first, duplicate) = core
            .create_agent_idempotent(base.clone(), "agent-key")
            .await
            .unwrap();
        assert!(!duplicate);
        // Same payload, nested option keys in another order:
        // canonical hashing makes this a duplicate, not a
        // conflict.
        let mut reordered = base.clone();
        reordered.provider_options = Some(HashMap::from([(
            "nested".to_string(),
            serde_json::json!({"a": 2, "b": 1}),
        )]));
        let (retry, duplicate) = core
            .create_agent_idempotent(reordered, "agent-key")
            .await
            .unwrap();
        assert!(duplicate);
        assert_eq!(retry.id, first.id);
        // Every other create field changed alone conflicts.
        let variants: Vec<AgentSessionConfig> = vec![
            AgentSessionConfig {
                system_prompt: Some("be terse".into()),
                ..base.clone()
            },
            AgentSessionConfig {
                thinking_option_id: Some("high".into()),
                ..base.clone()
            },
            AgentSessionConfig {
                mcp_servers: Some(HashMap::from([(
                    "tools".to_string(),
                    McpServerConfig::Stdio {
                        command: "tools-bin".into(),
                        args: None,
                        env: None,
                        always_load: None,
                    },
                )])),
                ..base.clone()
            },
            AgentSessionConfig {
                internal: Some(true),
                ..base.clone()
            },
            AgentSessionConfig {
                internal: Some(false),
                ..base.clone()
            },
            AgentSessionConfig {
                notify_on_finish: Some(false),
                ..base.clone()
            },
            AgentSessionConfig {
                notify_on_finish: Some(true),
                ..base.clone()
            },
            AgentSessionConfig {
                background: Some(false),
                ..base.clone()
            },
        ];
        for variant in variants {
            let err = core
                .create_agent_idempotent(variant, "agent-key")
                .await
                .unwrap_err();
            assert!(
                matches!(err, AgentsError::MessageIdConflict { .. }),
                "{err}"
            );
        }
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn workspace_idempotent_canonical_metadata_and_cross_core() {
        let home = tempfile::tempdir().unwrap();
        // Secondary core started before the workspace exists:
        // its registry cache is stale when it retries.
        let secondary = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        secondary
            .register_provider(Arc::new(super::idle_collection_tests::FakeClient::new()))
            .await;
        secondary
            .start_with_mode(StartMode::Secondary)
            .await
            .unwrap();
        let core = started_fake_core(home.path()).await;
        let cwd = home.path().to_string_lossy().into_owned();
        let project = core.create_project(&cwd).await.unwrap();
        let metadata = HashMap::from([
            ("b".to_string(), serde_json::json!({"y": 1, "x": 2})),
            ("a".to_string(), serde_json::json!(1)),
        ]);
        let (first, duplicate) = core
            .create_workspace_detailed_idempotent(
                &project.project_id,
                cwd.clone(),
                WorkspaceKind::Directory,
                None,
                metadata,
                Some(true),
                None,
                "ws-key",
            )
            .await
            .unwrap();
        assert!(!duplicate);
        assert_eq!(first.background, Some(true));
        // Cross-core retry, metadata inserted in another order:
        // same workspace, no duplicate row.
        let reordered = HashMap::from([
            ("a".to_string(), serde_json::json!(1)),
            ("b".to_string(), serde_json::json!({"x": 2, "y": 1})),
        ]);
        let (retry, duplicate) = secondary
            .create_workspace_detailed_idempotent(
                &project.project_id,
                cwd.clone(),
                WorkspaceKind::Directory,
                None,
                reordered.clone(),
                Some(true),
                None,
                "ws-key",
            )
            .await
            .unwrap();
        assert!(duplicate);
        assert_eq!(retry.workspace_id, first.workspace_id);
        assert_eq!(core.list_workspaces(true).await.len(), 1);
        // Different background or metadata with the same key
        // conflicts instead of mutating/returning the first.
        for (metadata, background) in [
            (reordered.clone(), Some(false)),
            (HashMap::new(), Some(true)),
        ] {
            let err = secondary
                .create_workspace_detailed_idempotent(
                    &project.project_id,
                    cwd.clone(),
                    WorkspaceKind::Directory,
                    None,
                    metadata,
                    background,
                    None,
                    "ws-key",
                )
                .await
                .unwrap_err();
            assert!(
                matches!(err, AgentsError::MessageIdConflict { .. }),
                "{err}"
            );
        }
        secondary.stop().await.unwrap();
        core.stop().await.unwrap();
    }

    #[test]
    fn worktrees_root_relative_is_home_relative_blank_and_tilde_rejected() {
        let home = std::path::Path::new("/data/home");
        let resolve =
            |root: Option<serde_json::Value>| super::resolve_worktrees_root(home, root.as_ref());
        assert_eq!(resolve(None).unwrap(), home.join("worktrees"));
        assert_eq!(
            resolve(Some(serde_json::Value::Null)).unwrap(),
            home.join("worktrees")
        );
        assert_eq!(
            resolve(Some(serde_json::json!("/abs/wt"))).unwrap(),
            PathBuf::from("/abs/wt")
        );
        // Relative resolves against the core home, never cwd.
        assert_eq!(
            resolve(Some(serde_json::json!("wt"))).unwrap(),
            home.join("wt")
        );
        for bad in ["", "   ", "~", "~/wt"] {
            let err = resolve(Some(serde_json::json!(bad))).unwrap_err();
            assert!(err.to_string().contains("worktrees.root"), "{bad:?}: {err}");
        }
        assert!(resolve(Some(serde_json::json!(42))).is_err());
    }

    #[tokio::test]
    async fn native_worktree_idempotent_cross_core_and_admitted_reuse() {
        let home = tempfile::tempdir().unwrap();
        let repo = git_repo(&home.path().join("repo"));
        let secondary = AgentsCore::new(CoreConfig::new(home.path().join("core-home")));
        secondary
            .register_provider(Arc::new(super::idle_collection_tests::FakeClient::new()))
            .await;
        secondary
            .start_with_mode(StartMode::Secondary)
            .await
            .unwrap();
        let core = started_fake_core(&home.path().join("core-home")).await;
        let project = core.create_project(&repo).await.unwrap();
        let (first, duplicate) = core
            .create_native_worktree_workspace_idempotent(
                &project.project_id,
                &repo,
                "feat-a",
                None,
                "branch-off",
                None,
                Some("parent-ws".to_string()),
                "native-key",
            )
            .await
            .unwrap();
        assert!(!duplicate);
        assert_eq!(first.parent_workspace_id.as_deref(), Some("parent-ws"));
        // Retry from the other core: same workspace, still one
        // worktree for the branch.
        let (retry, duplicate) = secondary
            .create_native_worktree_workspace_idempotent(
                &project.project_id,
                &repo,
                "feat-a",
                None,
                "branch-off",
                None,
                Some("parent-ws".to_string()),
                "native-key",
            )
            .await
            .unwrap();
        assert!(duplicate);
        assert_eq!(retry.workspace_id, first.workspace_id);
        let list = git_text(&repo, &["worktree", "list", "--porcelain"]).unwrap();
        assert_eq!(list.matches("branch refs/heads/feat-a").count(), 1);
        // Same key, different slug: conflict, no second worktree.
        let err = secondary
            .create_native_worktree_workspace_idempotent(
                &project.project_id,
                &repo,
                "feat-b",
                None,
                "branch-off",
                None,
                Some("parent-ws".to_string()),
                "native-key",
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, AgentsError::MessageIdConflict { .. }),
            "{err}"
        );
        assert!(!home.path().join("core-home/worktrees/feat-b").exists());

        // Admitted receipt + worktree already cut (crash between
        // git add and record save): retry adopts that checkout
        // under the assigned id instead of adding a duplicate.
        let hash = creation_request_hash(&[
            "workspace-native-worktree",
            &project.project_id,
            &repo,
            "feat-c",
            "",
            "",
            "branch-off",
            "",
            "",
            "",
        ]);
        let (assigned, existing) = core
            .claim_creation(
                WORKSPACE_CREATE_RECEIPT_NAMESPACE,
                "native-crash",
                &hash,
                &crate::ids::new_workspace_id(),
                "workspaceId",
            )
            .await
            .unwrap();
        assert!(!existing);
        let adopted_path = home.path().join("core-home/worktrees/feat-c");
        git_text(
            &repo,
            &[
                "worktree",
                "add",
                "-b",
                "feat-c",
                adopted_path.to_str().unwrap(),
                "HEAD",
            ],
        )
        .unwrap();
        let (recovered, duplicate) = core
            .create_native_worktree_workspace_idempotent(
                &project.project_id,
                &repo,
                "feat-c",
                None,
                "branch-off",
                None,
                None,
                "native-crash",
            )
            .await
            .unwrap();
        assert!(duplicate);
        assert_eq!(recovered.workspace_id, assigned);
        assert_eq!(recovered.cwd, adopted_path.to_string_lossy());
        let list = git_text(&repo, &["worktree", "list", "--porcelain"]).unwrap();
        assert_eq!(list.matches("branch refs/heads/feat-c").count(), 1);
        secondary.stop().await.unwrap();
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn restore_completes_stamped_agents_after_partial_failure() {
        let home = tempfile::tempdir().unwrap();
        let core = started_fake_core(home.path()).await;
        let cwd = home.path().to_string_lossy().into_owned();
        let project = core.create_project(&cwd).await.unwrap();
        let workspace = core
            .create_workspace(&project.project_id, cwd.clone(), WorkspaceKind::Directory)
            .await
            .unwrap();
        let agent = core
            .create_agent(AgentSessionConfig {
                provider: "mock".into(),
                cwd: cwd.clone(),
                workspace_id: Some(workspace.workspace_id.clone()),
                ..Default::default()
            })
            .await
            .unwrap();
        core.archive_workspace(&workspace.workspace_id)
            .await
            .unwrap();
        assert!(core.snapshot(&agent.id).unwrap().record.is_archived());
        // Simulate a restore that unarchived the workspace
        // record, then failed before the stamped agent.
        let workspace_id = workspace.workspace_id.clone();
        core.workspace_blocking(move |workspaces| workspaces.unarchive_workspace(&workspace_id))
            .await
            .unwrap();
        // Retry must complete the remaining unarchive, not
        // early-return Ok on the active workspace.
        let restored = core
            .restore_workspace(&workspace.workspace_id)
            .await
            .unwrap();
        assert!(!restored.is_archived());
        let record = core.snapshot(&agent.id).unwrap().record;
        assert!(!record.is_archived());
        assert!(label_get(&record.labels, "archived-by-workspace").is_none());
        // Fully restored: another restore is a plain no-op.
        core.restore_workspace(&workspace.workspace_id)
            .await
            .unwrap();
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn archive_worktree_remove_failure_surfaces_and_retry_completes() {
        let home = tempfile::tempdir().unwrap();
        let repo = git_repo(&home.path().join("repo"));
        let core = started_fake_core(&home.path().join("core-home")).await;
        let project = core.create_project(&repo).await.unwrap();
        let workspace = core
            .create_native_worktree_workspace(
                &project.project_id,
                &repo,
                "feat-lock",
                None,
                "branch-off",
            )
            .await
            .unwrap();
        let root = workspace.worktree_root.clone().unwrap();
        // A locked worktree makes `git worktree remove` fail
        // while the checkout stays clean.
        git_text(&repo, &["worktree", "lock", &root]).unwrap();
        let err = core
            .archive_workspace(&workspace.workspace_id)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("removing its worktree"), "{err}");
        // State is honest: archived record, checkout still there.
        let archived = core
            .list_workspaces(true)
            .await
            .into_iter()
            .find(|w| w.workspace_id == workspace.workspace_id)
            .unwrap();
        assert!(archived.is_archived());
        assert!(std::path::Path::new(&root).exists());
        // Retry after unlocking completes the removal.
        git_text(&repo, &["worktree", "unlock", &root]).unwrap();
        core.archive_workspace(&workspace.workspace_id)
            .await
            .unwrap();
        assert!(!std::path::Path::new(&root).exists());
        core.stop().await.unwrap();
    }

    #[test]
    fn workspace_lane_undo_cancels_every_queued_archive() {
        let lane = WorkspaceLane {
            lock: Mutex::new(()),
            state: std::sync::Mutex::new(WorkspaceLaneState::default()),
        };
        // Two archives queue on the lane, then an undo arrives
        // behind both: both are canceled, not just the first.
        let first = lane.arrive();
        lane.archive_arrived(first);
        let second = lane.arrive();
        lane.archive_arrived(second);
        assert!(!lane.cancel_requested(first));
        assert!(!lane.cancel_requested(second));
        let undo = lane.arrive();
        lane.undo_arrived(undo);
        assert!(lane.cancel_requested(first), "first archive canceled");
        assert!(lane.cancel_requested(second), "second archive canceled");
        // An archive arriving after the undo is not canceled:
        // it queues behind the restore and runs normally.
        let third = lane.arrive();
        lane.archive_arrived(third);
        assert!(!lane.cancel_requested(third));
        // Finishing one archive removes only its own seq; the
        // other queued archive keeps its cancel request.
        lane.archive_finished(first);
        assert!(!lane.cancel_requested(first));
        assert!(lane.cancel_requested(second), "second still canceled");
        assert!(!lane.cancel_requested(third));
        lane.archive_finished(second);
        assert!(!lane.cancel_requested(second));
        // A later undo cancels the archive queued before it,
        // and still not one arriving after it.
        let undo = lane.arrive();
        lane.undo_arrived(undo);
        assert!(lane.cancel_requested(third));
        let fourth = lane.arrive();
        lane.archive_arrived(fourth);
        assert!(!lane.cancel_requested(fourth));
        lane.archive_finished(third);
        lane.archive_finished(fourth);
        let state = lane.state.lock().unwrap();
        assert!(state.archive_seqs.is_empty(), "no pending seqs left");
        assert!(state.cancel_archive_seqs.is_empty(), "no cancel seqs left");
    }

    #[tokio::test]
    async fn undo_cancels_second_queued_archive_before_worktree_removal() {
        let home = tempfile::tempdir().unwrap();
        let repo = git_repo(&home.path().join("repo"));
        let core = started_fake_core(&home.path().join("core-home")).await;
        let project = core.create_project(&repo).await.unwrap();
        let workspace = core
            .create_native_worktree_workspace(
                &project.project_id,
                &repo,
                "feat-undo-queue",
                None,
                "branch-off",
            )
            .await
            .unwrap();
        let root = workspace.worktree_root.clone().unwrap();
        // An ignored file in the owned worktree: `git status`
        // stays clean, so only the undo stands between it and
        // worktree removal.
        let exclude = std::path::Path::new(&repo).join(".git/info/exclude");
        let mut excluded = std::fs::read_to_string(&exclude).unwrap();
        excluded.push_str("ignored.txt\n");
        std::fs::write(&exclude, excluded).unwrap();
        std::fs::write(std::path::Path::new(&root).join("ignored.txt"), "keep me\n").unwrap();
        assert!(
            git_text(&root, &["status", "--porcelain"])
                .unwrap()
                .is_empty(),
            "ignored file must not dirty the worktree"
        );
        let agent = core
            .create_agent(AgentSessionConfig {
                provider: "mock".into(),
                cwd: root.clone(),
                workspace_id: Some(workspace.workspace_id.clone()),
                ..Default::default()
            })
            .await
            .unwrap();
        // Hold the lane so both archives and the undo queue in
        // a known arrival order: archive, archive, undo.
        let lane = core.workspace_lane(&workspace.workspace_id).await;
        let guard = lane.lock.lock().await;
        let spawn_archive = |core: AgentsCore, workspace_id: String| {
            tokio::spawn(async move { core.archive_workspace(&workspace_id).await })
        };
        let first = spawn_archive(core.clone(), workspace.workspace_id.clone());
        for _ in 0..400 {
            if lane.state.lock().unwrap().archive_seqs.len() == 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(lane.state.lock().unwrap().archive_seqs.len(), 1);
        let second = spawn_archive(core.clone(), workspace.workspace_id.clone());
        for _ in 0..400 {
            if lane.state.lock().unwrap().archive_seqs.len() == 2 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(lane.state.lock().unwrap().archive_seqs.len(), 2);
        let undo_core = core.clone();
        let undo_id = workspace.workspace_id.clone();
        let undo = tokio::spawn(async move { undo_core.restore_workspace(&undo_id).await });
        for _ in 0..400 {
            if lane.state.lock().unwrap().cancel_archive_seqs.len() == 2 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(
            lane.state.lock().unwrap().cancel_archive_seqs.len(),
            2,
            "undo must cancel both queued archives"
        );
        drop(guard);
        // Both archives report canceled; neither runs the
        // cascade or removes the owned worktree.
        for archive in [first, second] {
            let err = archive.await.unwrap().unwrap_err();
            assert!(
                matches!(err, AgentsError::WorkspaceArchiveCanceled),
                "queued archive must cancel, got: {err}"
            );
        }
        let restored = undo.await.unwrap().unwrap();
        assert!(!restored.is_archived());
        assert!(
            std::path::Path::new(&root).exists(),
            "owned worktree must survive the undo"
        );
        assert_eq!(
            std::fs::read_to_string(std::path::Path::new(&root).join("ignored.txt")).unwrap(),
            "keep me\n",
            "ignored file must survive the undo"
        );
        let record = core.snapshot(&agent.id).unwrap().record;
        assert!(!record.is_archived(), "agent must stay active");
        assert!(label_get(&record.labels, "archived-by-workspace").is_none());
        {
            let state = lane.state.lock().unwrap();
            assert!(state.archive_seqs.is_empty(), "no pending seqs left");
            assert!(state.cancel_archive_seqs.is_empty(), "no cancel seqs left");
        }
        drop(lane);
        core.stop().await.unwrap();
    }

    /// Registry mutators run their flock wait + file IO on
    /// the blocking pool: on a current-thread runtime an
    /// unrelated timer still ticks while an external holder
    /// wedges `projects/registry.lock`. Dropping the first
    /// mutator's future releases the tokio guard while its
    /// blocking operation runs on; the inner std mutex must
    /// still serialize the next mutator (and a read) behind
    /// it, so the labels land in spawn order, not
    /// interleaved or reordered.
    #[cfg(unix)]
    #[tokio::test(flavor = "current_thread")]
    async fn workspace_label_create_waits_on_flock_without_blocking_worker_or_reordering() {
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        let registry = core.inner.workspaces.lock().await.clone();
        let external = agents_fs::file_lock::FileLock::acquire(
            &home.path().join("projects").join("registry.lock"),
            std::time::Duration::from_secs(1),
        )
        .unwrap();
        let first_core = core.clone();
        let first =
            tokio::spawn(async move { first_core.create_workspace_label("first", "red").await });
        // Wait until the blocking closure holds the std mutex
        // (it is in, or about to enter, the flock wait, which
        // the external holder makes unwinnable for now).
        for _ in 0..400 {
            if registry.try_lock().is_err() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!(
            registry.try_lock().is_err(),
            "first create never reached the blocking pool"
        );
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            tokio::time::sleep(std::time::Duration::from_millis(50)),
        )
        .await
        .expect("timer starved by workspace label flock wait");
        assert!(
            !first.is_finished(),
            "first create should wait on the flock"
        );
        // Drop the future: the tokio guard is released, the
        // blocking operation is not cancelled.
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        let second_core = core.clone();
        let second =
            tokio::spawn(async move { second_core.create_workspace_label("second", "blue").await });
        for _ in 0..400 {
            if core.inner.workspaces.try_lock().is_err() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!(
            core.inner.workspaces.try_lock().is_err(),
            "second create never took the tokio guard"
        );
        let read_core = core.clone();
        let read = tokio::spawn(async move { read_core.list_workspace_labels().await });
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            tokio::time::sleep(std::time::Duration::from_millis(50)),
        )
        .await
        .expect("timer starved behind the dropped mutator");
        assert!(
            !second.is_finished(),
            "second create must queue behind the dropped first"
        );
        assert!(!read.is_finished(), "read must queue behind both mutators");
        drop(external);
        let second_label = tokio::time::timeout(std::time::Duration::from_secs(5), second)
            .await
            .expect("second create did not finish after flock release")
            .unwrap()
            .unwrap();
        assert_eq!(second_label.name, "second");
        let listed = tokio::time::timeout(std::time::Duration::from_secs(5), read)
            .await
            .expect("read did not finish after flock release")
            .unwrap();
        let names: Vec<&str> = listed.iter().map(|label| label.name.as_str()).collect();
        assert_eq!(names, ["first", "second"]);
        // Persisted in the same order the mutators applied.
        let on_disk: Vec<WorkspaceLabel> = serde_json::from_str(
            &std::fs::read_to_string(home.path().join("projects").join("workspace-labels.json"))
                .unwrap(),
        )
        .unwrap();
        let disk_names: Vec<&str> = on_disk.iter().map(|label| label.name.as_str()).collect();
        assert_eq!(disk_names, ["first", "second"]);
    }

    /// Agent-registry saves run their per-record flock wait +
    /// persist on the blocking pool: on a current-thread
    /// runtime an unrelated timer still ticks while an
    /// external holder wedges the record's `.lock`. Dropping
    /// the first save's future releases the tokio guard while
    /// its blocking operation runs on; the inner std rwlock
    /// must still serialize the next save (and a read) behind
    /// it, so the metadata lands in spawn order.
    #[cfg(unix)]
    #[tokio::test(flavor = "current_thread")]
    async fn agent_save_waits_on_record_flock_without_blocking_worker_or_reordering() {
        let f = fixture().await;
        let core = f.core.clone();
        let registry = core.inner.registry.clone();
        let record_path = {
            let owned_id = f.agent_id.clone();
            core.registry_read(move |registry| registry.path_for(registry.get(&owned_id).unwrap()))
                .await
        };
        let external = agents_fs::file_lock::FileLock::acquire(
            &agents_fs::file_lock::lock_path_for(&record_path),
            std::time::Duration::from_secs(1),
        )
        .unwrap();
        let metadata = |value: &str| {
            std::collections::HashMap::from([(
                "k".to_string(),
                serde_json::Value::String(value.to_string()),
            )])
        };
        let first_core = core.clone();
        let first_id = f.agent_id.clone();
        let first = tokio::spawn(async move {
            first_core
                .set_agent_metadata(&first_id, metadata("first"))
                .await
        });
        // Wait until the blocking closure holds the std lock
        // (it is in, or about to enter, the flock wait, which
        // the external holder makes unwinnable for now).
        for _ in 0..400 {
            if registry.try_write().is_err() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!(
            registry.try_write().is_err(),
            "first save never reached the blocking pool"
        );
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            tokio::time::sleep(std::time::Duration::from_millis(50)),
        )
        .await
        .expect("timer starved by agent record flock wait");
        assert!(!first.is_finished(), "first save should wait on the flock");
        // Drop the future: the tokio guard is released, the
        // blocking operation is not cancelled.
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        let second_core = core.clone();
        let second_id = f.agent_id.clone();
        let second = tokio::spawn(async move {
            second_core
                .set_agent_metadata(&second_id, metadata("second"))
                .await
        });
        for _ in 0..400 {
            if core.inner.registry_order.try_write().is_err() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!(
            core.inner.registry_order.try_write().is_err(),
            "second save never took the tokio guard"
        );
        let read_core = core.clone();
        let read_id = f.agent_id.clone();
        let read = tokio::spawn(async move {
            read_core
                .registry_read(move |registry| {
                    registry
                        .get(&read_id)
                        .and_then(|r| r.metadata.get("k").cloned())
                })
                .await
        });
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            tokio::time::sleep(std::time::Duration::from_millis(50)),
        )
        .await
        .expect("timer starved behind the dropped save");
        assert!(
            !second.is_finished(),
            "second save must queue behind the dropped first"
        );
        assert!(!read.is_finished(), "read must queue behind both saves");
        drop(external);
        let second_record = tokio::time::timeout(std::time::Duration::from_secs(5), second)
            .await
            .expect("second save did not finish after flock release")
            .unwrap()
            .unwrap();
        assert_eq!(
            second_record.metadata.get("k"),
            Some(&serde_json::Value::String("second".into()))
        );
        let read_value = tokio::time::timeout(std::time::Duration::from_secs(5), read)
            .await
            .expect("read did not finish after flock release")
            .unwrap();
        assert_eq!(
            read_value,
            Some(serde_json::Value::String("second".into())),
            "read observes both saves applied in spawn order"
        );
        // Persisted state matches: the second save landed last.
        let on_disk: AgentRecord =
            serde_json::from_str(&std::fs::read_to_string(&record_path).unwrap()).unwrap();
        assert_eq!(
            on_disk.metadata.get("k"),
            Some(&serde_json::Value::String("second".into()))
        );
        core.stop().await.unwrap();
    }

    /// External-refresh merge runs its full disk rescan on
    /// the blocking pool: a concurrent registry list waits
    /// behind the merge's write guard (so it observes the
    /// externally created record, never a pre-merge list),
    /// while the current-thread timer keeps ticking. The
    /// merge is wedged deterministically by holding the
    /// inner std write lock, standing in for a slow rescan
    /// behind a dropped mutator (see `registry_blocking`).
    // The wedged std write guard is held across awaits on
    // purpose: it stands in for a slow merge rescan.
    #[allow(clippy::await_holding_lock)]
    #[tokio::test(flavor = "current_thread")]
    async fn external_merge_blocks_list_ordering_without_blocking_worker() {
        let f = fixture().await;
        let core = f.core.clone();
        // Another process creates an agent record on disk.
        {
            let mut external = AgentRegistry::new(f._home.path().to_path_buf());
            external.load_from_disk_without_migration().unwrap();
            external
                .insert(AgentRecord::new(
                    "external-agent".into(),
                    "mock".into(),
                    f._home.path().to_string_lossy().into_owned(),
                ))
                .unwrap();
        }
        assert!(core.snapshot("external-agent").is_none());
        let registry = core.inner.registry.clone();
        let wedged = registry.write().unwrap();
        let refresh_core = core.clone();
        let refresh = tokio::spawn(async move {
            refresh_core.refresh_external_state().await;
        });
        // Wait until the merge holds the tokio write guard
        // (its blocking closure is queued on the std lock).
        for _ in 0..400 {
            if core.inner.registry_order.try_write().is_err() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!(
            core.inner.registry_order.try_write().is_err(),
            "merge never took the tokio guard"
        );
        let list_core = core.clone();
        let list = tokio::spawn(async move {
            list_core
                .registry_read(|registry| {
                    registry
                        .list(true, true)
                        .iter()
                        .map(|r| r.id.clone())
                        .collect::<Vec<_>>()
                })
                .await
        });
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            tokio::time::sleep(std::time::Duration::from_millis(50)),
        )
        .await
        .expect("timer starved behind the wedged merge");
        assert!(!refresh.is_finished(), "merge should wait on the std lock");
        assert!(
            !list.is_finished(),
            "list must queue behind the merge, not read pre-merge state"
        );
        drop(wedged);
        tokio::time::timeout(std::time::Duration::from_secs(5), refresh)
            .await
            .expect("merge did not finish after std lock release")
            .unwrap();
        let ids = tokio::time::timeout(std::time::Duration::from_secs(5), list)
            .await
            .expect("list did not finish after merge")
            .unwrap();
        assert!(
            ids.iter().any(|id| id == "external-agent"),
            "list after merge sees the external record: {ids:?}"
        );
        assert!(ids.iter().any(|id| id == &f.agent_id), "{ids:?}");
        core.stop().await.unwrap();
    }

    /// Startup store open/migration runs on the blocking
    /// pool: with the JSONL-migration flock held by another
    /// holder, a current-thread timer still fires while
    /// `start` waits, and once released the migration lands
    /// exactly as before (rows imported, pending marker
    /// cleared, no re-migration on the next ensure).
    #[cfg(feature = "sqlite")]
    #[tokio::test(flavor = "current_thread")]
    async fn start_migration_flock_wait_does_not_block_async_worker() {
        let home = tempfile::tempdir().unwrap();
        let timeline_dir = home.path().join("timeline");
        std::fs::create_dir_all(&timeline_dir).unwrap();
        let mut item = TimelineItem::new(
            Some("t1".into()),
            TimelineKind::UserMessage {
                message_id: "m1".into(),
                text: "do it".into(),
            },
        );
        item.seq = 1;
        std::fs::write(
            timeline_dir.join("agent-7.jsonl"),
            format!("{}\n", serde_json::to_string(&item).unwrap()),
        )
        .unwrap();
        let marker = timeline_dir.join(".migration-pending");
        // Another process mid-first-start holds the flock.
        let held = agents_fs::file_lock::FileLock::acquire(
            &home.path().join(".jsonl-migration.lock"),
            std::time::Duration::from_secs(1),
        )
        .unwrap();
        let core = AgentsCore::new(CoreConfig::new(home.path().to_path_buf()));
        let start_core = core.clone();
        let start =
            tokio::spawn(async move { start_core.start_with_mode(StartMode::Primary).await });
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            tokio::time::sleep(std::time::Duration::from_millis(100)),
        )
        .await
        .expect("timer starved by the migration flock wait");
        assert!(
            !start.is_finished(),
            "start must wait out the held migration flock"
        );
        assert!(
            !marker.exists(),
            "marker is written only after the flock is held"
        );
        drop(held);
        tokio::time::timeout(std::time::Duration::from_secs(10), start)
            .await
            .expect("start did not finish after flock release")
            .unwrap()
            .unwrap();
        assert!(!marker.exists(), "marker cleared after migration");
        core.stop().await.unwrap();
        // Rows imported once; a later ensure migrates nothing.
        let ensured = crate::store::ensure_sqlite_store(home.path()).unwrap();
        assert!(!ensured.created);
        assert!(ensured.migrated.is_empty());
        let timeline = crate::store::SqliteTimeline::from_store(ensured.store);
        assert_eq!(timeline.load_items("agent-7").unwrap().len(), 1);
    }

    /// Async snapshot/list queue behind a wedged registry
    /// save instead of pinning the worker: the std write lock
    /// stands in for the save's flock wait, a current-thread
    /// timer fires while both reads wait, and both then
    /// answer with the record (never missing/empty).
    #[allow(clippy::await_holding_lock)]
    #[tokio::test(flavor = "current_thread")]
    async fn snapshot_async_waits_out_wedged_save_without_blocking_worker() {
        let f = fixture().await;
        let core = f.core.clone();
        let wedged = core.inner.registry.write().unwrap();
        let snap_core = core.clone();
        let snap_id = f.agent_id.clone();
        let snap = tokio::spawn(async move { snap_core.snapshot_async(&snap_id).await });
        let list_core = core.clone();
        let list = tokio::spawn(async move { list_core.list_snapshots_async(true, true).await });
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            tokio::time::sleep(std::time::Duration::from_millis(100)),
        )
        .await
        .expect("timer starved behind the wedged save");
        assert!(!snap.is_finished(), "snapshot must wait out the save");
        assert!(!list.is_finished(), "list must wait out the save");
        drop(wedged);
        let snapshot = tokio::time::timeout(std::time::Duration::from_secs(5), snap)
            .await
            .expect("snapshot did not finish after lock release")
            .unwrap()
            .expect("agent must not read as missing");
        assert_eq!(snapshot.record.id, f.agent_id);
        let agents = tokio::time::timeout(std::time::Duration::from_secs(5), list)
            .await
            .expect("list did not finish after lock release")
            .unwrap();
        assert!(agents.iter().any(|s| s.record.id == f.agent_id));
        core.stop().await.unwrap();
    }
}
