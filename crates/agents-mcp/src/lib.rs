//! MCP server adapter over the `agents-core` tool catalog.
//!
//! Port of `packages/server/src/server/agent/mcp-server.ts`: the TS server
//! registers the agents tool catalog (`tools/paseo-tools.ts`) with the MCP
//! SDK. This crate does the same for the Rust catalog
//! (`agents_core::tools::builtin_tool_catalog`) over stdio JSON-RPC
//! (newline-delimited), implementing the MCP methods a host needs:
//! `initialize`, `tools/list`, `tools/call`, `ping`, plus
//! `notifications/initialized` (no reply),
//! `notifications/cancelled` (aborts the named in-flight or
//! pending request, no reply), and, for a live
//! catalog, server-sent `notifications/tools/list_changed`.
//!
//! The transport is stdio only — no HTTP/SSE in v1, matching the TS
//! server's stdio shape. Tool execution is behind the [`ToolExecutor`]
//! trait so tests can run against a mock executor; the production
//! executor ([`CoreToolExecutor`]) drives `AgentsCore`.

use agents_core::provider::AgentSessionConfig;
use agents_core::schedule::{ScheduleCadence, ScheduleTarget};
use agents_core::tasks::MessageSenderKind;
use agents_core::tools::{builtin_tool_catalog, ToolCatalog};
use agents_core::workspace::WorkspaceKind;
use agents_core::AgentsCore;

pub mod finish_subscriptions;
use async_trait::async_trait;
use serde_json::{json, Value};
use std::sync::Arc;

pub const MCP_SERVER_NAME: &str = "agents-core-mcp";
pub const MCP_SERVER_VERSION: &str = env!("CARGO_PKG_VERSION");

/// MCP protocol versions this server accepts. The client's version is
/// echoed back when known; otherwise the newest supported version is
/// negotiated (MCP negotiation rule).
const SUPPORTED_PROTOCOL_VERSIONS: &[&str] = &["2025-06-18", "2025-03-26", "2024-11-05"];
const LATEST_PROTOCOL_VERSION: &str = "2025-06-18";

/// A tool-call failure. `is_error` results are reported to the MCP
/// client as a normal result with `isError: true` (the tool ran and
/// failed); `unsupported` means the tool name is not in the catalog at all.
#[derive(Debug, Clone)]
pub struct ToolCallError(pub String);

impl std::fmt::Display for ToolCallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for ToolCallError {}

/// Core failures carry their canonical wire code as a
/// `code: message` prefix (`AgentsError::wire_code`, the same
/// taxonomy daemon RPC and CLI report), so MCP clients can
/// branch on the code instead of matching prose. Tool
/// argument/validation errors constructed in this crate stay
/// plain text (they are `-32602` or executor refusals, not
/// core domain failures).
impl From<agents_core::AgentsError> for ToolCallError {
    fn from(error: agents_core::AgentsError) -> Self {
        ToolCallError(format!("{}: {error}", error.wire_code()))
    }
}

/// Serialized byte budget for one local list-tool response
/// (`list_agents` / `list_workspaces` / `schedule_list` /
/// `list_providers`,
/// docs/mcp.md): rows are charged as the core visit builds
/// them (envelope included) and the visit stops at the
/// budget, answering `resource_limit` instead of
/// materializing a listing no MCP frame should carry.
/// 64 MiB matches the daemon outbound frame budget.
pub const MAX_LIST_RESPONSE_BYTES: usize = 64 * 1024 * 1024;

/// Bound a caller-supplied name echoed into an error
/// (unknown tool, cursor field): the frame-sized original
/// is never copied whole into the response.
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

/// Row-by-row builder for the local list tools, charging
/// each projected row's serialized bytes against
/// [`MAX_LIST_RESPONSE_BYTES`] (or a test-injected budget).
struct ListByteBudget {
    rows: Vec<Value>,
    used: usize,
    budget: usize,
    over_budget: bool,
    extra: Option<(String, Value)>,
}

impl ListByteBudget {
    fn new(budget: usize, rows_key: &str) -> Self {
        Self::new_with_extra(budget, rows_key, None)
    }

    /// Envelope extra (`serverId` routed, `self` list_hosts)
    /// charged up front, so rows cannot spend the bytes the
    /// envelope needs.
    fn new_with_extra(budget: usize, rows_key: &str, extra: Option<(String, Value)>) -> Self {
        let mut payload = serde_json::Map::new();
        payload.insert(rows_key.to_string(), Value::Array(Vec::new()));
        if let Some((key, value)) = &extra {
            payload.insert(key.clone(), value.clone());
        }
        let used = agents_core::serialized_len_capped(&Value::Object(payload), budget);
        ListByteBudget {
            rows: Vec::new(),
            used,
            budget,
            over_budget: used > budget,
            extra,
        }
    }

    fn remaining(&self) -> usize {
        self.budget
            .saturating_sub(self.used + usize::from(!self.rows.is_empty()))
    }

    /// Offer one row; `false` stops the visit (the row did
    /// not fit and was dropped, never retained).
    fn push(&mut self, row: Value) -> bool {
        if self.over_budget {
            return false;
        }
        let separator = usize::from(!self.rows.is_empty());
        let remaining = self.budget.saturating_sub(self.used + separator);
        let serialized = agents_core::serialized_len_capped(&row, remaining);
        if serialized > remaining {
            self.over_budget = true;
            return false;
        }
        self.used += separator + serialized;
        self.rows.push(row);
        true
    }

    fn finish(self, tool: &str, rows_key: &str) -> Result<Value, ToolCallError> {
        if self.over_budget {
            return Err(ToolCallError(format!(
                "resource_limit: {tool} response exceeds {} byte budget",
                self.budget
            )));
        }
        let mut payload = serde_json::Map::new();
        payload.insert(rows_key.to_string(), Value::Array(self.rows));
        if let Some((key, value)) = self.extra {
            payload.insert(key, value);
        }
        Ok(Value::Object(payload))
    }
}

/// Executes one catalog tool. Implementations return the JSON result
/// (serialized as the tool's text content plus `structuredContent`).
/// Tool result plus the retained-reply charge covering its
/// allocation, when it came from a routed destination. The
/// server holds the guard until the response line is built,
/// so wrapping cannot run uncharged while fresh replies are
/// admitted against the released budget.
pub struct ToolCallOutput {
    pub value: Value,
    pub retained: Option<agents_host_link::RetainedReplyGuard>,
}

impl ToolCallOutput {
    pub fn plain(value: Value) -> Self {
        Self {
            value,
            retained: None,
        }
    }
}

#[async_trait]
pub trait ToolExecutor: Send + Sync {
    async fn call(&self, name: &str, args: Value) -> Result<Value, ToolCallError>;

    async fn call_retained(
        &self,
        name: &str,
        args: Value,
    ) -> Result<ToolCallOutput, ToolCallError> {
        self.call(name, args).await.map(ToolCallOutput::plain)
    }

    /// Current catalog when the executor owns a live one (the
    /// production executor with config reload enabled): the
    /// server asks before `tools/list` and `tools/call` so a
    /// policy change is reflected without a restart instead of
    /// serving the catalog filtered once at startup. `None`
    /// keeps the server's static catalog. An error fails
    /// closed: no tools are listed or called.
    async fn refresh_catalog(&self) -> Result<Option<ToolCatalog>, ToolCallError> {
        Ok(None)
    }

    /// Whether [`Self::refresh_catalog`] can ever return a
    /// catalog different from the server's static one (or an
    /// error where the static catalog used to serve). Only
    /// then does `initialize` declare
    /// `capabilities.tools.listChanged` and `serve_stdio`
    /// poll for changes to announce with
    /// `notifications/tools/list_changed`; a static executor
    /// declares neither and is never polled. An executor that
    /// overrides `refresh_catalog` with a live catalog must
    /// override this too, or its changes go unannounced.
    /// The refresh is polled and serialized with request
    /// refreshes, so it must stay cheap and bounded (the
    /// production one is a config fingerprint).
    fn catalog_can_change(&self) -> bool {
        false
    }
}

/// Detached `create_agent` initial turns in flight per
/// executor, matching the stdio in-flight request bound: the
/// turn outlives the request that spawned it, so the
/// request's in-flight/byte permits and parse guard (all
/// released when the handler returns) never bounded it and
/// create+prompt churn spawned unbounded hanging turns.
const MAX_DETACHED_INITIAL_TURNS: usize = 32;

/// Live/deferred finish-observer admission for one executor.
///
/// The registration cap ([`finish_subscriptions::MAX_FINISH_SUBSCRIPTIONS`])
/// bounds new watches, but a legacy or hand-written store can
/// already hold more intents than the cap: resume used to spawn
/// an observer for every stored intent, so the byte-capped file
/// alone allowed tens of thousands of polling tasks (each
/// terminal reading reloading the whole store: O(N^2) work).
/// Admission now caps live observers at the same bound and
/// queues the remainder FIFO in memory; a finishing observer
/// promotes the next deferred intent, so excess intent is
/// neither dropped from the store nor observed unboundedly.
/// Deferred entries stay in the durable store until their
/// observer consumes them, so a restart re-queues whatever has
/// not run yet.
#[derive(Default)]
struct FinishObserverState {
    live: std::collections::HashSet<String>,
    deferred: std::collections::VecDeque<finish_subscriptions::FinishSubscription>,
    deferred_ids: std::collections::HashSet<String>,
}

enum FinishAdmission {
    /// Slot available: spawn the observer now.
    Live(finish_subscriptions::FinishSubscription),
    /// At cap: queued behind earlier intents.
    Deferred,
    /// Already live or queued in this executor.
    Duplicate,
}

impl FinishObserverState {
    fn admit(
        &mut self,
        subscription: finish_subscriptions::FinishSubscription,
        cap: usize,
    ) -> FinishAdmission {
        if self.live.contains(&subscription.id) || self.deferred_ids.contains(&subscription.id) {
            return FinishAdmission::Duplicate;
        }
        if self.live.len() < cap {
            self.live.insert(subscription.id.clone());
            FinishAdmission::Live(subscription)
        } else {
            self.deferred_ids.insert(subscription.id.clone());
            self.deferred.push_back(subscription);
            FinishAdmission::Deferred
        }
    }

    /// Take the next deferred intent into a free live slot.
    fn take_next_deferred(
        &mut self,
        cap: usize,
    ) -> Option<finish_subscriptions::FinishSubscription> {
        if self.live.len() >= cap {
            return None;
        }
        let subscription = self.deferred.pop_front()?;
        self.deferred_ids.remove(&subscription.id);
        self.live.insert(subscription.id.clone());
        Some(subscription)
    }

    /// One live observer ended: free its slot and promote the
    /// oldest deferred intent into it, if any.
    fn finish(&mut self, id: &str, cap: usize) -> Option<finish_subscriptions::FinishSubscription> {
        self.live.remove(id);
        self.take_next_deferred(cap)
    }

    fn is_saturated(&self, cap: usize) -> bool {
        self.live.len() >= cap
    }
}

/// Production executor: catalog tools backed by `AgentsCore`.
///
/// Tools that accept `serverId` route to a connected host through the
/// shared [`agents_host_link::HostLinkManager`] (issue #3): omission
/// or this daemon's own id selects local execution, a learned
/// destination id forwards the mapped allowlisted RPC, and an unknown
/// id is an error — never a silent local fallback. MCP stdio is a
/// same-user local-trust surface; the destination still enforces the
/// link principal's grants, and only the single permission the mapped
/// RPC requires is presented as the caller grant.
pub struct CoreToolExecutor {
    core: AgentsCore,
    /// Agent this MCP server was injected for (`--caller-agent`):
    /// agent-scoped `create_agent` stamps it as parent, routed
    /// create/prompt default `notifyAgentId` to it, and
    /// `send_agent_message` is attributed to it. Identity comes
    /// from the injection argv, not from model-supplied args.
    caller_agent_id: Option<String>,
    host_links: std::sync::OnceLock<Arc<agents_host_link::HostLinkManager>>,
    /// This home's server identity, resolved once per process.
    /// The id is write-once per home (peers pin against it), so
    /// repeat resolutions serve from here instead of re-taking
    /// the `server-id` flock on every routed call. Only a
    /// successful resolution is cached: a corrupt/unreadable
    /// identity file errors per call until fixed, and a home
    /// re-init that rotates the file is picked up on process
    /// restart, matching the stable-identity contract.
    self_server_id_cache: tokio::sync::OnceCell<String>,
    /// Finish-observer admission (see [`FinishObserverState`]):
    /// live ids spawn once, excess stored intent queues FIFO
    /// instead of spawning past the cap. Entries leave when the
    /// observer task ends, so a watch whose intent survived
    /// (dispatch consumed elsewhere, removal failed) can respawn.
    finish_observers: Arc<std::sync::Mutex<FinishObserverState>>,
    /// Last resume scan: routed calls resume on every call,
    /// but loading+parsing the whole store each time is
    /// wasted work once observers are started; throttle
    /// scans to one per few seconds (new intents from other
    /// processes are picked up within the window).
    finish_resume_last: std::sync::Mutex<Option<std::time::Instant>>,
    finish_poll_interval: std::time::Duration,
    /// Admission for detached `create_agent` initial turns
    /// (see [`MAX_DETACHED_INITIAL_TURNS`]): one permit plus a
    /// shared-parse-budget charge for the retained prompt,
    /// acquired before the agent is created and held by the
    /// spawned turn until it settles. Past either bound the
    /// create refuses `resource_limit` and creates no agent,
    /// mirroring the daemon `agent.create` admission. Routed
    /// creates need neither: the destination daemon admits
    /// its own initial turn under its long-RPC caps.
    detached_initial_turns: Arc<tokio::sync::Semaphore>,
    detached_parse_budget: Arc<agents_core::parse_budget::ParseBudget>,
    /// Local list-tool byte budget (see
    /// [`MAX_LIST_RESPONSE_BYTES`]); tests inject a small
    /// one to prove the early stop.
    list_byte_budget: usize,
    /// Live `config.json` reload (injected/secondary server):
    /// provider registry + tool policy follow daemon config
    /// patches instead of the startup snapshot. `None` is the
    /// static embedder shape: the caller registered whatever
    /// registry it wanted and policy lives in the catalog.
    live_config: Option<LiveConfigReload>,
}

/// Live-reload state for one injected MCP server. The daemon
/// applies `agents.providers` patches to its own registry
/// without a restart, but the injected MCP server is a
/// separate secondary process: without this it kept serving
/// the startup registry/policy, so a newly added provider was
/// unavailable through MCP, a disabled one still created
/// agents, and `daemon.tools` changes were ignored until the
/// agent session (and its MCP server) restarted.
struct LiveConfigReload {
    /// Provider whose `agentsTools` policy applies
    /// (`--provider`); `None` means global policy only. The
    /// identity is fixed at injection; what reloads is the
    /// config entry it resolves against.
    provider_id: Option<String>,
    state: tokio::sync::RwLock<LiveConfigState>,
    /// Serializes registry applies (session closes) so
    /// two refreshes of one fingerprint apply once; the
    /// fast path never takes it (loop 59 M8).
    apply_lock: tokio::sync::Mutex<()>,
    /// Test gate parked in the apply path after the new
    /// fingerprint is published, before the registry
    /// replace (loop 59 M8).
    #[cfg(test)]
    apply_gate: Option<std::sync::Arc<RefreshApplyGate>>,
}

/// Parks one refresh in its apply tail until released.
#[cfg(test)]
struct RefreshApplyGate {
    entered: std::sync::atomic::AtomicBool,
    released: std::sync::atomic::AtomicBool,
}

#[cfg(test)]
impl RefreshApplyGate {
    fn new() -> std::sync::Arc<Self> {
        std::sync::Arc::new(RefreshApplyGate {
            entered: std::sync::atomic::AtomicBool::new(false),
            released: std::sync::atomic::AtomicBool::new(false),
        })
    }

    async fn wait(&self) {
        self.entered
            .store(true, std::sync::atomic::Ordering::SeqCst);
        while !self.released.load(std::sync::atomic::Ordering::SeqCst) {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }
}

struct LiveConfigState {
    /// Content fingerprint of the `config.json` last applied
    /// (or last deterministically refused). `None` forces a
    /// reload on the next call: initial state, and after a
    /// transient read failure that must be retried.
    fingerprint: Option<u64>,
    /// Fingerprint whose provider registry has been
    /// applied to the core. Lags `fingerprint` while an
    /// apply tail runs off-lock.
    registry_fingerprint: Option<u64>,
    /// Policy resolved from the applied config. Disabled
    /// while `error` is set, so a stale allow never survives
    /// a config that no longer parses.
    policy: agents_core::tools::ToolPolicy,
    /// Fail-closed refusal (unreadable/unparseable config, or
    /// the injected provider no longer known), reported on
    /// every call until the config is fixed. Startup refuses
    /// to serve in these states (exit 2); live reload refuses
    /// per call instead of falling back to the startup
    /// registry/policy.
    error: Option<String>,
}

impl LiveConfigReload {
    fn new(provider_id: Option<String>) -> Self {
        LiveConfigReload {
            provider_id,
            state: tokio::sync::RwLock::new(LiveConfigState {
                fingerprint: None,
                registry_fingerprint: None,
                policy: agents_core::tools::ToolPolicy {
                    enabled: false,
                    ..Default::default()
                },
                error: None,
            }),
            apply_lock: tokio::sync::Mutex::new(()),
            #[cfg(test)]
            apply_gate: None,
        }
    }

    /// Fingerprint `config.json`; on change, reload it,
    /// replace the provider registry, and re-resolve the tool
    /// policy. Serialized on the state lock so concurrent
    /// calls cannot apply an older config over a newer one;
    /// an unchanged fingerprint skips the parse and the
    /// registry rebuild (which would retire every client).
    async fn refresh(
        &self,
        core: &AgentsCore,
    ) -> Result<agents_core::tools::ToolPolicy, ToolCallError> {
        // Loop 59 M8: fingerprint + load run off-lock; the
        // state lock is taken only to check/publish, and
        // the registry apply tail (session closes) runs
        // under a separate apply lock. A call whose
        // fingerprint matches the published one returns
        // immediately even while another refresh's apply
        // tail is still closing sessions.
        // A config rewritten mid-load must not be marked
        // applied under the pre-load fingerprint: re-check
        // after loading and loop until the fingerprint is
        // stable across the load. Bounded so a config under
        // continuous rewrite fails closed for this call and
        // retries on the next instead of spinning.
        for _ in 0..4 {
            let fingerprint = match config_fingerprint(core.home().clone()).await {
                Ok(fingerprint) => fingerprint,
                Err(error) => {
                    let mut state = self.state.write().await;
                    state.fingerprint = None;
                    state.policy.enabled = false;
                    state.error = Some(error.0.clone());
                    return Err(error);
                }
            };
            {
                let state = self.state.read().await;
                if state.fingerprint == Some(fingerprint) {
                    return match &state.error {
                        Some(error) => Err(ToolCallError(error.clone())),
                        None => Ok(state.policy.clone()),
                    };
                }
            }
            let config = match core.load_daemon_config_async().await {
                Ok(config) => config,
                Err(e) => {
                    if config_fingerprint(core.home().clone()).await.ok() != Some(fingerprint) {
                        continue;
                    }
                    // Parse/invalid-config failures are a
                    // property of this exact content: remember
                    // the fingerprint and keep refusing until
                    // it changes. IO failures may be transient
                    // and retry on the next call.
                    let deterministic = matches!(
                        e,
                        agents_core::AgentsError::InvalidConfig(_)
                            | agents_core::AgentsError::Serde(_)
                    );
                    let error = ToolCallError::from(agents_core::AgentsError::InvalidConfig(
                        format!("config load failed, refusing to serve tools: {e}"),
                    ));
                    let mut state = self.state.write().await;
                    state.fingerprint = deterministic.then_some(fingerprint);
                    state.policy.enabled = false;
                    state.error = Some(error.0.clone());
                    eprintln!("agents-mcp: {}", error.0);
                    return Err(error);
                }
            };
            if config_fingerprint(core.home().clone()).await.ok() != Some(fingerprint) {
                continue;
            }
            let registry = agents_providers::registry_with_overrides(&config.agents.providers);
            for diagnostic in registry.diagnostics() {
                eprintln!(
                    "agents-mcp: warning: agents.providers.{}: {}",
                    diagnostic.provider, diagnostic.error
                );
            }
            // Same known-provider rule as startup: registered
            // (incl. diagnostic-only) or an exact
            // `agents.providers` key. A provider removed from
            // config must not silently widen to the global
            // policy its `agentsTools` used to narrow.
            let unknown_provider = self.provider_id.as_deref().filter(|provider| {
                !config.agents.providers.contains_key(*provider)
                    && !registry.listing_ids().iter().any(|id| id == provider)
            });
            let policy = agents_core::tools::ToolPolicy::resolve_daemon(
                &config.daemon,
                self.provider_id
                    .as_deref()
                    .and_then(|id| config.agents.providers.get(id))
                    .and_then(|p| p.agents_tools.as_ref()),
            );
            // Publish under the write lock, double-checked:
            // a concurrent refresh may have published this
            // fingerprint while we loaded.
            let published = {
                let mut state = self.state.write().await;
                if state.fingerprint == Some(fingerprint) {
                    match &state.error {
                        Some(error) => return Err(ToolCallError(error.clone())),
                        None => return Ok(state.policy.clone()),
                    }
                }
                state.fingerprint = Some(fingerprint);
                if let Some(provider) = unknown_provider {
                    let error = ToolCallError::from(agents_core::AgentsError::InvalidConfig(
                        format!(
                            "unknown --provider {provider:?} (not a registered provider or agents.providers config key); refusing to serve with the global tool policy"
                        ),
                    ));
                    state.policy = agents_core::tools::ToolPolicy {
                        enabled: false,
                        ..Default::default()
                    };
                    state.error = Some(error.0.clone());
                    eprintln!("agents-mcp: {}", error.0);
                    Err(error)
                } else {
                    state.policy = policy.clone();
                    state.error = None;
                    Ok(policy)
                }
            };
            // The valid config's providers apply even when
            // tool serving is refused above: a removed/
            // disabled provider's idle sessions are evicted
            // instead of lingering behind the refusal. The
            // apply runs off the state lock, serialized on
            // the apply lock and skipped when a concurrent
            // refresh already applied this fingerprint or a
            // newer publish superseded it.
            {
                let _apply = self.apply_lock.lock().await;
                let needs_apply = {
                    let state = self.state.read().await;
                    state.fingerprint == Some(fingerprint)
                        && state.registry_fingerprint != Some(fingerprint)
                };
                if needs_apply {
                    #[cfg(test)]
                    if let Some(gate) = &self.apply_gate {
                        gate.wait().await;
                    }
                    core.replace_provider_registry(registry).await;
                    let mut state = self.state.write().await;
                    if state.fingerprint == Some(fingerprint) {
                        state.registry_fingerprint = Some(fingerprint);
                    }
                }
            }
            return published;
        }
        let error = ToolCallError::from(agents_core::AgentsError::InvalidConfig(
            "config changed repeatedly while reloading, refusing to serve tools".to_string(),
        ));
        let mut state = self.state.write().await;
        state.fingerprint = None;
        state.policy.enabled = false;
        state.error = Some(error.0.clone());
        Err(error)
    }
}

/// Content fingerprint of `$HOME/config.json` (absent hashes
/// as absent, distinct from an empty file). Content, not
/// stat: a same-length patch inside one mtime tick must
/// still reload. The text is hashed and dropped, never
/// retained — provider entries can carry secrets.
async fn config_fingerprint(home: std::path::PathBuf) -> Result<u64, ToolCallError> {
    use std::hash::{Hash, Hasher};
    let text = tokio::task::spawn_blocking(move || {
        match agents_core::read_to_string_capped(
            &home.join("config.json"),
            agents_core::MAX_STATE_FILE_BYTES,
        ) {
            Ok(text) => Ok(Some(text)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    })
    .await
    .map_err(|e| {
        ToolCallError::from(agents_core::AgentsError::InvalidConfig(format!(
            "config load failed, refusing to serve tools: {e}"
        )))
    })?
    .map_err(|e| {
        ToolCallError::from(agents_core::AgentsError::InvalidConfig(format!(
            "config load failed, refusing to serve tools: {e}"
        )))
    })?;
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    text.hash(&mut hasher);
    Ok(hasher.finish())
}

/// Spawn one admitted live observer. On normal completion the
/// oldest deferred intent is promoted into the freed slot, so
/// an over-cap store drains without waiting for another routed
/// call to re-scan. The guard clears the live mark on panic or
/// abort; the next resume scan then promotes the queue.
fn spawn_finish_observer_task(
    observers: Arc<std::sync::Mutex<FinishObserverState>>,
    core: AgentsCore,
    host_links: Arc<agents_host_link::HostLinkManager>,
    subscription: finish_subscriptions::FinishSubscription,
    poll_interval: std::time::Duration,
) {
    tokio::spawn(async move {
        struct ObserverGuard {
            observers: Arc<std::sync::Mutex<FinishObserverState>>,
            id: String,
            promoted: bool,
        }
        impl Drop for ObserverGuard {
            fn drop(&mut self) {
                if !self.promoted {
                    self.observers
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .live
                        .remove(&self.id);
                }
            }
        }
        let mut guard = ObserverGuard {
            observers: observers.clone(),
            id: subscription.id.clone(),
            promoted: false,
        };
        finish_subscriptions::observe_until_settled(
            core.clone(),
            host_links.clone(),
            subscription,
            poll_interval,
        )
        .await;
        // Claim the freed slot for the next deferred intent
        // atomically with clearing this live mark; the guard
        // must not clear it again afterwards.
        let next = observers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .finish(&guard.id, finish_subscriptions::MAX_FINISH_SUBSCRIPTIONS);
        guard.promoted = true;
        if let Some(next) = next {
            spawn_finish_observer_task(observers, core, host_links, next, poll_interval);
        }
    });
}

impl CoreToolExecutor {
    pub fn new(core: AgentsCore) -> Self {
        CoreToolExecutor {
            core,
            caller_agent_id: None,
            host_links: std::sync::OnceLock::new(),
            self_server_id_cache: tokio::sync::OnceCell::new(),
            finish_observers: Arc::new(std::sync::Mutex::new(FinishObserverState::default())),
            finish_resume_last: std::sync::Mutex::new(None),
            finish_poll_interval: std::time::Duration::from_secs(2),
            detached_initial_turns: Arc::new(tokio::sync::Semaphore::new(
                MAX_DETACHED_INITIAL_TURNS,
            )),
            detached_parse_budget: agents_core::parse_budget::shared_parse_budget(),
            list_byte_budget: MAX_LIST_RESPONSE_BYTES,
            live_config: None,
        }
    }

    /// Follow `config.json` live: before every tool call (and
    /// catalog refresh) the config is fingerprinted, and on
    /// change the provider registry is replaced and the tool
    /// policy re-resolved for `provider_id` (the `--provider`
    /// identity; `None` is global policy only) and enforced
    /// here at the executor, routed calls included. A config
    /// that no longer parses, or a provider that is no
    /// longer known, refuses every call until fixed — the
    /// startup refusal, applied per call.
    pub fn with_live_config_reload(mut self, provider_id: Option<String>) -> Self {
        self.live_config = Some(LiveConfigReload::new(provider_id));
        self
    }

    /// Reload config if it changed; `None` when live reload
    /// is not enabled on this executor.
    async fn refresh_live_config(
        &self,
    ) -> Result<Option<agents_core::tools::ToolPolicy>, ToolCallError> {
        match &self.live_config {
            Some(live) => live.refresh(&self.core).await.map(Some),
            None => Ok(None),
        }
    }

    pub fn with_caller_agent(mut self, caller_agent_id: Option<String>) -> Self {
        self.caller_agent_id = caller_agent_id.filter(|id| !id.trim().is_empty());
        self
    }

    /// Override the local list-tool byte budget (tests
    /// inject a small budget to prove the early stop
    /// without a 64 MiB listing).
    pub fn with_list_byte_budget(mut self, budget: usize) -> Self {
        self.list_byte_budget = budget;
        self
    }

    /// Override the remote finish-observation poll interval (tests).
    pub fn with_finish_poll_interval(mut self, interval: std::time::Duration) -> Self {
        self.finish_poll_interval = interval;
        self
    }

    fn spawn_finish_observer(&self, subscription: finish_subscriptions::FinishSubscription) {
        // Resolve everything fallible before admitting the
        // watch: a failed spawn must leave no live/deferred
        // mark, or resume would skip this intent forever in
        // this process.
        let Ok(host_links) = self.host_links() else {
            return;
        };
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let admission = self
            .finish_observers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .admit(subscription, finish_subscriptions::MAX_FINISH_SUBSCRIPTIONS);
        if let FinishAdmission::Live(subscription) = admission {
            spawn_finish_observer_task(
                self.finish_observers.clone(),
                self.core.clone(),
                host_links,
                subscription,
                self.finish_poll_interval,
            );
        }
        // Deferred: the intent stays in the durable store and
        // in the FIFO queue; a finishing observer promotes it.
        // Duplicate: already live or queued here.
    }

    /// Promote queued intents into free live slots. Normal
    /// observer completion promotes inline (see
    /// [`spawn_finish_observer_task`]); this covers a slot
    /// freed by a panicked/aborted observer, whose guard only
    /// clears the live mark.
    fn promote_deferred_finish_observers(&self) {
        let Ok(host_links) = self.host_links() else {
            return;
        };
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        loop {
            let next = self
                .finish_observers
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take_next_deferred(finish_subscriptions::MAX_FINISH_SUBSCRIPTIONS);
            let Some(subscription) = next else {
                return;
            };
            spawn_finish_observer_task(
                self.finish_observers.clone(),
                self.core.clone(),
                host_links.clone(),
                subscription,
                self.finish_poll_interval,
            );
        }
    }

    /// Restore durable finish-notification watches left by a previous
    /// run. Called on first tool use; each stored intent observes
    /// once until it dispatches and is consumed. A store holding
    /// more than the live cap (legacy/hand-written) resumes up
    /// to the cap and queues the remainder FIFO for promotion
    /// as observers finish — the excess stays in the store,
    /// never dropped and never spawned unboundedly.
    async fn resume_finish_subscriptions(&self) {
        // Warm the server-id cache off-worker: observer spawn
        // reaches host_links() synchronously, and a cold sync
        // identity load there would stall this worker on the
        // flock. Errors surface again at spawn, as before.
        let _ = self.self_server_id().await;
        // Saturated: every live slot is taken and the excess is
        // already queued (or could not spawn anyway), so
        // re-loading and re-parsing an over-cap store on every
        // routed call is pure O(N) waste. The scan timestamp is
        // not advanced, so the first call after a slot frees
        // scans immediately.
        if self
            .finish_observers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_saturated(finish_subscriptions::MAX_FINISH_SUBSCRIPTIONS)
        {
            return;
        }
        {
            let mut last = self
                .finish_resume_last
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if last.is_some_and(|at| at.elapsed() < std::time::Duration::from_secs(5)) {
                return;
            }
            *last = Some(std::time::Instant::now());
        }
        self.promote_deferred_finish_observers();
        if self
            .finish_observers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_saturated(finish_subscriptions::MAX_FINISH_SUBSCRIPTIONS)
        {
            return;
        }
        match finish_subscriptions::load_async(self.core.home().to_path_buf()).await {
            Ok(subscriptions) => {
                let stored = subscriptions.len();
                for subscription in subscriptions {
                    self.spawn_finish_observer(subscription);
                }
                let deferred = self
                    .finish_observers
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .deferred
                    .len();
                if deferred > 0 {
                    eprintln!(
                        "mcp: finish subscriptions over the {} live cap: \
                         {deferred} of {stored} stored intents deferred, \
                         promoted as observers finish",
                        finish_subscriptions::MAX_FINISH_SUBSCRIPTIONS
                    );
                }
            }
            Err(e) => eprintln!("mcp: finish subscriptions not resumed: {e}"),
        }
    }

    /// Register durable finish intent for a remote child and start
    /// observing it. The store commit happens before the caller is
    /// promised a notification.
    async fn register_finish(
        &self,
        caller_agent_id: &str,
        child_agent_id: &str,
        server_id: &str,
    ) -> Result<String, ToolCallError> {
        let subscription = finish_subscriptions::register_async(
            self.core.home().to_path_buf(),
            caller_agent_id.to_string(),
            child_agent_id.to_string(),
            server_id.to_string(),
        )
        .await
        .map_err(ToolCallError)?;
        let id = subscription.id.clone();
        self.spawn_finish_observer(subscription);
        Ok(id)
    }

    /// Register finish intent before a remote prompt is sent
    /// (`accepted: false`) and spawn its guarded observer: the
    /// observer watches immediately, but no terminal reading
    /// counts until acceptance is marked or the child is seen
    /// running. Returns (subscription id, created-by-this-call).
    async fn register_finish_pending(
        &self,
        caller_agent_id: &str,
        child_agent_id: &str,
        server_id: &str,
    ) -> Result<(String, bool), ToolCallError> {
        let (subscription, created) = finish_subscriptions::register_pending_async(
            self.core.home().to_path_buf(),
            caller_agent_id.to_string(),
            child_agent_id.to_string(),
            server_id.to_string(),
        )
        .await
        .map_err(ToolCallError)?;
        let id = subscription.id.clone();
        self.spawn_finish_observer(subscription);
        Ok((id, created))
    }

    /// Resolve this home's server identity, cached after the
    /// first successful resolution (see `self_server_id_cache`).
    /// The first resolution runs the sync flock+read (up to a
    /// 5s flock wait) on the blocking pool so it cannot stall
    /// an async worker; concurrent first callers share one
    /// resolution. Errors are not cached.
    async fn self_server_id(&self) -> Result<String, ToolCallError> {
        self.self_server_id_cache
            .get_or_try_init(|| async {
                let home = self.core.home().clone();
                tokio::task::spawn_blocking(move || agents_core::load_or_create_server_id(&home))
                    .await
                    .map_err(|e| {
                        ToolCallError::from(agents_core::AgentsError::Other(format!(
                            "server-id resolution task failed: {e}"
                        )))
                    })?
                    .map_err(ToolCallError::from)
            })
            .await
            .cloned()
    }

    fn host_links(&self) -> Result<Arc<agents_host_link::HostLinkManager>, ToolCallError> {
        if let Some(links) = self.host_links.get() {
            return Ok(links.clone());
        }
        // Sync callers (finish-observer spawn) reach here with
        // the cache already warmed by the async resolution on
        // the routed/resume paths; the cold branch only runs
        // outside a runtime or before any async resolution,
        // where the one-time sync load matches prior behavior.
        let self_id = match self.self_server_id_cache.get() {
            Some(id) => id.clone(),
            None => {
                let id = agents_core::load_or_create_server_id(self.core.home())
                    .map_err(ToolCallError::from)?;
                let _ = self.self_server_id_cache.set(id.clone());
                id
            }
        };
        let manager = Arc::new(agents_host_link::HostLinkManager::new(
            Arc::new(agents_core::HostRegistry::new(self.core.home())),
            self_id,
        ));
        let _ = self.host_links.set(manager);
        Ok(self.host_links.get().unwrap().clone())
    }

    /// Route one tool call to the host selected by `serverId`.
    /// Returns `None` when the call is local (no id, or own id).
    async fn routed_call(
        &self,
        name: &str,
        args: &mut Value,
    ) -> Option<Result<ToolCallOutput, ToolCallError>> {
        self.resume_finish_subscriptions().await;
        // Small routing ids clone; the large fields
        // (prompt/message/systemPrompt/script/...) move out
        // of `args` into the forwarded params via
        // `Map::remove` in `routed_params_*` instead of
        // cloning beside the retained original. A local
        // call returns `None` before anything is taken, so
        // the local executor still sees the whole args.
        let server_id_owned = arg(args, "serverId")?.to_string();
        let server_id = server_id_owned.as_str();
        match self.self_server_id().await {
            Ok(self_id) if self_id == server_id => {
                // A local call has no remote child to observe:
                // notifyAgentId must not be silently ignored.
                if arg(args, "notifyAgentId").is_some() {
                    return Some(Err(ToolCallError(
                        "'notifyAgentId' requires a remote 'serverId'".to_string(),
                    )));
                }
                return None;
            }
            Ok(_) => {}
            Err(e) => return Some(Err(e)),
        }
        Some(
            async {
                // Durable finish intent: for a remote prompt the
                // child is known up front, so pending registration
                // commits before the prompt is sent and acceptance
                // is marked on acknowledgment; a definitely-unsent
                // prompt withdraws a newly created intent, an
                // ambiguous outcome retains it guarded
                // (docs/connected-hosts.md).
                // Identity is not model-asserted: an explicit
                // notifyAgentId must match the injected caller.
                if let (Some(requested), Some(caller)) =
                    (arg(args, "notifyAgentId"), self.caller_agent_id.as_deref())
                {
                    if requested != caller {
                        return Err(ToolCallError(
                            "notifyAgentId must match the caller agent".to_string(),
                        ));
                    }
                }
                // The caller default applies only to the two
                // tools that accept a finish watch: defaulting
                // it for every routed tool made the check below
                // refuse all other routed calls (list, cancel,
                // schedule, ...) from an agent-scoped MCP server
                // unless the model passed notifyOnFinish:false.
                // An explicit notifyAgentId on those tools is
                // still refused, not ignored.
                let notify_agent_id_owned: Option<String> =
                    if args.get("notifyOnFinish").and_then(|v| v.as_bool()) == Some(false) {
                        None
                    } else if matches!(name, "create_agent" | "send_agent_message") {
                        arg(args, "notifyAgentId")
                            .or(self.caller_agent_id.as_deref())
                            .map(str::to_string)
                    } else {
                        arg(args, "notifyAgentId").map(str::to_string)
                    };
                let notify_agent_id = notify_agent_id_owned.as_deref();
                if notify_agent_id.is_some()
                    && !matches!(name, "create_agent" | "send_agent_message")
                {
                    return Err(ToolCallError(format!(
                        "tool '{name}' does not accept notifyAgentId"
                    )));
                }
                // Local MCP is owner-trusted (tool policy already
                // gated the catalog); caller grants are the full
                // daemon set so plain (non-multiplexing) links are
                // not widened beyond what this caller holds.
                let caller: std::collections::HashSet<String> =
                    agents_host::session_authorization::daemon_permissions()
                        .into_iter()
                        .collect();
                // Producer identity asserted to the destination:
                // the calling agent, or the top-level MCP owner.
                let producer = self
                    .caller_agent_id
                    .as_deref()
                    .map(|id| format!("agent:{id}"))
                    .unwrap_or_else(|| "local".to_string());
                // Routed schedule_update timezone-alone parity
                // with the local executor: retiming needs the
                // existing cron expression, which lives on the
                // destination, so read its schedule list first
                // and construct the cadence the update forwards.
                // Like the local get-then-update, this is not
                // atomic — the destination RPC has no
                // compare-and-swap — so a cadence changed
                // between the two calls is overwritten with the
                // expression just read plus the new timezone.
                // An interval schedule or an unknown id refuses
                // here with the local error, before any update
                // frame is sent.
                let resolved_cadence = match (
                    name,
                    schedule_update_timezone_retime(args),
                ) {
                    ("schedule_update", Some(timezone)) => {
                        let schedule_id = required_arg(args, "scheduleId")?;
                        let list = self
                            .host_links()?
                            .call_by_server_id(
                                server_id,
                                "schedule.list",
                                json!({}),
                                &caller,
                                &producer,
                            )
                            .await
                            .map_err(ToolCallError)?;
                        // `list` carries its retained-reply
                        // charge; it drops (releasing it)
                        // here, before the update call below,
                        // once the cadence is read from it.
                        let cadence = retimed_cadence(&list, schedule_id, timezone)?;
                        drop(list);
                        Some(cadence)
                    }
                    _ => None,
                };
                let (rpc, mut params) =
                    routed_params_with_resolved_cadence(name, args, resolved_cadence)?;
                if name == "send_agent_message" {
                    params["senderKind"] = json!(if self.caller_agent_id.is_some() {
                        "agent"
                    } else {
                        "human"
                    });
                }
                let required = agents_host_link::forwarded_rpc_permission(rpc)
                    .ok_or_else(|| ToolCallError(format!("RPC '{rpc}' is not forwardable")))?;
                let _ = required;
                let mut finish_subscription_id: Option<String> = None;
                let mut finish_created = false;
                if name == "send_agent_message" {
                    if let Some(caller_agent_id) = notify_agent_id {
                        // Pending intent + guarded observer before
                        // the prompt; acceptance is marked only
                        // when the destination acknowledges below.
                        let (id, created) = self
                            .register_finish_pending(
                                caller_agent_id,
                                required_arg(args, "agentId")?,
                                server_id,
                            )
                            .await?;
                        finish_subscription_id = Some(id);
                        finish_created = created;
                    }
                }
                let payload = match self
                    .host_links()?
                    .call_by_server_id(server_id, rpc, params, &caller, &producer)
                    .await
                {
                    Ok(payload) => payload,
                    Err(error) => {
                        let definitely_unsent = error.contains("permission_denied")
                            || error.contains("no connected host")
                            || error.contains("not forwardable")
                            || error.contains("agent not found")
                            || error.contains("AgentNotFound");
                        if definitely_unsent && finish_created {
                            // Withdraw only this call's new intent;
                            // a coalesced earlier watch stays. An
                            // ambiguous outcome keeps the pending
                            // intent under its guarded observer.
                            if let Some(id) = &finish_subscription_id {
                                let _ = finish_subscriptions::remove_async(
                                    self.core.home().to_path_buf(),
                                    id.clone(),
                                )
                                .await;
                            }
                        }
                        return Err(ToolCallError(error));
                    }
                };
                if name == "send_agent_message" {
                    if let Some(id) = &finish_subscription_id {
                        // Prompt accepted: arm the watch and make
                        // sure an observer is live (the pending
                        // spawn may have failed; this retries it).
                        match finish_subscriptions::mark_accepted_async(
                            self.core.home().to_path_buf(),
                            id.clone(),
                        )
                        .await
                        {
                            Ok(Some(subscription)) => {
                                self.spawn_finish_observer(subscription)
                            }
                            Ok(None) => {
                                // Watch was consumed before this
                                // prompt landed (prior turn settled
                                // while the RPC was in flight):
                                // register a fresh accepted watch
                                // so this prompt still notifies.
                                if let Some(caller_agent_id) = notify_agent_id {
                                    match self
                                        .register_finish(
                                            caller_agent_id,
                                            required_arg(args, "agentId")?,
                                            server_id,
                                        )
                                        .await
                                    {
                                        Ok(new_id) => {
                                            finish_subscription_id = Some(new_id)
                                        }
                                        Err(e) => eprintln!(
                                            "mcp: finish subscription re-register failed: {}",
                                            e.0
                                        ),
                                    }
                                }
                            }
                            Err(e) => {
                                eprintln!(
                                    "mcp: finish subscription {id} acceptance not stored: {e}"
                                );
                            }
                        }
                    }
                }
                if name == "create_agent" {
                    if let Some(caller_agent_id) = notify_agent_id {
                        let child_agent_id = payload["agent"]["id"]
                            .as_str()
                            .or_else(|| payload["agentId"].as_str())
                            .unwrap_or_default();
                        if child_agent_id.is_empty() {
                            return Err(ToolCallError(
                                "destination created an agent without an id;                                  finish notification not registered"
                                    .to_string(),
                            ));
                        }
                        // Remote creation and local subscription
                        // persistence are separate commits: a failed
                        // local write reports failure even though the
                        // destination already created the child.
                        finish_subscription_id = Some(
                            self.register_finish(caller_agent_id, child_agent_id, server_id)
                                .await
                                .map_err(|e| {
                                    ToolCallError(format!(
                                        "destination created child {child_agent_id} but                                          finish subscription could not be stored: {}",
                                        e.0
                                    ))
                                })?,
                        );
                    }
                }
                // inspect_agent over agent.list: a destination
                // list without the id is the local
                // agent_not_found, never an empty/fabricated
                // agent row.
                if name == "inspect_agent" {
                    let agent_id = required_arg(args, "agentId")?;
                    let found = payload["agents"].as_array().is_some_and(|agents| {
                        agents.iter().any(|row| row["id"].as_str() == Some(agent_id))
                    });
                    if !found {
                        return Err(ToolCallError::from(
                            agents_core::AgentsError::AgentNotFound(agent_id.to_string()),
                        ));
                    }
                }
                // routed_params already refused non-routed
                // tools, so the enum parse cannot fail here;
                // if it ever does, error instead of passing a
                // raw destination payload through.
                let tool = RoutedTool::from_name(name).ok_or_else(|| {
                    ToolCallError(format!("tool '{name}' does not accept serverId routing"))
                })?;
                // The charge travels with the normalized
                // result (which now moves the payload's
                // allocations) until the server has built
                // the response line.
                let (payload, retained) = payload.into_parts();
                let normalized = normalize_routed_result(
                    tool,
                    payload,
                    server_id,
                    finish_subscription_id.as_deref(),
                    args,
                    self.list_byte_budget,
                )?;
                Ok(ToolCallOutput {
                    value: normalized,
                    retained: Some(retained),
                })
            }
            .await,
        )
    }
}

/// Tools that route by `serverId`. The routed result
/// normalizer matches this enum exhaustively (no wildcard
/// arm): adding a routed tool is a compile error there until
/// its result shape is aligned with the local one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RoutedTool {
    ListAgents,
    InspectAgent,
    ListProviders,
    AgentLogs,
    CreateAgent,
    CancelAgent,
    ArchiveAgent,
    SendAgentMessage,
    SwitchProvider,
    ListAgentQueue,
    WithdrawQueuedMessage,
    PromoteQueuedMessage,
    RewindAgent,
    ForkAgent,
    ListWorkspaces,
    WorkspaceStatus,
    CreateWorkspace,
    RunScript,
    ScheduleList,
    ScheduleCreate,
    SchedulePause,
    ScheduleResume,
    ScheduleDelete,
    ScheduleUpdate,
    RespondToPermission,
}

impl RoutedTool {
    #[cfg(test)]
    const ALL: &[RoutedTool] = &[
        RoutedTool::ListAgents,
        RoutedTool::InspectAgent,
        RoutedTool::ListProviders,
        RoutedTool::AgentLogs,
        RoutedTool::CreateAgent,
        RoutedTool::CancelAgent,
        RoutedTool::ArchiveAgent,
        RoutedTool::SendAgentMessage,
        RoutedTool::SwitchProvider,
        RoutedTool::ListAgentQueue,
        RoutedTool::WithdrawQueuedMessage,
        RoutedTool::PromoteQueuedMessage,
        RoutedTool::RewindAgent,
        RoutedTool::ForkAgent,
        RoutedTool::ListWorkspaces,
        RoutedTool::WorkspaceStatus,
        RoutedTool::CreateWorkspace,
        RoutedTool::RunScript,
        RoutedTool::ScheduleList,
        RoutedTool::ScheduleCreate,
        RoutedTool::SchedulePause,
        RoutedTool::ScheduleResume,
        RoutedTool::ScheduleDelete,
        RoutedTool::ScheduleUpdate,
        RoutedTool::RespondToPermission,
    ];

    fn from_name(name: &str) -> Option<RoutedTool> {
        Some(match name {
            "list_agents" => RoutedTool::ListAgents,
            "inspect_agent" => RoutedTool::InspectAgent,
            "list_providers" => RoutedTool::ListProviders,
            "agent_logs" => RoutedTool::AgentLogs,
            "create_agent" => RoutedTool::CreateAgent,
            "cancel_agent" => RoutedTool::CancelAgent,
            "archive_agent" => RoutedTool::ArchiveAgent,
            "send_agent_message" => RoutedTool::SendAgentMessage,
            "switch_provider" => RoutedTool::SwitchProvider,
            "list_agent_queue" => RoutedTool::ListAgentQueue,
            "withdraw_queued_message" => RoutedTool::WithdrawQueuedMessage,
            "promote_queued_message" => RoutedTool::PromoteQueuedMessage,
            "rewind_agent" => RoutedTool::RewindAgent,
            "fork_agent" => RoutedTool::ForkAgent,
            "list_workspaces" => RoutedTool::ListWorkspaces,
            "workspace_status" => RoutedTool::WorkspaceStatus,
            "create_workspace" => RoutedTool::CreateWorkspace,
            "run_script" => RoutedTool::RunScript,
            "schedule_list" => RoutedTool::ScheduleList,
            "schedule_create" => RoutedTool::ScheduleCreate,
            "schedule_pause" => RoutedTool::SchedulePause,
            "schedule_resume" => RoutedTool::ScheduleResume,
            "schedule_delete" => RoutedTool::ScheduleDelete,
            "schedule_update" => RoutedTool::ScheduleUpdate,
            "respond_to_permission" => RoutedTool::RespondToPermission,
            _ => return None,
        })
    }

    fn name(self) -> &'static str {
        match self {
            RoutedTool::ListAgents => "list_agents",
            RoutedTool::InspectAgent => "inspect_agent",
            RoutedTool::ListProviders => "list_providers",
            RoutedTool::AgentLogs => "agent_logs",
            RoutedTool::CreateAgent => "create_agent",
            RoutedTool::CancelAgent => "cancel_agent",
            RoutedTool::ArchiveAgent => "archive_agent",
            RoutedTool::SendAgentMessage => "send_agent_message",
            RoutedTool::SwitchProvider => "switch_provider",
            RoutedTool::ListAgentQueue => "list_agent_queue",
            RoutedTool::WithdrawQueuedMessage => "withdraw_queued_message",
            RoutedTool::PromoteQueuedMessage => "promote_queued_message",
            RoutedTool::RewindAgent => "rewind_agent",
            RoutedTool::ForkAgent => "fork_agent",
            RoutedTool::ListWorkspaces => "list_workspaces",
            RoutedTool::WorkspaceStatus => "workspace_status",
            RoutedTool::CreateWorkspace => "create_workspace",
            RoutedTool::RunScript => "run_script",
            RoutedTool::ScheduleList => "schedule_list",
            RoutedTool::ScheduleCreate => "schedule_create",
            RoutedTool::SchedulePause => "schedule_pause",
            RoutedTool::ScheduleResume => "schedule_resume",
            RoutedTool::ScheduleDelete => "schedule_delete",
            RoutedTool::ScheduleUpdate => "schedule_update",
            RoutedTool::RespondToPermission => "respond_to_permission",
        }
    }
}

/// Enriched list-row key sets, shared by the local executor
/// and the routed normalizer so both paths answer the same
/// keys (older destinations that omit a field fill null, or
/// the typed default the local wire guarantees). Agent rows
/// are the core `agent_wire_json` projection (daemon
/// `agent.list` / CLI `--json` parity); workspace rows are
/// the redacted workspace record plus the legacy `id` alias
/// of `workspaceId` (the derived `forgeWeb` descriptor field
/// stays daemon-list-only, so a local list never shells out
/// to git per workspace); schedule rows are the redacted
/// schedule record minus run history (`runs` can be large
/// and is not list data) and unknown-field extras.
const AGENT_ROW_KEYS: &[&str] = &[
    "id",
    "provider",
    "cwd",
    "workspaceId",
    "title",
    "labels",
    "metadata",
    "status",
    "createdAt",
    "updatedAt",
    "lastActivityAt",
    "requiresAttention",
    "attentionReason",
    "lastError",
    "lastErrorCode",
    "archivedAt",
    "autoArchive",
    "background",
    "model",
    "modeId",
    "parentAgentId",
    "providerOptions",
    "pendingPermissions",
    "children",
];
const WORKSPACE_ROW_KEYS: &[&str] = &[
    "id",
    "workspaceId",
    "projectId",
    "cwd",
    "kind",
    "displayName",
    "title",
    "branch",
    "worktreeRoot",
    "baseBranch",
    "isAgentsOwnedWorktree",
    "mainRepoRoot",
    "createdAt",
    "updatedAt",
    "archivedAt",
    "labels",
    "metadata",
    "pinnedAt",
    "background",
    "parentWorkspaceId",
];
const SCHEDULE_ROW_KEYS: &[&str] = &[
    "id",
    "name",
    "prompt",
    "cadence",
    "target",
    "status",
    "createdAt",
    "updatedAt",
    "nextRunAt",
    "lastRunAt",
    "pausedAt",
    "expiresAt",
    "maxRuns",
    "totalRuns",
];

fn project_row(row: &Value, keys: &[&str]) -> Value {
    let mut out = serde_json::Map::new();
    for key in keys {
        out.insert(
            (*key).to_string(),
            row.get(*key).cloned().unwrap_or(Value::Null),
        );
    }
    Value::Object(out)
}

fn project_row_owned(mut row: Value, keys: &[&str]) -> Value {
    let mut out = serde_json::Map::new();
    for key in keys {
        let value = match &mut row {
            Value::Object(map) => map.remove(*key).unwrap_or(Value::Null),
            _ => Value::Null,
        };
        out.insert((*key).to_string(), value);
    }
    Value::Object(out)
}

fn agent_row_json_owned(row: Value) -> Value {
    let mut out = project_row_owned(row, AGENT_ROW_KEYS);
    for (key, default) in [
        ("labels", json!({})),
        ("metadata", json!({})),
        ("background", json!(false)),
        ("pendingPermissions", json!(0)),
        ("children", json!(0)),
    ] {
        if out[key].is_null() {
            out[key] = default;
        }
    }
    out
}

fn workspace_row_json_owned(row: Value) -> Value {
    let mut out = project_row_owned(row, WORKSPACE_ROW_KEYS);
    let id = out["workspaceId"]
        .as_str()
        .or_else(|| out["id"].as_str())
        .unwrap_or_default()
        .to_string();
    out["id"] = json!(id);
    out["workspaceId"] = json!(id);
    if out["metadata"].is_null() {
        out["metadata"] = json!({});
    }
    if out["isAgentsOwnedWorktree"].is_null() {
        out["isAgentsOwnedWorktree"] = json!(false);
    }
    out
}

fn schedule_row_json_owned(row: Value) -> Value {
    project_row_owned(row, SCHEDULE_ROW_KEYS)
}

fn provider_row_json_owned(row: Value) -> Value {
    let mut out = project_row_owned(row, PROVIDER_ROW_KEYS);
    if out["available"].is_null() {
        out["available"] = json!(false);
    }
    if out["runnable"].is_null() {
        out["runnable"] = json!(true);
    }
    for key in ["models", "modes"] {
        if !out[key].is_array() {
            out[key] = json!([]);
        }
    }
    out
}

fn workspace_row_json(row: &Value) -> Value {
    let mut out = project_row(row, WORKSPACE_ROW_KEYS);
    // `id` is the legacy alias; either spelling fills both.
    let id = out["workspaceId"]
        .as_str()
        .or_else(|| out["id"].as_str())
        .unwrap_or_default()
        .to_string();
    out["id"] = json!(id);
    out["workspaceId"] = json!(id);
    if out["metadata"].is_null() {
        out["metadata"] = json!({});
    }
    if out["isAgentsOwnedWorktree"].is_null() {
        out["isAgentsOwnedWorktree"] = json!(false);
    }
    out
}

fn schedule_row_json(row: &Value) -> Value {
    project_row(row, SCHEDULE_ROW_KEYS)
}

/// Provider catalog row keys (`provider.list` entry /
/// `list_providers` row), shared by the local executor and
/// the routed normalizer: the local entry serializes with
/// absent optionals skipped, so both paths project to this
/// key set with null/default fills instead of drifting.
const PROVIDER_ROW_KEYS: &[&str] = &[
    "provider",
    "label",
    "description",
    "order",
    "available",
    "runnable",
    "models",
    "modes",
    "defaultModeId",
    "incomplete",
    "error",
    "capabilities",
];

fn provider_row_json(row: &Value) -> Value {
    let mut out = project_row(row, PROVIDER_ROW_KEYS);
    // Typed defaults the local wire guarantees; an older
    // destination omitting them reads as the default, not
    // null (`runnable` absent means runnable, per the
    // catalog entry's additive-field rule).
    if out["available"].is_null() {
        out["available"] = json!(false);
    }
    if out["runnable"].is_null() {
        out["runnable"] = json!(true);
    }
    for key in ["models", "modes"] {
        if !out[key].is_array() {
            out[key] = json!([]);
        }
    }
    out
}

/// Normalized `agent_logs` fetch parameters, shared by the
/// local executor and `serverId` routing (daemon
/// `agent.logs` params): `limit` defaults to the fetch page
/// (200, 1..=1000 — CLI/RPC bound, never clamped),
/// `direction` defaults to `after` with a cursor and `tail`
/// without one (RPC parity), explicit-null cursor subfields
/// are absent (stripped, so the store completes
/// epoch/retirementCount from the current head instead of
/// reading a null epoch as stale).
fn agent_logs_params(args: &Value) -> Result<Value, ToolCallError> {
    let cursor = match args.get("cursor") {
        None | Some(Value::Null) => None,
        Some(Value::Object(obj)) => {
            let mut cursor = serde_json::Map::new();
            for field in ["seq", "epoch", "retirementCount"] {
                if let Some(value) = obj.get(field).filter(|v| !v.is_null()) {
                    cursor.insert(field.to_string(), value.clone());
                }
            }
            Some(Value::Object(cursor))
        }
        Some(_) => return Err(ToolCallError("'cursor' must be an object".to_string())),
    };
    // Defense in depth behind validate_tool_args: an unknown
    // direction must never reach the store, whose fallback
    // arms would reinterpret it as a different page.
    let direction = match args.get("direction") {
        None | Some(Value::Null) if cursor.is_some() => "after",
        None | Some(Value::Null) => "tail",
        Some(Value::String(direction))
            if ["tail", "after", "before"].contains(&direction.as_str()) =>
        {
            // Leak-free &'static str for the three spellings.
            match direction.as_str() {
                "after" => "after",
                "before" => "before",
                _ => "tail",
            }
        }
        Some(_) => {
            return Err(ToolCallError(
                "'direction' must be tail, after, or before".to_string(),
            ))
        }
    };
    let whole_turns = match args.get("wholeTurns") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(value)) => *value,
        Some(_) => return Err(ToolCallError("'wholeTurns' must be a boolean".to_string())),
    };
    let limit =
        opt_u64_arg(args, "limit")?.unwrap_or(agents_core::timeline::DEFAULT_FETCH_PAGE as u64);
    if limit == 0 || limit > agents_core::timeline::MAX_FETCH_PAGE as u64 {
        return Err(ToolCallError(format!(
            "'limit' must be between 1 and {}",
            agents_core::timeline::MAX_FETCH_PAGE
        )));
    }
    let mut params = json!({
        "agentId": required_arg(args, "agentId")?,
        "direction": direction,
        "limit": limit,
        "wholeTurns": whole_turns,
    });
    if let Some(cursor) = cursor {
        params["cursor"] = cursor;
    }
    // Projected child fetch parity (loop 59 unit 7): the
    // local executor passes it to the scoped core fetch, the
    // routed path to daemon `agent.logs` (the host-link
    // hello advertises the capability).
    match args.get("subagentId") {
        None | Some(Value::Null) => {}
        Some(Value::String(id)) if !id.is_empty() && id.len() <= 256 => {
            params["subagentId"] = json!(id);
        }
        Some(_) => {
            return Err(ToolCallError(
                "'subagentId' must be a non-empty string of at most 256 bytes".to_string(),
            ))
        }
    }
    Ok(params)
}

/// `agent_logs` result key set: the daemon `agent.logs`
/// payload, projected identically local and routed (the
/// JSONL fallback and older destinations omit
/// `epoch`/`retirementCount`, which fill null; transport
/// keys such as `requestId` never leak).
const AGENT_LOGS_KEYS: &[&str] = &[
    "agentId",
    "subagentId",
    "items",
    "rows",
    "retirements",
    "epoch",
    "direction",
    "reset",
    "staleCursor",
    "gap",
    "window",
    "hasOlder",
    "hasNewer",
    "startSeq",
    "endSeq",
    "retirementCount",
];

fn agent_logs_result_owned(agent_id: &str, page: Value) -> Value {
    let page_agent = page["agentId"].as_str().map(str::to_string);
    let mut out = project_row_owned(page, AGENT_LOGS_KEYS);
    out["agentId"] = json!(page_agent.as_deref().unwrap_or(agent_id));
    for key in ["items", "rows", "retirements"] {
        if !out[key].is_array() {
            out[key] = json!([]);
        }
    }
    for key in ["reset", "staleCursor", "gap", "hasOlder", "hasNewer"] {
        if !out[key].is_boolean() {
            out[key] = json!(false);
        }
    }
    out
}

fn agent_logs_result(agent_id: &str, page: &Value) -> Value {
    let mut out = project_row(page, AGENT_LOGS_KEYS);
    out["agentId"] = json!(page["agentId"].as_str().unwrap_or(agent_id));
    for key in ["items", "rows", "retirements"] {
        if !out[key].is_array() {
            out[key] = json!([]);
        }
    }
    for key in ["reset", "staleCursor", "gap", "hasOlder", "hasNewer"] {
        if !out[key].is_boolean() {
            out[key] = json!(false);
        }
    }
    out
}

/// Routed list rows under the same serialized byte budget
/// as the local list tools. The projected size is estimated
/// before projecting (skeleton with null/default fills plus
/// each present field's serialized length), so a destination
/// answering millions of sparse `{}` rows — small on the
/// wire, ~24 keys each after projection — refuses
/// `resource_limit` instead of allocating the expansion and
/// only then hitting the stdio wrap cap. The estimate is an
/// upper bound for present fields; `push` re-checks the
/// exact projected row.
fn routed_list_result(
    mut payload: Value,
    rows_key: &str,
    keys: &[&str],
    project_owned: &dyn Fn(Value) -> Value,
    tool: &str,
    server_id: &str,
    budget: usize,
) -> Result<Value, ToolCallError> {
    let mut rows = ListByteBudget::new_with_extra(
        budget,
        rows_key,
        Some(("serverId".to_string(), json!(server_id))),
    );
    let skeleton = agents_core::serialized_len_capped(&project_owned(json!({})), budget);
    let items = match &mut payload {
        Value::Object(map) => match map.remove(rows_key) {
            Some(Value::Array(items)) => items,
            _ => Vec::new(),
        },
        _ => Vec::new(),
    };
    {
        for row in items {
            let remaining = rows.remaining();
            let mut estimate = skeleton;
            for key in keys {
                if let Some(value) = row.get(*key).filter(|v| !v.is_null()) {
                    estimate = estimate.saturating_add(
                        agents_core::serialized_len_capped(value, remaining).saturating_sub(4),
                    );
                    if estimate > remaining {
                        break;
                    }
                }
            }
            if estimate > remaining {
                rows.over_budget = true;
                break;
            }
            if !rows.push(project_owned(row)) {
                break;
            }
        }
    }
    rows.finish(tool, rows_key)
}

/// Normalize a destination payload to the local tool result
/// shape plus `serverId` — the same key set the local
/// executor returns, with `serverId` added (and
/// `finishSubscriptionId` on create/send when a finish watch
/// was registered). Transport keys (`requestId`) and
/// daemon-only fields never leak; list rows are projected to
/// the local row keys. Exhaustive over [`RoutedTool`]: no
/// wildcard arm, so a new routed tool cannot silently pass
/// its raw payload through.
fn normalize_routed_result(
    tool: RoutedTool,
    mut payload: Value,
    server_id: &str,
    finish_subscription_id: Option<&str>,
    args: &Value,
    list_budget: usize,
) -> Result<Value, ToolCallError> {
    let text = |value: &Value| value.as_str().unwrap_or_default().to_string();
    let agent_id = || {
        let from_payload = payload["agent"]["id"]
            .as_str()
            .or_else(|| payload["agentId"].as_str())
            .unwrap_or_default();
        if from_payload.is_empty() {
            arg(args, "agentId").unwrap_or_default().to_string()
        } else {
            from_payload.to_string()
        }
    };
    // Routed caps the local path already enforces, checked
    // on the borrowed payload before projection clones it:
    // non-wholeTurns agent_logs pages over budget refuse
    // (wholeTurns keeps its never-split exemption), and an
    // oversize queue snapshot invalidates instead of cloning
    // every message (the destination's own invalidated flag
    // is not trusted to have fired).
    if tool == RoutedTool::AgentLogs
        && args.get("wholeTurns").and_then(Value::as_bool) != Some(true)
        && agents_core::serialized_len_capped(&payload, list_budget) > list_budget
    {
        return Err(ToolCallError(format!(
            "resource_limit: agent_logs response exceeds {list_budget} byte budget; retry with a smaller limit"
        )));
    }
    if tool == RoutedTool::ListAgentQueue {
        let cap = list_budget.min(MAX_QUEUE_SNAPSHOT_BYTES);
        if agents_core::serialized_len_capped(&payload["messages"], cap) > cap {
            let cursor = payload["cursor"]
                .as_str()
                .filter(|c| c.len() <= 4096)
                .unwrap_or_default();
            return Ok(json!({
                "agentId": agent_id(),
                "held": payload["held"].as_bool().unwrap_or(false),
                "messages": [],
                "cursor": cursor,
                "unchanged": false,
                "invalidated": true,
                "serverId": server_id,
            }));
        }
    }
    fn obj(pairs: Vec<(&str, Value)>) -> Value {
        let mut map = serde_json::Map::new();
        for (k, v) in pairs {
            map.insert(k.to_string(), v);
        }
        Value::Object(map)
    }
    fn str_or_null(value: Value) -> Value {
        if value.is_string() {
            value
        } else {
            Value::Null
        }
    }
    fn take(payload: &mut Value, key: &str) -> Value {
        match payload {
            Value::Object(map) => map.remove(key).unwrap_or(Value::Null),
            _ => Value::Null,
        }
    }
    let out = match tool {
        RoutedTool::ListAgents => {
            return routed_list_result(
                payload,
                "agents",
                AGENT_ROW_KEYS,
                &agent_row_json_owned,
                "list_agents",
                server_id,
                list_budget,
            )
        }
        // inspect_agent routes over agent.list (there is no
        // single-agent read RPC): the row for the requested
        // id, projected like a list_agents row. routed_call
        // refuses agent_not_found before normalizing when
        // the destination list has no such row, so the
        // fallback here is unreachable in production.
        RoutedTool::InspectAgent => {
            let want = arg(args, "agentId").map(str::to_string);
            let agents = match &mut payload {
                Value::Object(map) => match map.remove("agents") {
                    Some(Value::Array(items)) => items,
                    _ => Vec::new(),
                },
                _ => Vec::new(),
            };
            let row = agents
                .into_iter()
                .find(|row| row["id"].as_str() == want.as_deref())
                .map(agent_row_json_owned)
                .unwrap_or_else(|| agent_row_json_owned(json!({})));
            let mut out = serde_json::Map::new();
            out.insert("agent".to_string(), row);
            out.insert("serverId".to_string(), json!(server_id));
            Value::Object(out)
        }
        RoutedTool::ListProviders => {
            return routed_list_result(
                payload,
                "providers",
                PROVIDER_ROW_KEYS,
                &provider_row_json_owned,
                "list_providers",
                server_id,
                list_budget,
            )
        }
        RoutedTool::AgentLogs => {
            let aid = agent_id();
            let mut out = agent_logs_result_owned(&aid, payload);
            out["serverId"] = json!(server_id);
            out
        }
        RoutedTool::CreateAgent => {
            let mut out = json!({
                "agentId": agent_id(),
                "provider": payload["agent"]["provider"]
                    .as_str()
                    .or_else(|| arg(args, "provider"))
                    .unwrap_or_default(),
                "cwd": payload["agent"]["cwd"]
                    .as_str()
                    .or_else(|| arg(args, "cwd"))
                    .unwrap_or_default(),
                "serverId": server_id,
            });
            if let Some(id) = finish_subscription_id {
                out["finishSubscriptionId"] = json!(id);
            }
            out
        }
        RoutedTool::CancelAgent => json!({
            "agentId": agent_id(),
            "interrupted": payload["interrupted"].as_bool().unwrap_or(false),
            "serverId": server_id,
        }),
        RoutedTool::ArchiveAgent => json!({
            "agentId": agent_id(),
            "archived": true,
            "serverId": server_id,
        }),
        RoutedTool::SendAgentMessage => {
            let aid = agent_id();
            let guidance = payload["guidance"].as_str().map(str::to_string);
            let mut out = obj(vec![
                ("agentId", json!(aid)),
                ("sent", json!(true)),
                ("messageId", str_or_null(take(&mut payload, "messageId"))),
                ("status", str_or_null(take(&mut payload, "status"))),
                ("behavior", str_or_null(take(&mut payload, "behavior"))),
                ("guidance", json!(guidance)),
                ("serverId", json!(server_id)),
            ]);
            if let Some(id) = finish_subscription_id {
                out["finishSubscriptionId"] = json!(id);
            }
            out
        }
        RoutedTool::SwitchProvider => {
            let aid = agent_id();
            let accepted = payload["accepted"].as_bool().unwrap_or(false);
            let queued = payload["queued"].as_bool().unwrap_or(false);
            let message_id = text(&payload["messageId"]);
            let provider = payload["provider"]
                .as_str()
                .or_else(|| arg(args, "provider"))
                .unwrap_or_default()
                .to_string();
            let canceled = payload["canceled"].as_bool().unwrap_or(false);
            obj(vec![
                ("agentId", json!(aid)),
                ("accepted", json!(accepted)),
                ("queued", json!(queued)),
                ("messageId", json!(message_id)),
                ("provider", json!(provider)),
                ("finalText", str_or_null(take(&mut payload, "finalText"))),
                ("error", str_or_null(take(&mut payload, "error"))),
                ("code", str_or_null(take(&mut payload, "code"))),
                ("canceled", json!(canceled)),
                ("serverId", json!(server_id)),
            ])
        }
        RoutedTool::ListAgentQueue => {
            let aid = agent_id();
            let held = payload["held"].as_bool().unwrap_or(false);
            let unchanged = payload["unchanged"].as_bool().unwrap_or(false);
            let invalidated = payload["invalidated"].as_bool().unwrap_or(false);
            let messages = match take(&mut payload, "messages") {
                Value::Array(items) => Value::Array(items),
                _ => json!([]),
            };
            obj(vec![
                ("agentId", json!(aid)),
                ("held", json!(held)),
                ("messages", messages),
                ("cursor", str_or_null(take(&mut payload, "cursor"))),
                ("unchanged", json!(unchanged)),
                ("invalidated", json!(invalidated)),
                ("serverId", json!(server_id)),
            ])
        }
        RoutedTool::WithdrawQueuedMessage => {
            let aid = agent_id();
            let message_id = payload["messageId"]
                .as_str()
                .or_else(|| arg(args, "messageId"))
                .unwrap_or_default()
                .to_string();
            obj(vec![
                ("agentId", json!(aid)),
                ("messageId", json!(message_id)),
                ("withdrawn", json!(true)),
                ("message", take(&mut payload, "message")),
                ("serverId", json!(server_id)),
            ])
        }
        RoutedTool::PromoteQueuedMessage => {
            let aid = agent_id();
            let accepted = payload["accepted"].as_bool().unwrap_or(false);
            let queued = payload["queued"].as_bool().unwrap_or(false);
            let canceled = payload["canceled"].as_bool().unwrap_or(false);
            let message_id = payload["messageId"]
                .as_str()
                .or_else(|| arg(args, "messageId"))
                .unwrap_or_default()
                .to_string();
            obj(vec![
                ("agentId", json!(aid)),
                ("accepted", json!(accepted)),
                ("messageId", json!(message_id)),
                ("behavior", str_or_null(take(&mut payload, "behavior"))),
                ("queued", json!(queued)),
                ("status", str_or_null(take(&mut payload, "status"))),
                ("finalText", str_or_null(take(&mut payload, "finalText"))),
                ("error", str_or_null(take(&mut payload, "error"))),
                ("code", str_or_null(take(&mut payload, "code"))),
                ("canceled", json!(canceled)),
                ("serverId", json!(server_id)),
            ])
        }
        RoutedTool::RewindAgent => json!({
            "agentId": agent_id(),
            "retired": payload["retired"].as_u64().unwrap_or(0),
            "serverId": server_id,
        }),
        RoutedTool::ForkAgent => {
            let aid = agent_id();
            let source = payload["sourceAgentId"]
                .as_str()
                .or_else(|| arg(args, "agentId"))
                .unwrap_or_default()
                .to_string();
            obj(vec![
                ("agentId", json!(aid)),
                ("sourceAgentId", json!(source)),
                ("agent", take(&mut payload, "agent")),
                ("serverId", json!(server_id)),
            ])
        }
        RoutedTool::ListWorkspaces => {
            return routed_list_result(
                payload,
                "workspaces",
                WORKSPACE_ROW_KEYS,
                &workspace_row_json_owned,
                "list_workspaces",
                server_id,
                list_budget,
            )
        }
        RoutedTool::WorkspaceStatus => {
            let mut out = match take(&mut payload, "status") {
                Value::Object(mut status) => {
                    status.remove("requestId");
                    Value::Object(status)
                }
                _ => json!({}),
            };
            out["serverId"] = json!(server_id);
            out
        }
        RoutedTool::CreateWorkspace => {
            let workspace_id = payload["workspace"]["workspaceId"]
                .as_str()
                .or_else(|| payload["workspace"]["id"].as_str())
                .or_else(|| payload["workspaceId"].as_str())
                .unwrap_or_default()
                .to_string();
            let mut workspace = take(&mut payload, "workspace");
            obj(vec![
                ("workspaceId", json!(workspace_id)),
                (
                    "background",
                    match take(&mut workspace, "background") {
                        v @ Value::Bool(_) => v,
                        _ => Value::Null,
                    },
                ),
                (
                    "parentWorkspaceId",
                    str_or_null(take(&mut workspace, "parentWorkspaceId")),
                ),
                ("serverId", json!(server_id)),
            ])
        }
        RoutedTool::RunScript => {
            let script = payload["script"]
                .as_str()
                .or_else(|| arg(args, "script"))
                .unwrap_or_default()
                .to_string();
            let command = payload["command"].as_str().unwrap_or_default().to_string();
            let success = payload["success"].as_bool().unwrap_or(false);
            obj(vec![
                ("script", json!(script)),
                ("command", json!(command)),
                (
                    "exitCode",
                    match take(&mut payload, "exitCode") {
                        v @ Value::Number(_) => v,
                        _ => Value::Null,
                    },
                ),
                ("success", json!(success)),
                (
                    "stdout",
                    match take(&mut payload, "stdout") {
                        v @ Value::String(_) => v,
                        _ => json!(""),
                    },
                ),
                (
                    "stderr",
                    match take(&mut payload, "stderr") {
                        v @ Value::String(_) => v,
                        _ => json!(""),
                    },
                ),
                ("serverId", json!(server_id)),
            ])
        }
        RoutedTool::ScheduleList => {
            return routed_list_result(
                payload,
                "schedules",
                SCHEDULE_ROW_KEYS,
                &schedule_row_json_owned,
                "schedule_list",
                server_id,
                list_budget,
            )
        }
        RoutedTool::ScheduleCreate => {
            let schedule_id = payload["schedule"]["id"]
                .as_str()
                .or_else(|| payload["scheduleId"].as_str())
                .unwrap_or_default()
                .to_string();
            obj(vec![
                ("scheduleId", json!(schedule_id)),
                ("schedule", take(&mut payload, "schedule")),
                ("serverId", json!(server_id)),
            ])
        }
        RoutedTool::SchedulePause | RoutedTool::ScheduleResume | RoutedTool::ScheduleUpdate => {
            obj(vec![
                ("schedule", take(&mut payload, "schedule")),
                ("serverId", json!(server_id)),
            ])
        }
        RoutedTool::ScheduleDelete => json!({
            "scheduleId": payload["scheduleId"]
                .as_str()
                .or_else(|| arg(args, "scheduleId"))
                .unwrap_or_default(),
            "serverId": server_id,
        }),
        RoutedTool::RespondToPermission => {
            let aid = agent_id();
            let request_id = payload["permissionRequestId"]
                .as_str()
                .or_else(|| arg(args, "requestId"))
                .unwrap_or_default()
                .to_string();
            let follow_up = take(&mut payload, "followUp");
            obj(vec![
                ("agentId", json!(aid)),
                ("requestId", json!(request_id)),
                (
                    "followUp",
                    if follow_up.is_string() {
                        follow_up
                    } else {
                        Value::Null
                    },
                ),
                ("serverId", json!(server_id)),
            ])
        }
    };
    // Single-object routed results carrying a destination
    // subtree (fork agent, workspace status, schedule
    // record, inspected row) get the same serialized cap
    // instead of only the stdio wrap cap after cloning.
    if !matches!(
        tool,
        RoutedTool::ListAgents
            | RoutedTool::ListProviders
            | RoutedTool::ListWorkspaces
            | RoutedTool::ScheduleList
            | RoutedTool::AgentLogs
    ) && agents_core::serialized_len_capped(&out, list_budget) > list_budget
    {
        return Err(ToolCallError(format!(
            "resource_limit: {} response exceeds {list_budget} byte budget",
            tool.name()
        )));
    }
    Ok(out)
}

/// `schedule_update` timezone-alone retime: the timezone to
/// apply when neither `cron` nor `everyMs` accompanies it.
/// `None` for every other shape (a cadence present, or no
/// timezone), which maps in one round-trip.
fn schedule_update_timezone_retime(args: &Value) -> Option<&str> {
    let present = |field: &str| matches!(args.get(field), Some(v) if !v.is_null());
    if present("cron") || present("everyMs") {
        return None;
    }
    arg(args, "timezone")
}

/// Cadence for a timezone-alone retime, from the destination's
/// `schedule.list` payload: the schedule's existing cron
/// expression under the new timezone. Mirrors the local
/// executor's errors — unknown id is `schedule_not_found`, an
/// interval schedule refuses — so routed and local
/// `schedule_update` answer the same way.
fn retimed_cadence(
    list: &Value,
    schedule_id: &str,
    timezone: &str,
) -> Result<Value, ToolCallError> {
    let row = list["schedules"]
        .as_array()
        .and_then(|rows| {
            rows.iter()
                .find(|row| row["id"].as_str() == Some(schedule_id))
        })
        .ok_or_else(|| {
            ToolCallError::from(agents_core::AgentsError::ScheduleNotFound(
                schedule_id.to_string(),
            ))
        })?;
    let cadence: ScheduleCadence =
        serde_json::from_value(row["cadence"].clone()).map_err(|_| {
            ToolCallError(format!(
                "destination schedule '{schedule_id}' has a malformed cadence"
            ))
        })?;
    match cadence {
        ScheduleCadence::Cron { expression, .. } => {
            let retimed = ScheduleCadence::Cron {
                expression,
                timezone: Some(timezone.to_string()),
            };
            retimed
                .validate_admission()
                .map_err(|e| ToolCallError(e.to_string()))?;
            Ok(serde_json::to_value(&retimed).unwrap_or(Value::Null))
        }
        ScheduleCadence::Every { .. } => Err(ToolCallError(
            "'timezone' only applies to a cron schedule".to_string(),
        )),
    }
}

/// Tool -> (forwarded RPC, params) for `serverId` routing.
/// Only tools whose semantics fit one request/response
/// round-trip route today; anything else is an explicit error.
/// Production mapping goes through
/// [`routed_params_with_resolved_cadence`] (routed_call may
/// resolve a cadence first); this one-shot form is the test
/// surface for the pure mapping.
#[cfg(test)]
fn routed_params(name: &str, args: &Value) -> Result<(&'static str, Value), ToolCallError> {
    let mut owned = args.clone();
    routed_params_with_resolved_cadence(name, &mut owned, None)
}

/// Move one large string field out of the tool args into
/// the forwarded params (`Map::remove`): the allocation
/// travels instead of cloning beside the retained
/// original. Only a string value moves — a wrong-typed
/// field stays put and reads as absent, exactly as
/// [`arg`] treated it. Callers validate borrowed first
/// (required/shape/caps), so a refusal never consumes a
/// field the error path might still name.
fn take_large_arg(args: &mut Value, field: &str) -> Option<Value> {
    if !matches!(args.get(field), Some(Value::String(_))) {
        return None;
    }
    args.as_object_mut()?.remove(field)
}

/// [`routed_params`] with a cadence the caller resolved from
/// the destination first (routed `schedule_update`
/// timezone-alone retime, see `retimed_cadence`): the pure
/// mapping cannot fetch, so without a resolved cadence that
/// shape stays an explicit error here rather than silently
/// dropping the timezone.
fn routed_params_with_resolved_cadence(
    name: &str,
    args: &mut Value,
    resolved_cadence: Option<Value>,
) -> Result<(&'static str, Value), ToolCallError> {
    Ok(match name {
        "list_agents" => (
            "agent.list",
            json!({
                "includeArchived": args.get("includeArchived").and_then(|v| v.as_bool()).unwrap_or(false),
                "includeBackground": args.get("includeBackground").and_then(|v| v.as_bool()).unwrap_or(false),
            }),
        ),
        // No single-agent read RPC exists to forward:
        // inspect_agent reads the destination agent.list
        // (archived/background included, matching the local
        // snapshot lookup) and picks the requested row;
        // routed_call turns a missing row into
        // agent_not_found. Same workspace.read grant as
        // list_agents.
        "inspect_agent" => {
            required_arg(args, "agentId")?;
            (
                "agent.list",
                json!({ "includeArchived": true, "includeBackground": true }),
            )
        }
        // Remote provider catalog forwards provider.list
        // (daemon.read at the destination, host-link
        // allowlisted on that grant); providerId narrows to
        // one catalog, omission lists all.
        "list_providers" => {
            let mut params = json!({});
            if let Some(provider_id) = arg(args, "providerId") {
                params["providerId"] = json!(provider_id);
            }
            ("provider.list", params)
        }
        // Remote logs forward agent.logs (workspace.read at
        // the destination, already host-link allowlisted).
        "agent_logs" => ("agent.logs", agent_logs_params(args)?),
        "create_agent" => {
            // Validators borrowed first: required fields and
            // the option/server shapes refuse before any
            // large field moves out of `args`.
            required_arg(args, "provider")?;
            required_arg(args, "cwd")?;
            // featureValues fold under providerOptions
            // (explicit options win), matching schedule runs.
            // Both maps move out of args and extend in place;
            // mcpServers validates borrowed, then moves
            // verbatim into the forwarded params.
            let mut options = take_object_arg(args, "featureValues")?.unwrap_or_default();
            if let Some(explicit) = take_object_arg(args, "providerOptions")? {
                options.extend(explicit);
            }
            let mcp_servers = match args.get("mcpServers").filter(|v| !v.is_null()) {
                Some(_) => {
                    mcp_servers_arg(args)?;
                    args.as_object_mut().and_then(|o| o.remove("mcpServers"))
                }
                None => None,
            };
            let mut params = json!({
                "provider": required_arg(args, "provider")?,
                "cwd": required_arg(args, "cwd")?,
            });
            for field in [
                "modeId",
                "model",
                "thinkingOptionId",
                "idempotencyKey",
                "workspaceId",
            ] {
                if let Some(value) = arg(args, field) {
                    params[field] = json!(value);
                }
            }
            for field in ["title", "systemPrompt", "prompt"] {
                if let Some(value) = take_large_arg(args, field) {
                    params[field] = value;
                }
            }
            if let Some(background) = args.get("background").and_then(|v| v.as_bool()) {
                params["background"] = json!(background);
            }
            if let Some(auto_archive) = args.get("autoArchive").and_then(|v| v.as_bool()) {
                params["autoArchive"] = json!(auto_archive);
            }
            // The destination stamps the finish-notification
            // opt-out from the creation payload (daemon
            // `agent.create` `notifyOnFinish`, local
            // `create_agent` parity); dropping it here made a
            // routed `notifyOnFinish: false` notify anyway.
            if let Some(notify) = args.get("notifyOnFinish").and_then(|v| v.as_bool()) {
                params["notifyOnFinish"] = json!(notify);
            }
            if !options.is_empty() {
                params["providerOptions"] = Value::Object(options);
            }
            if let Some(servers) = mcp_servers {
                params["mcpServers"] = servers;
            }
            ("agent.create", params)
        }
        "cancel_agent" => (
            "agent.stop",
            json!({ "agentId": required_arg(args, "agentId")? }),
        ),
        "archive_agent" => (
            "agent.archive",
            json!({ "agentId": required_arg(args, "agentId")? }),
        ),
        // Remote prompt forwards agent.prompt, which
        // acknowledges acceptance at once instead of blocking
        // on agent.run until the turn settles (link timeout,
        // unknown outcome). With `notifyAgentId`, durable
        // finish-notification intent is registered before
        // the prompt and observed on this daemon.
        "send_agent_message" => {
            required_arg(args, "agentId")?;
            required_arg(args, "message")?;
            let mut params = json!({
                "agentId": required_arg(args, "agentId")?,
            });
            params["prompt"] = take_large_arg(args, "message").unwrap_or(Value::Null);
            for field in ["activeTurnBehavior", "messageId"] {
                if let Some(value) = arg(args, field) {
                    params[field] = json!(value);
                }
            }
            // The persistent opt-out reaches the destination
            // (daemon `agent.prompt` `notifyOnFinish`, local
            // `send_agent_message` parity): skipping only the
            // local finish watch here made a routed
            // `notifyOnFinish: false` notify again on the next
            // prompt that omitted it.
            if let Some(notify) = args.get("notifyOnFinish").and_then(|v| v.as_bool()) {
                params["notifyOnFinish"] = json!(notify);
            }
            ("agent.prompt", params)
        }
        // Remote switch forwards agent.provider.switch; the
        // destination answers with the admission receipt.
        "switch_provider" => {
            // Validate behavior/prompt locally so a steer or
            // empty prompt fails before any frame is sent.
            switch_behavior(args)?;
            let prompt_field = if arg(args, "prompt").is_some_and(|v| !v.trim().is_empty()) {
                "prompt"
            } else if arg(args, "message").is_some_and(|v| !v.trim().is_empty()) {
                "message"
            } else {
                return Err(ToolCallError(
                    "'prompt' is required and must be non-empty".to_string(),
                ));
            };
            required_arg(args, "agentId")?;
            required_arg(args, "provider")?;
            let mut params = json!({
                "agentId": required_arg(args, "agentId")?,
                "provider": required_arg(args, "provider")?,
            });
            params["prompt"] = take_large_arg(args, prompt_field).unwrap_or(Value::Null);
            for field in ["model", "modeId", "thinkingOptionId", "activeTurnBehavior"] {
                if let Some(value) = arg(args, field) {
                    params[field] = json!(value);
                }
            }
            ("agent.provider.switch", params)
        }
        // Remote queue track forwards agent.queue.* (list is
        // workspace.read at the destination, withdraw/promote
        // workspace.write; the host-link allowlist decides).
        "list_agent_queue" => {
            let mut params = json!({ "agentId": required_arg(args, "agentId")? });
            if let Some(cursor) = arg(args, "sinceCursor") {
                params["sinceCursor"] = json!(cursor);
            }
            ("agent.queue.list", params)
        }
        "withdraw_queued_message" => (
            "agent.queue.withdraw",
            json!({
                "agentId": required_arg(args, "agentId")?,
                "messageId": required_arg(args, "messageId")?,
            }),
        ),
        "promote_queued_message" => {
            let behavior = promote_behavior(args)?;
            (
                "agent.queue.promote",
                json!({
                    "agentId": required_arg(args, "agentId")?,
                    "messageId": required_arg(args, "messageId")?,
                    "activeTurnBehavior": behavior.as_str(),
                }),
            )
        }
        // Remote rewind forwards agent.timeline.rewind;
        // the destination answers {agentId, retired}.
        "rewind_agent" => (
            "agent.timeline.rewind",
            json!({
                "agentId": required_arg(args, "agentId")?,
                "messageId": required_arg(args, "messageId")?,
            }),
        ),
        "fork_agent" => {
            let mut params = json!({
                "agentId": required_arg(args, "agentId")?,
            });
            if let Some(title) = take_large_arg(args, "title") {
                params["title"] = title;
            }
            ("agent.fork", params)
        }
        "list_workspaces" => (
            "workspace.list",
            json!({
                "includeArchived": args
                    .get("includeArchived")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false),
                "includeBackground": args
                    .get("includeBackground")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false)
            }),
        ),
        // workspaceId names a destination workspace record
        // (the destination resolves its cwd); cwd names a
        // destination directory directly. Exactly one, the
        // schema/validator one-of — forwarding both would
        // let the destination's workspaceId precedence
        // silently ignore the cwd the caller also named.
        "workspace_status" => {
            let params =
                match (arg(args, "workspaceId"), arg(args, "cwd")) {
                    (Some(workspace_id), None) => json!({ "workspaceId": workspace_id }),
                    (None, Some(cwd)) => json!({ "cwd": cwd }),
                    _ => return Err(ToolCallError(
                        "tool 'workspace_status' requires exactly one of 'workspaceId' or 'cwd'"
                            .to_string(),
                    )),
                };
            ("workspace.git.status", params)
        }
        "create_workspace" => {
            // projectId is destination-local; omission lets the
            // destination open the project rooted at cwd.
            let mut params = json!({ "cwd": required_arg(args, "cwd")? });
            for field in [
                "projectId",
                "kind",
                "idempotencyKey",
                "worktreeSlug",
                "refName",
                "action",
            ] {
                if let Some(value) = arg(args, field) {
                    params[field] = json!(if field == "kind" && value == "local_checkout" {
                        "localCheckout"
                    } else {
                        value
                    });
                }
            }
            if let Some(background) = args.get("background").and_then(|v| v.as_bool()) {
                params["background"] = json!(background);
            }
            ("workspace.create", params)
        }
        // Remote script forwards workspace.script.run
        // (workspace.write at the destination, already
        // host-link allowlisted; the workspaceId names a
        // destination workspace).
        "run_script" => {
            required_arg(args, "workspaceId")?;
            required_arg(args, "script")?;
            let mut params = json!({
                "workspaceId": required_arg(args, "workspaceId")?,
            });
            params["script"] = take_large_arg(args, "script").unwrap_or(Value::Null);
            ("workspace.script.run", params)
        }
        // Remote schedules forward schedule.* (automation.manage
        // at the host-link allowlist, caller and link alike).
        "schedule_list" => ("schedule.list", json!({})),
        "schedule_create" => {
            let cadence = schedule_cadence_arg(args)?
                .ok_or_else(|| ToolCallError("'cron' or 'everyMs' is required".to_string()))?;
            required_arg(args, "prompt")?;
            let target = schedule_target_arg(args)?;
            // Blank optional strings refuse here, before any
            // frame is sent (the destination core refuses them
            // too; validate_tool_args already did for the
            // catalog path).
            agents_core::schedule::validate_schedule_name(arg(args, "name"))
                .map_err(|e| ToolCallError(e.to_string()))?;
            let max_runs = opt_u32_arg(args, "maxRuns")?;
            let mut params = json!({
                "cadence": serde_json::to_value(&cadence).unwrap_or(Value::Null),
                "target": serde_json::to_value(target).unwrap_or(Value::Null),
            });
            params["prompt"] = take_large_arg(args, "prompt").unwrap_or(Value::Null);
            if let Some(name) = arg(args, "name") {
                params["name"] = json!(name);
            }
            if let Some(max_runs) = max_runs {
                params["maxRuns"] = json!(max_runs);
            }
            ("schedule.create", params)
        }
        "schedule_pause" => (
            "schedule.pause",
            json!({ "scheduleId": required_arg(args, "scheduleId")? }),
        ),
        "schedule_resume" => (
            "schedule.resume",
            json!({ "scheduleId": required_arg(args, "scheduleId")? }),
        ),
        "schedule_delete" => (
            "schedule.delete",
            json!({ "scheduleId": required_arg(args, "scheduleId")? }),
        ),
        "schedule_update" => {
            let mut params = json!({
                "scheduleId": required_arg(args, "scheduleId")?,
            });
            agents_core::schedule::validate_schedule_name(arg(args, "name"))
                .map_err(|e| ToolCallError(e.to_string()))?;
            // name/maxRuns null clears (forwarded); prompt
            // null is absent like every other optional.
            for field in ["name", "maxRuns"] {
                if let Some(value) = args.get(field) {
                    params[field] = value.clone();
                }
            }
            let cadence = schedule_cadence_arg(args)?;
            if let Some(prompt) = take_large_arg(args, "prompt") {
                params["prompt"] = prompt;
            }
            match cadence {
                Some(cadence) => {
                    params["cadence"] = serde_json::to_value(&cadence).unwrap_or(Value::Null);
                }
                None if arg(args, "timezone").is_some() => {
                    // Retiming by timezone alone: routed_call
                    // resolved the destination's existing cron
                    // expression into `resolved_cadence` before
                    // mapping (local parity). Without one, this
                    // pure mapping refuses instead of dropping
                    // the timezone.
                    match resolved_cadence {
                        Some(cadence) => params["cadence"] = cadence,
                        None => {
                            return Err(ToolCallError(
                                "routed schedule_update with 'timezone' also requires 'cron'"
                                    .to_string(),
                            ));
                        }
                    }
                }
                None => {}
            }
            ("schedule.update", params)
        }
        // Remote permission response forwards
        // agent.permission.respond (workspace.write at the
        // destination, already host-link allowlisted). The
        // tool's `requestId` is the destination's
        // `permissionRequestId`; behavior/selectedActionId/
        // message fold into its `response` object, validated
        // locally (shared with the local executor) so an
        // allow+message or unknown behavior fails before any
        // frame is sent instead of being dropped downstream.
        "respond_to_permission" => {
            let response = match permission_response(args)? {
                agents_core::AgentPermissionResponse::Allow {
                    selected_action_id, ..
                } => {
                    let mut response = json!({ "behavior": "allow" });
                    if let Some(id) = selected_action_id {
                        response["selectedActionId"] = json!(id);
                    }
                    response
                }
                agents_core::AgentPermissionResponse::Deny {
                    selected_action_id,
                    message,
                    ..
                } => {
                    let mut response = json!({ "behavior": "deny" });
                    if let Some(id) = selected_action_id {
                        response["selectedActionId"] = json!(id);
                    }
                    if let Some(message) = message {
                        response["message"] = json!(message);
                    }
                    response
                }
            };
            (
                "agent.permission.respond",
                json!({
                    "agentId": required_arg(args, "agentId")?,
                    "permissionRequestId": required_arg(args, "requestId")?,
                    "response": response,
                }),
            )
        }
        _ => {
            return Err(ToolCallError(format!(
                "tool '{name}' does not accept serverId routing"
            )))
        }
    })
}

/// Permission response from tool arguments, shared by the
/// local executor and `serverId` routing so both reject the
/// same values: `behavior` is required (omission is never
/// consent), `message` is deny-only, and `selectedActionId`
/// rides either side. `updatedInput`/`interrupt` are not
/// tool arguments and are never constructed here.
fn permission_response(
    args: &Value,
) -> Result<agents_core::AgentPermissionResponse, ToolCallError> {
    match required_arg(args, "behavior")? {
        "allow" => {
            if matches!(args.get("message"), Some(v) if !v.is_null()) {
                return Err(ToolCallError(
                    "tool 'respond_to_permission' argument 'message' requires behavior 'deny'"
                        .to_string(),
                ));
            }
            Ok(agents_core::AgentPermissionResponse::Allow {
                selected_action_id: arg(args, "selectedActionId").map(str::to_string),
                updated_input: None,
            })
        }
        "deny" => Ok(agents_core::AgentPermissionResponse::Deny {
            selected_action_id: arg(args, "selectedActionId").map(str::to_string),
            message: arg(args, "message").map(str::to_string),
            interrupt: None,
        }),
        other => Err(ToolCallError(format!(
            "behavior must be 'allow' or 'deny', got '{other}'"
        ))),
    }
}

/// Map the wire `activeTurnBehavior` for a provider switch, shared
/// by the local executor and `serverId` routing so both reject the
/// same values: absent/`direct` inserts behind current-provider
/// items, `queue` appends, `interrupt` admits direct then promotes,
/// `steer` is invalid (a switch cannot enter a running turn).
fn switch_behavior(
    args: &Value,
) -> Result<(agents_core::ProviderSwitchBehavior, bool), ToolCallError> {
    match args.get("activeTurnBehavior") {
        None | Some(Value::Null) => Ok((agents_core::ProviderSwitchBehavior::Direct, false)),
        Some(Value::String(v)) => match v.as_str() {
            "direct" => Ok((agents_core::ProviderSwitchBehavior::Direct, false)),
            "queue" => Ok((agents_core::ProviderSwitchBehavior::Queue, false)),
            "interrupt" => Ok((agents_core::ProviderSwitchBehavior::Direct, true)),
            _ => Err(ToolCallError(
                "activeTurnBehavior must be 'queue', 'direct' or 'interrupt' ('steer' cannot switch provider)"
                    .to_string(),
            )),
        },
        Some(_) => Err(ToolCallError(
            "activeTurnBehavior must be 'queue', 'direct' or 'interrupt' ('steer' cannot switch provider)"
                .to_string(),
        )),
    }
}

/// Map the wire `activeTurnBehavior` for a queue promote, shared
/// by the local executor and `serverId` routing: absent/`steer`
/// enters the running turn, `interrupt` cuts it; anything else is
/// refused before any frame is sent.
fn promote_behavior(args: &Value) -> Result<agents_core::ActiveTurnBehavior, ToolCallError> {
    match args.get("activeTurnBehavior") {
        None | Some(Value::Null) => Ok(agents_core::ActiveTurnBehavior::Steer),
        Some(Value::String(v)) => match v.as_str() {
            "steer" => Ok(agents_core::ActiveTurnBehavior::Steer),
            "interrupt" => Ok(agents_core::ActiveTurnBehavior::Interrupt),
            _ => Err(ToolCallError(
                "activeTurnBehavior must be 'steer' or 'interrupt'".to_string(),
            )),
        },
        Some(_) => Err(ToolCallError(
            "activeTurnBehavior must be 'steer' or 'interrupt'".to_string(),
        )),
    }
}

/// One queue-track row as MCP JSON (same shape as the daemon's
/// `agent.queue.list` rows; `hasReceipt` stays core-internal).
fn queued_message_json(message: &agents_core::QueuedMessage) -> Value {
    let mut row = json!({
        "messageId": message.message_id,
        "text": &*message.text,
        "sender": message.sender.as_str(),
        "behavior": message.behavior.as_str(),
        "seq": message.seq,
        "dispatching": message.dispatching,
    });
    if let Some(switch) = &message.provider_switch {
        row["providerSwitch"] = serde_json::to_value(switch).unwrap_or(Value::Null);
    }
    row
}

/// Largest queue snapshot payload sent whole, mirroring the
/// daemon's `MAX_QUEUE_SNAPSHOT_BYTES` (`agent.queue.list` and
/// queue fan-out): admission caps a queue at 32 MiB serialized,
/// so only a grandfathered restored queue can pass 48 MiB. The
/// local tool answers the same invalidation as the routed path
/// instead of cloning and serializing the whole oversize queue
/// into one MCP response.
const MAX_QUEUE_SNAPSHOT_BYTES: usize = 48 * 1024 * 1024;

/// Upper bound on a queue snapshot payload's serialized length,
/// from the core's cached row bytes plus the payload envelope
/// (the daemon's estimate, plus the `invalidated` key the MCP
/// shape always carries). The bound check never serializes the
/// snapshot to measure it; cached row bytes include the
/// core-internal `hasReceipt` field the wire row omits, so this
/// overestimates slightly (the safe side).
fn queue_payload_estimate(cached_bytes: usize, agent_id: &str, cursor: &str) -> usize {
    // `{"agentId":..,"held":false,"messages":[],"cursor":..,"unchanged":false,"invalidated":false}`
    // with the id/cursor JSON-escaped; `held: true` and
    // `invalidated: true` are each one byte shorter, so
    // `false` bounds them.
    let envelope = "{\"agentId\":,\"held\":false,\"messages\":[],\"cursor\":,\"unchanged\":false,\"invalidated\":false}"
        .len()
        .saturating_add(
            serde_json::to_string(agent_id)
                .map(|s| s.len())
                .unwrap_or(usize::MAX / 2),
        )
        .saturating_add(
            serde_json::to_string(cursor)
                .map(|s| s.len())
                .unwrap_or(usize::MAX / 2),
        );
    cached_bytes.saturating_add(envelope)
}

/// Whether the queue a descriptor describes is past
/// [`MAX_QUEUE_SNAPSHOT_BYTES`]: answer
/// [`queue_invalidated_json`] from the descriptor alone,
/// without cloning or serializing the rows.
fn queue_snapshot_oversize(descriptor: &agents_core::QueueSnapshotDescriptor) -> bool {
    queue_payload_estimate(
        descriptor.cached_bytes,
        &descriptor.agent_id,
        &descriptor.cursor,
    ) > MAX_QUEUE_SNAPSHOT_BYTES
}

/// Invalidation payload for an oversize snapshot: no rows,
/// current cursor/held, `invalidated: true` — the rows were
/// withheld for size, this is not a real empty queue. Same key
/// set as a whole snapshot (and as the routed shape, plus
/// `serverId` there).
fn queue_invalidated_json(agent_id: &str, held: bool, cursor: &str) -> Value {
    json!({
        "agentId": agent_id,
        "held": held,
        "messages": [],
        "cursor": cursor,
        "unchanged": false,
        "invalidated": true,
    })
}

/// Whole-snapshot payload with the oversize guard, bounded
/// from the snapshot's own cached bytes in case the queue grew
/// past the cap between the descriptor read and this snapshot.
fn queue_snapshot_json_bounded(snapshot: &agents_core::QueueSnapshot) -> Value {
    if queue_payload_estimate(snapshot.cached_bytes, &snapshot.agent_id, &snapshot.cursor)
        > MAX_QUEUE_SNAPSHOT_BYTES
    {
        queue_invalidated_json(&snapshot.agent_id, snapshot.held, &snapshot.cursor)
    } else {
        json!({
            "agentId": snapshot.agent_id,
            "held": snapshot.held,
            "messages": snapshot.messages.iter().map(queued_message_json).collect::<Vec<_>>(),
            "cursor": snapshot.cursor,
            "unchanged": false,
            "invalidated": false,
        })
    }
}

fn arg<'a>(args: &'a Value, field: &str) -> Option<&'a str> {
    args.get(field).and_then(|v| v.as_str())
}

fn required_arg<'a>(args: &'a Value, field: &str) -> Result<&'a str, ToolCallError> {
    arg(args, field).ok_or_else(|| ToolCallError(format!("'{field}' is required")))
}

/// Tools whose argument surface this adapter owns (the schema
/// table below). Unknown keys and wrong-typed values are
/// rejected instead of silently dropped: a caller who typo'd
/// `backgroud` or sent `background: "yes"` must learn the call
/// did not do what they asked. Custom-catalog tools (no schema
/// here) pass through unvalidated.
const KNOWN_TOOLS: &[&str] = &[
    "create_agent",
    "list_agents",
    "inspect_agent",
    "list_providers",
    "agent_logs",
    "send_agent_message",
    "cancel_agent",
    "archive_agent",
    "switch_provider",
    "list_agent_queue",
    "withdraw_queued_message",
    "promote_queued_message",
    "rewind_agent",
    "fork_agent",
    "create_workspace",
    "list_workspaces",
    "workspace_status",
    "run_script",
    "schedule_create",
    "schedule_list",
    "schedule_pause",
    "schedule_resume",
    "schedule_delete",
    "schedule_update",
    "list_hosts",
    "respond_to_permission",
];

/// Cron timezones the core accepts (`ScheduleCadence::validate`
/// in agents-core schedule.rs): next-run computes UTC only, so a
/// named non-UTC zone would silently fire at the wrong wall time.
const UTC_ONLY_TIMEZONES: &[&str] = &["UTC", "Etc/UTC", "GMT", "Etc/GMT"];

/// Agent-config input caps for `create_agent` /
/// `schedule_create`, checked on the raw arguments before
/// the executor or the routed mapping clones them
/// (`object_arg`/`mcp_servers_arg` clone the subtree, the
/// routed params clone it again into the forwarded frame)
/// and before the core retains them durably on the agent
/// record / schedule target. Same limits the core applies
/// at admission (core `validate_agent_config_caps`, which
/// local creation and schedule admission
/// re-check on the typed values, including the folded
/// `featureValues` + `providerOptions` merge); this raw
/// pass is what keeps an oversized value from being copied
/// or forwarded to a connected host at all. Wrong-typed
/// values skip here and fail the generic type check below;
/// malformed `mcpServers` shapes skip the nested counts and
/// fail `mcp_servers_arg` in the executor/routed mapping.
fn validate_agent_config_arg_caps(
    name: &str,
    obj: &serde_json::Map<String, Value>,
) -> Result<(), ToolCallError> {
    use agents_core::provider::{
        MAX_AGENT_CONFIG_RETAINED_BYTES, MAX_MCP_SERVERS, MAX_MCP_SERVERS_BYTES,
        MAX_MCP_SERVER_ARGS, MAX_MCP_SERVER_MAP_ENTRIES, MAX_PROVIDER_OPTIONS_BYTES,
        MAX_PROVIDER_OPTIONS_ENTRIES, MAX_SYSTEM_PROMPT_BYTES,
    };
    let err = |field: &str, message: String| {
        ToolCallError(format!("tool '{name}' argument '{field}' {message}"))
    };
    if let Some(prompt) = obj.get("systemPrompt").and_then(Value::as_str) {
        if prompt.len() > MAX_SYSTEM_PROMPT_BYTES {
            return Err(err(
                "systemPrompt",
                format!(
                    "is {} bytes, over the {MAX_SYSTEM_PROMPT_BYTES} byte limit",
                    prompt.len()
                ),
            ));
        }
    }
    // Serialized + retained capped walks on the borrowed
    // value: pricing an over-limit object costs a bounded
    // prefix walk and allocates nothing.
    let check_object = |field: &str,
                        value: &Value,
                        entries: usize,
                        max_entries: usize,
                        max_bytes: usize|
     -> Result<(), ToolCallError> {
        if entries > max_entries {
            return Err(err(
                field,
                format!("has {entries} entries, over the {max_entries} entry limit"),
            ));
        }
        if agents_core::serialized_len_capped(value, max_bytes) > max_bytes {
            return Err(err(
                field,
                format!("is over the {max_bytes} byte limit serialized"),
            ));
        }
        if agents_core::retained_len_capped(value, MAX_AGENT_CONFIG_RETAINED_BYTES)
            > MAX_AGENT_CONFIG_RETAINED_BYTES
        {
            return Err(err(
                field,
                format!(
                    "retained size is over the \
                     {MAX_AGENT_CONFIG_RETAINED_BYTES} byte limit"
                ),
            ));
        }
        Ok(())
    };
    for field in ["providerOptions", "featureValues"] {
        if let Some(options) = obj.get(field).and_then(Value::as_object) {
            check_object(
                field,
                &obj[field],
                options.len(),
                MAX_PROVIDER_OPTIONS_ENTRIES,
                MAX_PROVIDER_OPTIONS_BYTES,
            )?;
        }
    }
    if let Some(servers) = obj.get("mcpServers").and_then(Value::as_object) {
        // Nested counts first (field-named, never the
        // client-controlled server name, which is itself
        // unbounded until the byte cap below).
        for server in servers.values() {
            let Some(server) = server.as_object() else {
                continue;
            };
            if let Some(args) = server.get("args").and_then(Value::as_array) {
                if args.len() > MAX_MCP_SERVER_ARGS {
                    return Err(err(
                        "mcpServers",
                        format!(
                            "server 'args' has {} entries, over the \
                             {MAX_MCP_SERVER_ARGS} entry limit",
                            args.len()
                        ),
                    ));
                }
            }
            for field in ["env", "headers"] {
                if let Some(map) = server.get(field).and_then(Value::as_object) {
                    if map.len() > MAX_MCP_SERVER_MAP_ENTRIES {
                        return Err(err(
                            "mcpServers",
                            format!(
                                "server '{field}' has {} entries, over the \
                                 {MAX_MCP_SERVER_MAP_ENTRIES} entry limit",
                                map.len()
                            ),
                        ));
                    }
                }
            }
        }
        check_object(
            "mcpServers",
            &obj["mcpServers"],
            servers.len(),
            MAX_MCP_SERVERS,
            MAX_MCP_SERVERS_BYTES,
        )?;
    }
    Ok(())
}

pub fn validate_tool_args(name: &str, args: &Value) -> Result<(), ToolCallError> {
    if !KNOWN_TOOLS.contains(&name) {
        return Ok(());
    }
    let Some(obj) = args.as_object() else {
        return Err(ToolCallError(format!(
            "tool '{name}' arguments must be an object"
        )));
    };
    // Explicit null on an optional argument is absent,
    // uniformly (schema type [x, "null"], executor arg()
    // reads, and daemon RPC opt-field reads all agree).
    // The one exception is schedule_update name/maxRuns,
    // where null clears; those are handled by their
    // executor/routed paths, and no conditional below
    // treats them as present either way.
    let present = |field: &str| matches!(obj.get(field), Some(v) if !v.is_null());
    let schema = tool_input_schema(name);
    let properties = schema["properties"]
        .as_object()
        .cloned()
        .unwrap_or_default();
    let unknown: Vec<&str> = obj
        .keys()
        .map(String::as_str)
        .filter(|key| !properties.contains_key(*key))
        .collect();
    if !unknown.is_empty() {
        return Err(ToolCallError(format!(
            "tool '{name}' does not accept argument(s): {}",
            agents_core::provider::bound_echo_keys(unknown.iter().copied(), unknown.len())
        )));
    }
    // Required presence is a protocol-level (-32602) failure,
    // uniform with unknown/wrong-typed arguments: a missing or
    // blank required field must never reach the executor and
    // surface as an isError tool result instead.
    if let Some(required) = schema["required"].as_array() {
        for field in required.iter().filter_map(|f| f.as_str()) {
            match obj.get(field) {
                None | Some(Value::Null) => {
                    return Err(ToolCallError(format!(
                        "tool '{name}' argument '{field}' is required"
                    )));
                }
                Some(Value::String(v)) if v.trim().is_empty() => {
                    return Err(ToolCallError(format!(
                        "tool '{name}' argument '{field}' is required and must be non-empty"
                    )));
                }
                Some(_) => {}
            }
        }
    }
    if matches!(name, "create_agent" | "schedule_create") {
        // Durably retained config inputs are size-capped as
        // invalid params here, before routing/executor clones
        // (see validate_agent_config_arg_caps).
        validate_agent_config_arg_caps(name, obj)?;
    }
    if name == "workspace_status" {
        // workspaceId|cwd one-of (schema oneOf, daemon
        // workspace.git.status parity): exactly one,
        // non-empty. Both present is ambiguous even when
        // they name the same directory — the RPC would let
        // workspaceId win and silently ignore cwd; neither
        // leaves the status without a subject. Explicit
        // null is absent, so {workspaceId: "w", cwd: null}
        // is the workspaceId form.
        match (present("workspaceId"), present("cwd")) {
            (true, true) => {
                return Err(ToolCallError(
                    "tool 'workspace_status' arguments 'workspaceId' and 'cwd' are mutually exclusive; provide exactly one"
                        .to_string(),
                ));
            }
            (false, false) => {
                return Err(ToolCallError(
                    "tool 'workspace_status' argument 'workspaceId' is required (or 'cwd')"
                        .to_string(),
                ));
            }
            _ if ["workspaceId", "cwd"].iter().any(|field| {
                obj.get(*field)
                    .and_then(|v| v.as_str())
                    .is_some_and(|v| v.trim().is_empty())
            }) =>
            {
                return Err(ToolCallError(
                    "tool 'workspace_status' argument 'workspaceId'/'cwd' must be non-empty"
                        .to_string(),
                ));
            }
            _ => {}
        }
    }
    if name == "switch_provider" {
        // prompt/message are a documented one-of (schema oneOf):
        // exactly one, non-empty. Both present is ambiguous even
        // when equal; neither leaves the switch without a prompt.
        match (present("prompt"), present("message")) {
            (true, true) => {
                return Err(ToolCallError(
                    "tool 'switch_provider' arguments 'prompt' and 'message' are mutually exclusive; provide exactly one"
                        .to_string(),
                ));
            }
            (false, false) => {
                return Err(ToolCallError(
                    "tool 'switch_provider' argument 'prompt' is required (or its 'message' alias)"
                        .to_string(),
                ));
            }
            _ if ["prompt", "message"].iter().any(|field| {
                obj.get(*field)
                    .and_then(|v| v.as_str())
                    .is_some_and(|v| v.trim().is_empty())
            }) =>
            {
                return Err(ToolCallError(
                    "tool 'switch_provider' argument 'prompt' is required and must be non-empty"
                        .to_string(),
                ));
            }
            _ => {}
        }
    }
    if name == "respond_to_permission"
        && obj.get("behavior").and_then(|v| v.as_str()) == Some("allow")
        && matches!(obj.get("message"), Some(v) if !v.is_null())
    {
        // message is a deny field; allow+message would be
        // silently dropped by the executor.
        return Err(ToolCallError(
            "tool 'respond_to_permission' argument 'message' requires behavior 'deny'".to_string(),
        ));
    }
    if name == "create_agent" && present("idempotencyKey") && present("prompt") {
        // A keyed create is a dedupe retry surface: running the
        // prompt on only the first attempt (or replaying it on a
        // retry) is ambiguous, so the pair is invalid params
        // here, not an executor isError after acceptance.
        return Err(ToolCallError(
            "tool 'create_agent' arguments 'idempotencyKey' and 'prompt' are mutually exclusive; omit 'prompt' when 'idempotencyKey' is set"
                .to_string(),
        ));
    }
    if matches!(name, "schedule_create" | "schedule_update") {
        if let Some(timezone) = obj.get("timezone").and_then(|v| v.as_str()) {
            if !UTC_ONLY_TIMEZONES.contains(&timezone) {
                return Err(ToolCallError(format!(
                    // No echo of the supplied value: a hostile
                    // timezone string could be megabytes and
                    // the error would copy it back whole.
                    "tool '{name}' argument 'timezone' is not supported yet; cron schedules run in UTC (one of {})",
                    UTC_ONLY_TIMEZONES.join("|")
                )));
            }
        }
    }
    if name == "schedule_update" {
        // Cadence exclusivity (schema allOf): cron xor
        // everyMs, timezone only with cron (timezone alone
        // retimes an existing cron schedule and stays valid).
        if present("cron") && present("everyMs") {
            return Err(ToolCallError(
                "tool 'schedule_update' arguments 'cron' and 'everyMs' are mutually exclusive; provide at most one"
                    .to_string(),
            ));
        }
        if present("timezone") && present("everyMs") {
            return Err(ToolCallError(
                "tool 'schedule_update' argument 'timezone' cannot accompany 'everyMs'".to_string(),
            ));
        }
    }
    if name == "schedule_create" {
        // Conditional required (schema allOf): cadence is
        // cron xor everyMs; target is agentId xor
        // provider+cwd. Protocol error here, not executor
        // isError after the call was accepted.
        match (present("cron"), present("everyMs")) {
            (true, true) => {
                return Err(ToolCallError(
                    "tool 'schedule_create' arguments 'cron' and 'everyMs' are mutually exclusive; provide exactly one"
                        .to_string(),
                ));
            }
            (false, false) => {
                return Err(ToolCallError(
                    "tool 'schedule_create' argument 'cron' is required (or 'everyMs')".to_string(),
                ));
            }
            _ => {}
        }
        // Same conditional rules schedule_target_arg enforces
        // in the executor, as protocol errors here: every
        // new-agent field is mutually exclusive with agentId,
        // timezone requires cron, and blank strings count as
        // absent-then-required, never as values.
        const NEW_AGENT_FIELDS: &[&str] = &[
            "provider",
            "cwd",
            "model",
            "modeId",
            "thinkingOptionId",
            "title",
            "providerOptions",
            "featureValues",
            "systemPrompt",
            "mcpServers",
        ];
        let blank = |field: &str| {
            obj.get(field)
                .and_then(|v| v.as_str())
                .is_some_and(|v| v.trim().is_empty())
        };
        if present("timezone") && !present("cron") {
            return Err(ToolCallError(
                "tool 'schedule_create' argument 'timezone' requires 'cron'".to_string(),
            ));
        }
        if present("agentId") {
            if blank("agentId") {
                return Err(ToolCallError(
                    "tool 'schedule_create' argument 'agentId' must be non-empty".to_string(),
                ));
            }
            for field in NEW_AGENT_FIELDS {
                if present(field) {
                    return Err(ToolCallError(format!(
                        "tool 'schedule_create' arguments 'agentId' and '{field}' are mutually exclusive"
                    )));
                }
            }
        } else {
            for field in ["provider", "cwd"] {
                if !present(field) || blank(field) {
                    return Err(ToolCallError(format!(
                        "tool 'schedule_create' argument '{field}' is required when 'agentId' is absent"
                    )));
                }
            }
        }
    }
    if name == "create_workspace" {
        // kind=worktree without worktreeSlug records an
        // existing worktree at cwd (daemon workspace.create
        // parity; the executor's record path). With a slug
        // it cuts a native worktree. refName/action only
        // mean anything for that native cut, so they
        // require the slug; slug/refName/action without
        // kind=worktree would be silently dropped; checkout
        // requires refName.
        let kind = obj.get("kind").and_then(|v| v.as_str()).unwrap_or("");
        if kind != "worktree"
            && ["worktreeSlug", "refName", "action"]
                .iter()
                .any(|f| present(f))
        {
            return Err(ToolCallError(
                "tool 'create_workspace' worktree fields require kind 'worktree'".to_string(),
            ));
        }
        if (present("refName") || present("action")) && !present("worktreeSlug") {
            return Err(ToolCallError(
                "tool 'create_workspace' arguments 'refName'/'action' require 'worktreeSlug' (native worktree); omit them to record an existing worktree"
                    .to_string(),
            ));
        }
        if matches!(
            obj.get("action").and_then(|v| v.as_str()),
            Some("checkout" | "checkout-branch")
        ) && obj
            .get("refName")
            .and_then(|v| v.as_str())
            .is_none_or(|v| v.trim().is_empty())
        {
            return Err(ToolCallError(
                "tool 'create_workspace' argument 'refName' is required for action 'checkout'/'checkout-branch'"
                    .to_string(),
            ));
        }
    }
    if name == "agent_logs" {
        // Fetch shape matching CLI `agents logs` / daemon
        // `agent.logs`: limit bound is the schema minimum/
        // maximum (generic check below); direction/cursor
        // conditionals and the cursor subfields are here, as
        // -32602, never an executor isError or a silently
        // reinterpreted page. `after`/`before` need the
        // cursor they page from; `tail` with a cursor is
        // contradictory (the store would read a stale epoch
        // into a reset flag on a tail page); a cursor alone
        // defaults to `after` (RPC parity).
        if let Some(agent_id) = obj.get("agentId").and_then(|v| v.as_str()) {
            if agent_id.len() > 256 {
                return Err(ToolCallError(
                    "tool 'agent_logs' argument 'agentId' must be 1..=256 bytes".to_string(),
                ));
            }
        }
        match obj.get("direction").and_then(|v| v.as_str()) {
            Some("after" | "before") if !present("cursor") => {
                return Err(ToolCallError(
                    "tool 'agent_logs' argument 'cursor' is required for direction 'after'/'before'"
                        .to_string(),
                ));
            }
            Some("tail") if present("cursor") => {
                return Err(ToolCallError(
                    "tool 'agent_logs' argument 'cursor' cannot accompany direction 'tail'"
                        .to_string(),
                ));
            }
            _ => {}
        }
        if let Some(cursor) = obj.get("cursor").filter(|v| !v.is_null()) {
            let Some(cursor) = cursor.as_object() else {
                return Err(ToolCallError(
                    "tool 'agent_logs' argument 'cursor' must be an object".to_string(),
                ));
            };
            for key in cursor.keys() {
                if !["seq", "epoch", "retirementCount"].contains(&key.as_str()) {
                    return Err(ToolCallError(
                        "tool 'agent_logs' argument 'cursor' does not accept that field"
                            .to_string(),
                    ));
                }
            }
            // seq is required and integer >= 0 (RPC cursor
            // rule; CLI --after-seq >= 1 is the flag spelling
            // of after-with-cursor, seq 0 pages from the
            // start like the RPC).
            let seq_ok = cursor
                .get("seq")
                .is_some_and(|v| v.as_i64().is_some_and(|seq| seq >= 0));
            if !seq_ok {
                return Err(ToolCallError(
                    "tool 'agent_logs' argument 'cursor.seq' is required and must be an integer >= 0"
                        .to_string(),
                ));
            }
            match cursor.get("epoch") {
                None | Some(Value::Null) => {}
                Some(Value::String(epoch)) if !epoch.trim().is_empty() && epoch.len() <= 256 => {}
                _ => {
                    return Err(ToolCallError(
                        "tool 'agent_logs' argument 'cursor.epoch' must be a non-empty string of at most 256 bytes"
                            .to_string(),
                    ));
                }
            }
            match cursor.get("retirementCount") {
                None | Some(Value::Null) => {}
                Some(v) if v.as_i64().is_some_and(|n| n >= 0) => {}
                _ => {
                    return Err(ToolCallError(
                        "tool 'agent_logs' argument 'cursor.retirementCount' must be an integer >= 0"
                            .to_string(),
                    ));
                }
            }
        }
    }
    if let Some(notify) = obj.get("notifyAgentId").filter(|v| !v.is_null()) {
        // Durable finish notification only exists for a remote
        // child: without serverId the field was silently ignored
        // by the local executor.
        let server_id = obj.get("serverId").and_then(|v| v.as_str());
        if notify.as_str().is_some_and(|v| v.trim().is_empty())
            || server_id.is_none_or(|v| v.trim().is_empty())
        {
            return Err(ToolCallError(format!(
                "tool '{name}' argument 'notifyAgentId' requires a non-empty 'serverId'"
            )));
        }
    }
    // Idempotency keys are 1..=256 bytes everywhere else
    // (core admission, daemon RPCs); a blank or oversized
    // optional key must fail here as -32602, not reach the
    // executor and surface as an isError tool result (or,
    // worse, be treated as absent and lose dedupe).
    for field in ["idempotencyKey", "messageId"] {
        if let Some(value) = obj.get(field).and_then(|v| v.as_str()) {
            if value.trim().is_empty() || value.len() > 256 {
                return Err(ToolCallError(format!(
                    "tool '{name}' argument '{field}' must be 1..=256 bytes and non-blank"
                )));
            }
        }
    }
    // Blank optional strings are invalid params, never values
    // and never silently dropped/filtered as absent (model,
    // thinkingOptionId, workspaceId, title, projectId, modeId,
    // serverId, ...): no catalog string field has blank-as-clear
    // semantics — explicit null is absent (or clears, for
    // schedule_update name/maxRuns), blank is neither.
    // Required fields already failed above with their own
    // message; this covers the optional remainder.
    for (key, value) in obj {
        let Some(spec) = properties.get(key) else {
            continue;
        };
        let is_string = match &spec["type"] {
            Value::String(t) => t == "string",
            Value::Array(items) => items.iter().any(|t| t.as_str() == Some("string")),
            _ => false,
        };
        if is_string && value.as_str().is_some_and(|v| v.trim().is_empty()) {
            return Err(ToolCallError(format!(
                "tool '{name}' argument '{key}' must be non-empty"
            )));
        }
    }
    for (key, value) in obj {
        let Some(spec) = properties.get(key) else {
            continue;
        };
        let types: Vec<&str> = match &spec["type"] {
            Value::String(t) => vec![t.as_str()],
            Value::Array(items) => items.iter().filter_map(|t| t.as_str()).collect(),
            _ => continue,
        };
        let ok = types.iter().any(|t| match *t {
            "string" => value.is_string(),
            "boolean" => value.is_boolean(),
            "integer" => value.is_i64() || value.is_u64(),
            "number" => value.is_number(),
            "array" => value.is_array(),
            "object" => value.is_object(),
            "null" => value.is_null(),
            _ => true,
        });
        if !ok {
            return Err(ToolCallError(format!(
                "tool '{name}' argument '{key}' must be {}",
                types.join(" or ")
            )));
        }
        if let Some(allowed) = spec["enum"].as_array() {
            if !allowed.contains(value) {
                return Err(ToolCallError(format!(
                    // No echo of the supplied value (see the
                    // timezone check): enum fields are strings,
                    // but a hostile one can be arbitrarily long.
                    "tool '{name}' argument '{key}' must be one of {}",
                    allowed
                        .iter()
                        .filter_map(|v| v.as_str())
                        .collect::<Vec<_>>()
                        .join("|")
                )));
            }
        }
        // Unsigned fields declare minimum (and maximum) in the
        // schema; a negative value is invalid params here, not
        // an executor isError after opt_u64_arg refuses it.
        for (bound, is_minimum) in [("minimum", true), ("maximum", false)] {
            if let (Some(limit), Some(actual)) = (
                spec[bound].as_i64(),
                value
                    .as_i64()
                    .or_else(|| value.as_u64().and_then(|v| i64::try_from(v).ok())),
            ) {
                if (is_minimum && actual < limit) || (!is_minimum && actual > limit) {
                    return Err(ToolCallError(format!(
                        "tool '{name}' argument '{key}' must be {} {limit}",
                        if is_minimum { ">=" } else { "<=" }
                    )));
                }
            } else if let (Some(limit), Some(actual)) = (spec[bound].as_u64(), value.as_u64()) {
                if !is_minimum && actual > limit {
                    return Err(ToolCallError(format!(
                        "tool '{name}' argument '{key}' must be <= {limit}"
                    )));
                }
            }
        }
    }
    Ok(())
}

fn opt_u64_arg(args: &Value, field: &str) -> Result<Option<u64>, ToolCallError> {
    match args.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_u64()
            .map(Some)
            .ok_or_else(|| ToolCallError(format!("'{field}' must be a non-negative integer"))),
    }
}

/// `providerOptions` object argument (docs/custom-providers.md);
/// a non-object value is an error, never silently dropped.
fn provider_options_arg(
    args: &Value,
) -> Result<Option<std::collections::HashMap<String, Value>>, ToolCallError> {
    match args.get("providerOptions") {
        None | Some(Value::Null) => Ok(None),
        // Borrowed deserialize (`&Value` is a deserializer):
        // the subtree is read in place, not cloned whole
        // first and then moved into the map.
        Some(v) => <std::collections::HashMap<String, Value> as serde::Deserialize>::deserialize(v)
            .map(Some)
            .map_err(|_| ToolCallError("'providerOptions' must be an object".to_string())),
    }
}

/// Object argument by name (`featureValues`); non-object errors.
fn object_arg(
    args: &Value,
    field: &str,
) -> Result<Option<std::collections::HashMap<String, Value>>, ToolCallError> {
    match args.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => <std::collections::HashMap<String, Value> as serde::Deserialize>::deserialize(v)
            .map(Some)
            .map_err(|_| ToolCallError(format!("'{field}' must be an object"))),
    }
}

/// `mcpServers` object argument; malformed server configs error.
fn mcp_servers_arg(
    args: &Value,
) -> Result<Option<std::collections::HashMap<String, agents_core::McpServerConfig>>, ToolCallError>
{
    match args.get("mcpServers") {
        None | Some(Value::Null) => Ok(None),
        Some(v) => <std::collections::HashMap<String, agents_core::McpServerConfig> as serde::Deserialize>::deserialize(v)
            .map(Some)
            .map_err(|_| {
                ToolCallError("'mcpServers' must be an object of MCP server configs".to_string())
            }),
    }
}

/// Borrowed object-shape validation with the exact
/// `'{field}' must be an object` error, without
/// deserializing (and cloning) the subtree: a
/// `HashMap<String, Value>` deserialize can only fail on
/// a non-object, so the shape check is the whole check.
fn validate_object_arg(args: &Value, field: &str) -> Result<(), ToolCallError> {
    match args.get(field) {
        None | Some(Value::Null) | Some(Value::Object(_)) => Ok(()),
        Some(_) => Err(ToolCallError(format!("'{field}' must be an object"))),
    }
}

/// Move one object argument out of the tool args
/// (`Map::remove`), preserving the borrowed validators'
/// exact errors: absent/null is `None`, a non-object
/// refuses with `'{field}' must be an object` and stays
/// put. The map's allocations travel into the forwarded
/// params / schedule target instead of cloning beside the
/// retained original.
fn take_object_arg(
    args: &mut Value,
    field: &str,
) -> Result<Option<serde_json::Map<String, Value>>, ToolCallError> {
    match args.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Object(_)) => match args.as_object_mut().and_then(|o| o.remove(field)) {
            Some(Value::Object(map)) => Ok(Some(map)),
            _ => Ok(None),
        },
        Some(_) => Err(ToolCallError(format!("'{field}' must be an object"))),
    }
}

/// [`take_object_arg`] as the `HashMap` the core config /
/// schedule target carries: entries move, values are not
/// cloned.
fn take_object_hashmap_arg(
    args: &mut Value,
    field: &str,
) -> Result<Option<std::collections::HashMap<String, Value>>, ToolCallError> {
    Ok(take_object_arg(args, field)?.map(|map| map.into_iter().collect()))
}

/// Move `mcpServers` out of the args after the borrowed
/// shape validation, then deserialize the owned tree
/// (strings move) into the typed map. Same error as
/// [`mcp_servers_arg`].
fn take_mcp_servers_arg(
    args: &mut Value,
) -> Result<Option<std::collections::HashMap<String, agents_core::McpServerConfig>>, ToolCallError>
{
    // Validate borrowed first so a refusal consumes
    // nothing; the owned deserialize below then cannot
    // fail on shape.
    mcp_servers_arg(args)?;
    match args.as_object_mut().and_then(|o| o.remove("mcpServers")) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => serde_json::from_value(value).map(Some).map_err(|_| {
            ToolCallError("'mcpServers' must be an object of MCP server configs".to_string())
        }),
    }
}

/// Schedule target from `schedule_create` args, shared by the
/// local executor and `serverId` routing so both build (and
/// reject) the same target. `agentId` and new-agent fields are
/// mutually exclusive — neither side is silently dropped.
fn schedule_target_arg(args: &mut Value) -> Result<ScheduleTarget, ToolCallError> {
    const NEW_AGENT_FIELDS: &[&str] = &[
        "provider",
        "cwd",
        "model",
        "modeId",
        "thinkingOptionId",
        "title",
        "providerOptions",
        "featureValues",
        "systemPrompt",
        "mcpServers",
    ];
    if let Some(agent_id) = arg(args, "agentId") {
        if let Some(field) = NEW_AGENT_FIELDS
            .iter()
            .find(|field| matches!(args.get(**field), Some(v) if !v.is_null()))
        {
            return Err(ToolCallError(format!(
                "'agentId' and '{field}' are mutually exclusive"
            )));
        }
        let target = ScheduleTarget::Agent {
            agent_id: agent_id.to_string(),
        };
        target
            .validate_admission()
            .map_err(|e| ToolCallError(e.to_string()))?;
        return Ok(target);
    }
    // Validators borrowed first, in the old construction
    // order, so every refusal keeps its exact error and
    // consumes nothing; only then do the large fields
    // (options/feature maps, system prompt, title, server
    // configs) move out of args into the target.
    required_arg(args, "provider")?;
    required_arg(args, "cwd")?;
    validate_object_arg(args, "providerOptions")?;
    validate_object_arg(args, "featureValues")?;
    mcp_servers_arg(args)?;
    let provider = required_arg(args, "provider")?.to_string();
    let cwd = required_arg(args, "cwd")?.to_string();
    let model = arg(args, "model").map(str::to_string);
    let mode_id = arg(args, "modeId").map(str::to_string);
    let thinking_option_id = arg(args, "thinkingOptionId").map(str::to_string);
    let title = take_large_arg(args, "title").and_then(|v| match v {
        Value::String(s) => Some(s),
        _ => None,
    });
    let provider_options = take_object_hashmap_arg(args, "providerOptions")?;
    let feature_values = take_object_hashmap_arg(args, "featureValues")?;
    let system_prompt = take_large_arg(args, "systemPrompt").and_then(|v| match v {
        Value::String(s) => Some(s),
        _ => None,
    });
    let mcp_servers = take_mcp_servers_arg(args)?;
    let target = ScheduleTarget::NewAgent {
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
    };
    // Same admission rule the core applies on create, checked
    // here so a routed call refuses a blank optional string
    // before any frame is sent instead of storing a schedule
    // whose every run fails at the destination.
    target
        .validate_admission()
        .map_err(|e| ToolCallError(e.to_string()))?;
    Ok(target)
}

fn opt_u32_arg(args: &Value, field: &str) -> Result<Option<u32>, ToolCallError> {
    match opt_u64_arg(args, field)? {
        None => Ok(None),
        Some(v) => u32::try_from(v)
            .map(Some)
            .map_err(|_| ToolCallError(format!("'{field}' is too large"))),
    }
}

/// Cadence from `cron`/`timezone` xor `everyMs` (schedule tools).
fn schedule_cadence_arg(args: &Value) -> Result<Option<ScheduleCadence>, ToolCallError> {
    let cron = arg(args, "cron");
    let every_ms = opt_u64_arg(args, "everyMs")?;
    let cadence = match (cron, every_ms) {
        (Some(_), Some(_)) => Err(ToolCallError(
            "'cron' and 'everyMs' are mutually exclusive".to_string(),
        )),
        (Some(expression), None) => Ok(Some(ScheduleCadence::Cron {
            expression: expression.to_string(),
            timezone: arg(args, "timezone").map(str::to_string),
        })),
        (None, Some(every_ms)) => {
            if arg(args, "timezone").is_some() {
                return Err(ToolCallError(
                    "'timezone' only applies with 'cron'".to_string(),
                ));
            }
            Ok(Some(ScheduleCadence::Every { every_ms }))
        }
        (None, None) => Ok(None),
    }?;
    // Blank cron/timezone and out-of-range everyMs refuse
    // here (local and routed alike), matching core admission.
    if let Some(cadence) = &cadence {
        cadence
            .validate_admission()
            .map_err(|e| ToolCallError(e.to_string()))?;
    }
    Ok(cadence)
}

#[async_trait]
impl ToolExecutor for CoreToolExecutor {
    fn catalog_can_change(&self) -> bool {
        // Live config reload re-resolves the tool policy from
        // config.json, so the served catalog can shrink/grow
        // (or refuse) without a restart.
        self.live_config.is_some()
    }

    async fn refresh_catalog(&self) -> Result<Option<ToolCatalog>, ToolCallError> {
        Ok(self
            .refresh_live_config()
            .await?
            .map(|policy| builtin_tool_catalog().filtered_catalog(&policy)))
    }

    async fn call(&self, name: &str, args: Value) -> Result<Value, ToolCallError> {
        self.call_retained(name, args).await.map(|out| out.value)
    }

    async fn call_retained(
        &self,
        name: &str,
        mut args: Value,
    ) -> Result<ToolCallOutput, ToolCallError> {
        // Live config first, before validation and routing: a
        // provider/policy patch applies to this call (create/
        // run/switch see the new registry; a tool disabled
        // since startup is unknown here exactly as in
        // `tools/list`, routed calls included), and a broken
        // config refuses instead of serving the startup
        // snapshot.
        if let Some(policy) = self.refresh_live_config().await? {
            static BUILTIN: std::sync::OnceLock<ToolCatalog> = std::sync::OnceLock::new();
            let allowed = BUILTIN
                .get_or_init(builtin_tool_catalog)
                .get(name)
                .is_some_and(|tool| policy.is_allowed(tool));
            if !allowed {
                return Err(ToolCallError(format!(
                    "unknown tool '{}'",
                    echo_capped(name)
                )));
            }
        }
        validate_tool_args(name, &args)?;
        // Attachment honesty, before routing rebuilds params from
        // a whitelist and would drop the field silently.
        // Schedule tools scan recursively: the stored prompt's
        // attachment field can sit nested in the target fields
        // (`providerOptions.images`, …) where a top-level-only
        // check — and the flat target builder — dropped it.
        if matches!(
            name,
            "create_agent" | "send_agent_message" | "switch_provider"
        ) {
            agents_core::provider::reject_nonempty_attachments(&args).map_err(ToolCallError)?;
        }
        if matches!(name, "schedule_create" | "schedule_update") {
            // `attachments_unsupported:` prefix is the MCP
            // spelling of the daemon RPC error code (docs/
            // data-model.md); this check runs before routing,
            // so local and routed refusals carry it alike. A
            // wrong-typed field stays a plain shape error.
            agents_core::provider::reject_nonempty_attachments_recursive(&args).map_err(|e| {
                if e.contains("attachments are not supported") {
                    ToolCallError(format!("attachments_unsupported: {e}"))
                } else {
                    ToolCallError(e)
                }
            })?;
        }
        if let Some(routed) = self.routed_call(name, &mut args).await {
            return routed;
        }
        // Secondary/read-only core (the MCP server's mode): the
        // daemon may have created/changed agents, workspaces,
        // or schedules since this process loaded. Reload before
        // every state-touching tool so they act on current
        // state, not a stale snapshot (agent-not-found for
        // daemon-created agents).
        if KNOWN_TOOLS.contains(&name)
            && name != "list_hosts"
            && matches!(
                self.core.start_mode(),
                Some(agents_core::StartMode::Secondary) | Some(agents_core::StartMode::ReadOnly)
            )
        {
            self.core
                .reload_state()
                .await
                .map_err(ToolCallError::from)?;
        }
        let local = match name {
            "list_agents" => {
                let mut rows = ListByteBudget::new(self.list_byte_budget, "agents");
                self.core
                    .visit_agent_wire_rows(
                        args.get("includeArchived")
                            .and_then(|v| v.as_bool())
                            .unwrap_or(false),
                        args.get("includeBackground")
                            .and_then(|v| v.as_bool())
                            .unwrap_or(false),
                        |row| rows.push(row),
                    )
                    .await;
                rows.finish("list_agents", "agents")
            }
            "inspect_agent" => {
                // One agent, the list_agents row shape (CLI
                // `inspect --json` parity: {agent: row}).
                // Archived/background agents inspect like any
                // other; an unknown id is agent_not_found,
                // never an empty row.
                let agent_id = required_arg(&args, "agentId")?;
                let snapshot = self.core.snapshot_async(agent_id).await.ok_or_else(|| {
                    ToolCallError::from(agents_core::AgentsError::AgentNotFound(
                        agent_id.to_string(),
                    ))
                })?;
                Ok(json!({ "agent": agents_core::agent_wire_json(&snapshot) }))
            }
            "list_providers" => {
                // Provider catalog (daemon provider.list
                // parity): every registered/diagnostic
                // provider with models/modes/availability, or
                // the one `providerId` names — an unknown id
                // is provider_unavailable, never an empty
                // list. Rows project to the routed key set.
                let mut rows = ListByteBudget::new(self.list_byte_budget, "providers");
                self.core
                    .visit_provider_catalogs(arg(&args, "providerId"), |entry| {
                        rows.push(provider_row_json(
                            &serde_json::to_value(entry).unwrap_or(Value::Null),
                        ))
                    })
                    .await
                    .map_err(ToolCallError::from)?;
                rows.finish("list_providers", "providers")
            }
            "agent_logs" => {
                let agent_id = required_arg(&args, "agentId")?.to_string();
                // Unknown agent is agent_not_found, never an
                // empty page (daemon agent.logs parity).
                if self.core.snapshot_async(&agent_id).await.is_none() {
                    return Err(ToolCallError::from(
                        agents_core::AgentsError::AgentNotFound(agent_id),
                    ));
                }
                let mut options = agent_logs_params(&args)?;
                let subagent_id = options
                    .get("subagentId")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                if let Some(options) = options.as_object_mut() {
                    options.remove("agentId");
                    options.remove("subagentId");
                }
                let whole_turns = options
                    .get("wholeTurns")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let mut page = self
                    .core
                    .fetch_timeline_wire_scoped(&agent_id, subagent_id.as_deref(), options)
                    .await;
                if let Some(subagent_id) = &subagent_id {
                    page["subagentId"] = json!(subagent_id);
                }
                // Daemon agent.logs parity (loop 70): a
                // non-wholeTurns page over budget refuses
                // resource_limit before the projection clones
                // items+rows; wholeTurns keeps its documented
                // never-split exemption.
                if !whole_turns
                    && agents_core::serialized_len_capped(&page, self.list_byte_budget)
                        > self.list_byte_budget
                {
                    return Err(ToolCallError(format!(
                        "resource_limit: agent_logs response exceeds {} byte budget; retry with a smaller limit",
                        self.list_byte_budget
                    )));
                }
                Ok(agent_logs_result(&agent_id, &page))
            }
            "create_agent" => {
                // Blank initial prompt rejects before creation,
                // same as daemon agent.create: no orphan agent
                // for a prompt that can never run.
                if let Some(prompt) = arg(&args, "prompt") {
                    agents_core::validate_prompt(prompt).map_err(ToolCallError::from)?;
                    if arg(&args, "idempotencyKey").is_some() {
                        return Err(ToolCallError(
                            "create_agent with 'idempotencyKey' must omit 'prompt'".into(),
                        ));
                    }
                }
                // Admit the detached initial turn before
                // creating anything (see
                // `detached_initial_turns`): the spawned run
                // holds the permit and the retained-prompt
                // parse charge until it settles, so churn
                // cannot spawn turns past either bound. No
                // slot or no budget refuses `resource_limit`
                // with no agent created, instead of an agent
                // whose prompt runs unbounded (or never).
                let detached_admission = match arg(&args, "prompt") {
                    None => None,
                    Some(prompt) => {
                        let permit = self
                            .detached_initial_turns
                            .clone()
                            .try_acquire_owned()
                            .map_err(|_| {
                                ToolCallError(
                                    "resource_limit: too many detached initial turns \
                                     in flight; retry"
                                        .into(),
                                )
                            })?;
                        let parse_guard = self
                            .detached_parse_budget
                            .try_acquire(prompt.len().saturating_add(64))
                            .ok_or_else(|| {
                                ToolCallError(
                                    "resource_limit: retained initial prompt exceeds \
                                     the shared parse budget; retry"
                                        .into(),
                                )
                            })?;
                        Some((permit, parse_guard))
                    }
                };
                // Agent-scoped creation stamps the caller as
                // parent and inherits its workspace when the
                // caller did not pick one (docs/agent-lifecycle.md).
                let caller_record = match self.caller_agent_id.as_deref() {
                    Some(id) => self.core.snapshot_async(id).await.map(|s| s.record),
                    None => None,
                };
                let caller_workspace = caller_record.as_ref().and_then(|r| r.workspace_id.clone());
                let config = AgentSessionConfig {
                    provider: required_arg(&args, "provider")?.to_string(),
                    cwd: required_arg(&args, "cwd")?.to_string(),
                    title: arg(&args, "title").map(str::to_string),
                    mode_id: arg(&args, "modeId").map(str::to_string),
                    model: arg(&args, "model").map(str::to_string),
                    parent_agent_id: self.caller_agent_id.clone(),
                    workspace_id: arg(&args, "workspaceId")
                        .map(str::to_string)
                        .or(caller_workspace),
                    thinking_option_id: arg(&args, "thinkingOptionId").map(str::to_string),
                    system_prompt: arg(&args, "systemPrompt").map(str::to_string),
                    mcp_servers: mcp_servers_arg(&args)?,
                    provider_options: {
                        let mut options = object_arg(&args, "featureValues")?.unwrap_or_default();
                        if let Some(explicit) = provider_options_arg(&args)? {
                            options.extend(explicit);
                        }
                        if options.is_empty() {
                            None
                        } else {
                            Some(options)
                        }
                    },
                    background: args
                        .get("background")
                        .and_then(|v| v.as_bool())
                        .or_else(|| caller_record.as_ref().and_then(|r| r.background)),
                    auto_archive: args.get("autoArchive").and_then(|v| v.as_bool()),
                    notify_on_finish: args.get("notifyOnFinish").and_then(|v| v.as_bool()),
                    ..Default::default()
                };
                let record = match arg(&args, "idempotencyKey") {
                    Some(key) => {
                        if arg(&args, "prompt").is_some() {
                            return Err(ToolCallError(
                                "create_agent with 'idempotencyKey' must omit 'prompt'".into(),
                            ));
                        }
                        self.core
                            .create_agent_idempotent(config, key)
                            .await
                            .map(|(record, _duplicate)| record)
                    }
                    None => self.core.agents().create(config).await,
                }
                .map_err(ToolCallError::from)?;
                if let (Some(prompt), Some((permit, parse_guard))) =
                    (arg(&args, "prompt"), detached_admission)
                {
                    let core = self.core.clone();
                    let agent_id = record.id.clone();
                    let prompt = prompt.to_string();
                    tokio::spawn(async move {
                        // Held until the turn settles (or the
                        // task is aborted at process exit):
                        // the accounting the request handler
                        // released on return.
                        let _permit = permit;
                        let _parse_guard = parse_guard;
                        let _ = core.run_agent(&agent_id, &prompt).await;
                    });
                }
                Ok(json!({ "agentId": record.id, "provider": record.provider, "cwd": record.cwd }))
            }
            "send_agent_message" => {
                let agent_id = required_arg(&args, "agentId")?;
                let message = required_arg(&args, "message")?;
                let sender = if self.caller_agent_id.is_some() {
                    MessageSenderKind::Agent
                } else {
                    MessageSenderKind::Human
                };
                if let Some(notify) = args.get("notifyOnFinish").and_then(|v| v.as_bool()) {
                    self.core
                        .set_notify_on_finish(agent_id, notify)
                        .await
                        .map_err(ToolCallError::from)?;
                }
                let behavior = match arg(&args, "activeTurnBehavior") {
                    None => None,
                    Some("queue") => Some(agents_core::ActiveTurnBehavior::Queue),
                    Some("steer") => Some(agents_core::ActiveTurnBehavior::Steer),
                    Some("interrupt") => Some(agents_core::ActiveTurnBehavior::Interrupt),
                    Some(other) => {
                        return Err(ToolCallError(format!(
                            "activeTurnBehavior must be queue, steer, or interrupt, got '{other}'"
                        )))
                    }
                };
                let admission = self
                    .core
                    .admit_message(agent_id, message, sender, behavior, arg(&args, "messageId"))
                    .await
                    .map_err(ToolCallError::from)?;
                let receipt = admission.receipt.clone();
                tokio::spawn(async move {
                    if let Err(e) = admission.wait().await {
                        eprintln!("mcp: send_agent_message dispatch failed: {e}");
                    }
                });
                Ok(json!({
                    "agentId": agent_id, "sent": true,
                    "messageId": receipt.message_id,
                    "status": receipt.status.as_str(),
                    "behavior": receipt.behavior.as_str(),
                    "guidance": receipt.guidance,
                }))
            }
            "cancel_agent" => {
                let agent_id = required_arg(&args, "agentId")?;
                let interrupted = self
                    .core
                    .interrupt_agent(agent_id)
                    .await
                    .map_err(ToolCallError::from)?;
                Ok(json!({ "agentId": agent_id, "interrupted": interrupted }))
            }
            "archive_agent" => {
                let agent_id = required_arg(&args, "agentId")?;
                let record = self
                    .core
                    .archive_agent(agent_id)
                    .await
                    .map_err(ToolCallError::from)?;
                Ok(json!({ "agentId": record.id, "archived": true }))
            }
            "switch_provider" => {
                let agent_id = required_arg(&args, "agentId")?.to_string();
                let provider = required_arg(&args, "provider")?.to_string();
                if provider.trim().is_empty() {
                    return Err(ToolCallError("'provider' must be non-empty".to_string()));
                }
                let prompt = arg(&args, "prompt")
                    .filter(|v| !v.trim().is_empty())
                    .or_else(|| arg(&args, "message").filter(|v| !v.trim().is_empty()))
                    .ok_or_else(|| {
                        ToolCallError("'prompt' is required and must be non-empty".to_string())
                    })?
                    .to_string();
                let (behavior, promote) = switch_behavior(&args)?;
                let settings = agents_core::ProviderSwitchSettings {
                    model: arg(&args, "model")
                        .filter(|v| !v.trim().is_empty())
                        .map(str::to_string),
                    mode_id: arg(&args, "modeId")
                        .filter(|v| !v.trim().is_empty())
                        .map(str::to_string),
                    thinking_option_id: arg(&args, "thinkingOptionId")
                        .filter(|v| !v.trim().is_empty())
                        .map(str::to_string),
                };
                let receipt = self
                    .core
                    .queue_provider_switch(&agent_id, &provider, settings, &prompt, behavior)
                    .await
                    .map_err(ToolCallError::from)?;
                let receipt = if promote && receipt.queued {
                    self.core
                        .promote_provider_switch(&agent_id, &receipt.message_id)
                        .await
                        .map_err(ToolCallError::from)?
                } else {
                    receipt
                };
                // Settled outcome rides along (null/false while
                // queued): a dispatched switch whose turn settled
                // in error must not read as plain success. The
                // routed shape carries the same keys + serverId.
                Ok(json!({
                    "agentId": agent_id,
                    "accepted": true,
                    "queued": receipt.queued,
                    "messageId": receipt.message_id,
                    "provider": provider,
                    "finalText": receipt.result.as_ref().map(|r| r.final_text.clone()),
                    "error": receipt.result.as_ref().and_then(|r| r.error.clone()),
                    "code": receipt.result.as_ref().and_then(|r| r.code.clone()),
                    "canceled": receipt.result.as_ref().map(|r| r.canceled).unwrap_or(false),
                }))
            }
            "list_agent_queue" => {
                let agent_id = required_arg(&args, "agentId")?;
                if agent_id.trim().is_empty() {
                    return Err(ToolCallError("'agentId' must be non-empty".to_string()));
                }
                // Descriptor first: a current `sinceCursor`
                // answers unchanged, and an oversize
                // (grandfathered) queue answers invalidated,
                // both from cursor/held/cached bytes alone —
                // without cloning the queue just to compare
                // cursors or to withhold its rows. Only a
                // snapshot that will actually be sent is built,
                // and it is bounded again from its own cached
                // bytes in case the queue grew meanwhile. Same
                // order and cap as the daemon's
                // `agent.queue.list`.
                let descriptor = self
                    .core
                    .queue_snapshot_descriptor(agent_id)
                    .await
                    .map_err(ToolCallError::from)?;
                if arg(&args, "sinceCursor") == Some(descriptor.cursor.as_str()) {
                    return Ok(ToolCallOutput::plain(json!({
                        "agentId": descriptor.agent_id,
                        "held": descriptor.held,
                        "messages": [],
                        "cursor": descriptor.cursor,
                        "unchanged": true,
                        "invalidated": false,
                    })));
                }
                if queue_snapshot_oversize(&descriptor) {
                    return Ok(ToolCallOutput::plain(queue_invalidated_json(
                        &descriptor.agent_id,
                        descriptor.held,
                        &descriptor.cursor,
                    )));
                }
                let snapshot = self
                    .core
                    .queue_snapshot(agent_id)
                    .await
                    .map_err(ToolCallError::from)?;
                Ok(queue_snapshot_json_bounded(&snapshot))
            }
            "withdraw_queued_message" => {
                let agent_id = required_arg(&args, "agentId")?;
                let message_id = required_arg(&args, "messageId")?;
                if agent_id.trim().is_empty() || message_id.trim().is_empty() {
                    return Err(ToolCallError(
                        "'agentId' and 'messageId' must be non-empty".to_string(),
                    ));
                }
                let message = self
                    .core
                    .withdraw_queued(agent_id, message_id)
                    .await
                    .map_err(ToolCallError::from)?;
                Ok(json!({
                    "agentId": agent_id,
                    "messageId": message_id,
                    "withdrawn": true,
                    "message": queued_message_json(&message),
                }))
            }
            "promote_queued_message" => {
                let agent_id = required_arg(&args, "agentId")?;
                let message_id = required_arg(&args, "messageId")?;
                if agent_id.trim().is_empty() || message_id.trim().is_empty() {
                    return Err(ToolCallError(
                        "'agentId' and 'messageId' must be non-empty".to_string(),
                    ));
                }
                let behavior = promote_behavior(&args)?;
                let receipt = self
                    .core
                    .promote_queued(agent_id, message_id, behavior)
                    .await
                    .map_err(ToolCallError::from)?;
                // Settled outcome, same keys as switch_provider
                // and the routed promote shape (+ serverId).
                Ok(json!({
                    "agentId": agent_id,
                    "accepted": true,
                    "messageId": receipt.message_id,
                    "behavior": receipt.behavior.as_str(),
                    "queued": receipt.queued,
                    "status": receipt.status.as_str(),
                    "finalText": receipt.result.as_ref().map(|r| r.final_text.clone()),
                    "error": receipt.result.as_ref().and_then(|r| r.error.clone()),
                    "code": receipt.result.as_ref().and_then(|r| r.code.clone()),
                    "canceled": receipt.result.as_ref().map(|r| r.canceled).unwrap_or(false),
                }))
            }
            "rewind_agent" => {
                let agent_id = required_arg(&args, "agentId")?;
                let message_id = required_arg(&args, "messageId")?;
                if agent_id.trim().is_empty() || message_id.trim().is_empty() {
                    return Err(ToolCallError(
                        "'agentId' and 'messageId' must be non-empty".to_string(),
                    ));
                }
                let retired = self
                    .core
                    .rewind_agent(agent_id, message_id)
                    .await
                    .map_err(ToolCallError::from)?;
                Ok(json!({ "agentId": agent_id, "retired": retired }))
            }
            "fork_agent" => {
                let agent_id = required_arg(&args, "agentId")?;
                if agent_id.trim().is_empty() {
                    return Err(ToolCallError("'agentId' must be non-empty".to_string()));
                }
                let forked = self
                    .core
                    .fork_agent(agent_id, arg(&args, "title").map(str::to_string))
                    .await
                    .map_err(ToolCallError::from)?;
                Ok(json!({
                    "agentId": forked.id,
                    "sourceAgentId": agent_id,
                    "agent": agents_core::agent_record_wire_json(&forked),
                }))
            }
            "create_workspace" => {
                let cwd = required_arg(&args, "cwd")?;
                // Validate everything before any side effect:
                // an unknown kind / invalid slug / bogus
                // projectId must not leave an orphan project
                // (or, for native creation, rely on rollback).
                if cwd.trim().is_empty() || cwd.len() > 4096 || cwd.contains('\0') {
                    return Err(ToolCallError(
                        "tool 'create_workspace' argument 'cwd' must be 1..=4096 bytes".to_string(),
                    ));
                }
                let kind = match arg(&args, "kind").unwrap_or("localCheckout") {
                    "worktree" => WorkspaceKind::Worktree,
                    "directory" => WorkspaceKind::Directory,
                    "localCheckout" | "local_checkout" => WorkspaceKind::LocalCheckout,
                    _ => {
                        return Err(ToolCallError(
                            "unknown workspace kind (worktree|directory|localCheckout)".to_string(),
                        ))
                    }
                };
                if let Some(slug) = arg(&args, "worktreeSlug") {
                    let action = arg(&args, "action").unwrap_or("branch-off");
                    let action = if action == "checkout-branch" {
                        "checkout"
                    } else {
                        action
                    };
                    AgentsCore::validate_native_worktree_create(
                        slug,
                        arg(&args, "refName"),
                        action,
                    )
                    .map_err(ToolCallError::from)?;
                }
                self.core
                    .preflight_workspace_create(arg(&args, "projectId"))
                    .await
                    .map_err(ToolCallError::from)?;
                // projectId omission opens the project rooted at cwd,
                // matching workspace.create on the daemon.
                let project_id_owned;
                let project_id = match arg(&args, "projectId") {
                    Some(id) => id,
                    None => {
                        project_id_owned = self
                            .core
                            .create_project(cwd)
                            .await
                            .map_err(ToolCallError::from)?
                            .project_id;
                        &project_id_owned
                    }
                };
                // Agent-scoped creation records the caller's
                // workspace as parentWorkspaceId (informational
                // ancestry only). With an idempotency key,
                // background + parent are part of the payload
                // (set at creation, hashed); a retry with
                // different values conflicts instead of mutating
                // the first workspace.
                let parent = match self.caller_agent_id.as_deref() {
                    Some(caller) => self
                        .core
                        .snapshot_async(caller)
                        .await
                        .and_then(|snapshot| snapshot.record.workspace_id),
                    None => None,
                };
                let background = args.get("background").and_then(|v| v.as_bool());
                let key = arg(&args, "idempotencyKey");
                let ws = if let Some(slug) = arg(&args, "worktreeSlug") {
                    let action = match arg(&args, "action").unwrap_or("branch-off") {
                        "checkout-branch" => "checkout",
                        other => other,
                    };
                    match key {
                        Some(key) => self
                            .core
                            .create_native_worktree_workspace_idempotent(
                                project_id,
                                cwd,
                                slug,
                                arg(&args, "refName"),
                                action,
                                background,
                                parent.clone(),
                                key,
                            )
                            .await
                            .map(|(ws, _duplicate)| ws),
                        None => {
                            self.core
                                .create_native_worktree_workspace_with_background(
                                    project_id,
                                    cwd,
                                    slug,
                                    arg(&args, "refName"),
                                    action,
                                    background,
                                    parent.clone(),
                                )
                                .await
                        }
                    }
                } else {
                    match key {
                        Some(key) => self
                            .core
                            .create_workspace_detailed_idempotent(
                                project_id,
                                cwd.to_string(),
                                kind,
                                None,
                                std::collections::HashMap::new(),
                                background,
                                parent.clone(),
                                key,
                            )
                            .await
                            .map(|(ws, _duplicate)| ws),
                        None => {
                            self.core
                                .create_workspace_detailed_with_background(
                                    project_id,
                                    cwd.to_string(),
                                    kind,
                                    None,
                                    std::collections::HashMap::new(),
                                    background,
                                    parent.clone(),
                                )
                                .await
                        }
                    }
                }
                .map_err(ToolCallError::from)?;
                // Parent/background were applied at creation
                // (keyed and unkeyed alike), never as a
                // post-create set that can fail behind a
                // created workspace. A parent equal to the new
                // workspace cannot occur (ids are freshly
                // minted), so no self-parent guard is needed.
                Ok(
                    json!({ "workspaceId": ws.workspace_id, "background": ws.background, "parentWorkspaceId": ws.parent_workspace_id }),
                )
            }
            "list_workspaces" => {
                let include_background = args
                    .get("includeBackground")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                let include_archived = args
                    .get("includeArchived")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                // Plain wire rows (no forgeWeb derivation:
                // a local list never shells out to git per
                // workspace), projected and charged per row.
                let mut rows = ListByteBudget::new(self.list_byte_budget, "workspaces");
                let complete = self
                    .core
                    .visit_workspace_wire_rows_filtered(
                        include_archived,
                        include_background,
                        |row| rows.push(workspace_row_json(&row)),
                    )
                    .await;
                if !complete && !rows.over_budget {
                    rows.over_budget = true;
                }
                rows.finish("list_workspaces", "workspaces")
            }
            "schedule_create" => {
                let prompt = required_arg(&args, "prompt")?.to_string();
                let cadence = schedule_cadence_arg(&args)?
                    .ok_or_else(|| ToolCallError("'cron' or 'everyMs' is required".to_string()))?;
                let target = schedule_target_arg(&mut args)?;
                let schedule = self
                    .core
                    .create_schedule_detailed(
                        prompt,
                        cadence,
                        target,
                        arg(&args, "name").map(str::to_string),
                        opt_u32_arg(&args, "maxRuns")?,
                    )
                    .await
                    .map_err(ToolCallError::from)?;
                Ok(
                    json!({ "scheduleId": schedule.id, "schedule": agents_core::schedule_wire_json(&schedule) }),
                )
            }
            "schedule_list" => {
                // Visit rows carry the effective totalRuns
                // (legacy records seed from retained
                // history); projection and the byte charge
                // run per row.
                let mut rows = ListByteBudget::new(self.list_byte_budget, "schedules");
                self.core
                    .visit_schedule_wire_rows(|row| rows.push(schedule_row_json(&row)))
                    .await;
                rows.finish("schedule_list", "schedules")
            }
            "schedule_pause" | "schedule_resume" | "schedule_delete" => {
                let id = required_arg(&args, "scheduleId")?.to_string();
                let result = match name {
                    "schedule_pause" => self
                        .core
                        .pause_schedule(&id)
                        .await
                        .map(|s| json!({ "schedule": agents_core::schedule_wire_json(&s) })),
                    "schedule_resume" => self
                        .core
                        .resume_schedule(&id)
                        .await
                        .map(|s| json!({ "schedule": agents_core::schedule_wire_json(&s) })),
                    _ => self
                        .core
                        .delete_schedule(&id)
                        .await
                        .map(|()| json!({ "scheduleId": id })),
                };
                result.map_err(ToolCallError::from)
            }
            "schedule_update" => {
                let id = required_arg(&args, "scheduleId")?.to_string();
                // timezone alone retimes an existing cron cadence.
                let cadence = match schedule_cadence_arg(&args)? {
                    Some(cadence) => Some(cadence),
                    None if arg(&args, "timezone").is_some() => {
                        let existing = self.core.get_schedule(&id).await.ok_or_else(|| {
                            ToolCallError::from(agents_core::AgentsError::ScheduleNotFound(
                                id.clone(),
                            ))
                        })?;
                        match existing.cadence {
                            ScheduleCadence::Cron { expression, .. } => {
                                Some(ScheduleCadence::Cron {
                                    expression,
                                    timezone: arg(&args, "timezone").map(str::to_string),
                                })
                            }
                            ScheduleCadence::Every { .. } => {
                                return Err(ToolCallError(
                                    "'timezone' only applies to a cron schedule".to_string(),
                                ))
                            }
                        }
                    }
                    None => None,
                };
                let update = agents_core::ScheduleUpdate {
                    name: match args.get("name") {
                        None => None,
                        Some(Value::Null) => Some(None),
                        Some(Value::String(name)) => Some(Some(name.clone())),
                        Some(_) => unreachable!("validated"),
                    },
                    prompt: arg(&args, "prompt").map(str::to_string),
                    cadence,
                    max_runs: match args.get("maxRuns") {
                        None => None,
                        Some(Value::Null) => Some(None),
                        Some(_) => Some(opt_u32_arg(&args, "maxRuns")?),
                    },
                };
                let schedule = self
                    .core
                    .update_schedule(&id, update)
                    .await
                    .map_err(ToolCallError::from)?;
                Ok(json!({ "schedule": agents_core::schedule_wire_json(&schedule) }))
            }
            "respond_to_permission" => {
                let agent_id = required_arg(&args, "agentId")?.to_string();
                let request_id = required_arg(&args, "requestId")?.to_string();
                // No default: an omitted behavior must not read
                // as consent (shared with routed mapping).
                let response = permission_response(&args)?;
                let follow_up = self
                    .core
                    .respond_to_permission(&agent_id, &request_id, response)
                    .await
                    .map_err(ToolCallError::from)?;
                Ok(json!({ "agentId": agent_id, "requestId": request_id, "followUp": follow_up }))
            }
            "list_hosts" => {
                let registry = Arc::new(agents_core::HostRegistry::new(self.core.home()));
                let hosts = registry.list_async().await.map_err(ToolCallError::from)?;
                let self_id = self.self_server_id().await?;
                let mut rows = ListByteBudget::new_with_extra(
                    self.list_byte_budget,
                    "hosts",
                    Some(("self".to_string(), json!({ "serverId": self_id }))),
                );
                for host in hosts {
                    if !rows.push(serde_json::to_value(host).unwrap_or_default()) {
                        break;
                    }
                }
                rows.finish("list_hosts", "hosts")
            }
            "workspace_status" => {
                // Exactly one subject (validator one-of):
                // workspaceId resolves the local workspace
                // record (archived included, daemon
                // workspace.git.status parity; unknown id is
                // workspace_not_found) and answers with the
                // record's cwd + workspaceId in the snapshot;
                // cwd snapshots that directory directly.
                if let Some(workspace_id) = arg(&args, "workspaceId") {
                    let status = self
                        .core
                        .workspace_git_status(workspace_id)
                        .await
                        .map_err(ToolCallError::from)?;
                    serde_json::to_value(status).map_err(|e| ToolCallError(e.to_string()))
                } else {
                    let cwd = required_arg(&args, "cwd")?.to_string();
                    tokio::task::spawn_blocking(move || workspace_status(&cwd))
                        .await
                        .map_err(|e| ToolCallError(e.to_string()))?
                }
            }
            "run_script" => {
                let workspace_id = required_arg(&args, "workspaceId")?;
                let script = required_arg(&args, "script")?;
                let result = self
                    .core
                    .run_workspace_script(workspace_id, script)
                    .await
                    .map_err(ToolCallError::from)?;
                serde_json::to_value(result).map_err(|e| ToolCallError(e.to_string()))
            }
            _ => Err(ToolCallError(format!(
                "unknown tool '{}'",
                echo_capped(name)
            ))),
        };
        local.map(ToolCallOutput::plain)
    }
}

/// `workspace_status`: git branch, HEAD, dirty/untracked counts for a
/// directory, via the core WorkspaceGit snapshot (one implementation
/// shared with the daemon RPC). Non-git directories report
/// `isGitRepository: false`.
pub fn workspace_status(cwd: &str) -> Result<Value, ToolCallError> {
    let status = agents_core::workspace_git_status(cwd).map_err(ToolCallError::from)?;
    serde_json::to_value(status).map_err(|e| ToolCallError(e.to_string()))
}

/// `run_script`: run a named `package.json` script in a
/// workspace directory. The runner lives in the core
/// (`agents_core::run_workspace_script`, shared with the
/// daemon `workspace.script.run` RPC and the CLI); this
/// wrapper keeps the MCP result shape. The script name
/// must exist in `package.json` before anything executes;
/// output is capped, timeout 120s.
pub fn run_workspace_script(cwd: &str, script: &str) -> Result<Value, ToolCallError> {
    let result = agents_core::run_workspace_script(cwd, script).map_err(ToolCallError::from)?;
    serde_json::to_value(result).map_err(|e| ToolCallError(e.to_string()))
}

/// Input schemas for the catalog tools, keyed by tool id. The core
/// catalog carries no JSON schemas yet, so the adapter owns them; when
/// `ToolDefinition.input_schema` is populated upstream, this table
/// should defer to it.
///
/// Explicit null on an optional argument is absent, uniformly:
/// the table below writes each property's value type, and the
/// post-pass at the end widens every non-required property to
/// `[type, "null"]` (and adds `null` to its `enum`), matching
/// the validator, the executor's `arg()` reads, and daemon RPC
/// opt-field reads. Required properties stay non-null. The
/// exception is `schedule_update` `name`/`maxRuns`, already
/// nullable in the table because null there clears instead of
/// meaning absent. Conditional fragments therefore speak of
/// non-null presence (`present` below), never bare `required`,
/// which JSON Schema would count a null as satisfying.
pub fn tool_input_schema(name: &str) -> Value {
    let object = |properties: Value, required: &[&str]| {
        json!({
            "type": "object",
            "properties": properties,
            "required": required,
            "additionalProperties": false,
        })
    };
    // Schema fragment: `field` present with a non-null value.
    let present = |field: &str| {
        let mut properties = serde_json::Map::new();
        properties.insert(field.to_string(), json!({ "not": { "type": "null" } }));
        json!({ "properties": properties, "required": [field] })
    };
    let present_all = |fields: &[&str]| {
        let mut properties = serde_json::Map::new();
        for field in fields {
            properties.insert(field.to_string(), json!({ "not": { "type": "null" } }));
        }
        json!({ "properties": properties, "required": fields })
    };
    let mut schema = match name {
        "create_agent" => {
            let mut schema = object(
                json!({
                    "provider": { "type": "string" },
                    "cwd": { "type": "string" },
                    "title": { "type": "string" },
                    "modeId": { "type": "string" },
                    "model": { "type": "string" },
                    "prompt": { "type": "string", "description": "Initial prompt; runs in the background when set" },
                    "workspaceId": { "type": "string", "description": "Workspace for the new agent; omission inherits the caller agent's workspace on local creation only (with serverId, omission does not inherit)" },
                    "background": { "type": "boolean", "description": "Background agent; omission inherits the caller agent's setting on local creation only (with serverId, omission does not inherit)" },
                    "autoArchive": { "type": "boolean", "description": "Archive the agent after its first terminal turn" },
                    "thinkingOptionId": { "type": "string", "description": "Thinking option for the new agent" },
                    "systemPrompt": { "type": "string", "description": "System prompt for the new agent, at most 262144 bytes (Claude/OpenCode drivers only; other providers reject it)" },
                    "providerOptions": { "type": "object", "maxProperties": agents_core::provider::MAX_PROVIDER_OPTIONS_ENTRIES, "description": "Provider options object, at most 64 entries and 262144 bytes serialized; only Claude/Codex/OpenCode consume it, other providers reject non-null values (docs/custom-providers.md)" },
                    "featureValues": { "type": "object", "maxProperties": agents_core::provider::MAX_PROVIDER_OPTIONS_ENTRIES, "description": "Legacy feature preferences, folded under providerOptions; at most 64 entries and 262144 bytes serialized" },
                    "mcpServers": { "type": "object", "maxProperties": agents_core::provider::MAX_MCP_SERVERS, "description": "MCP server configs for the new agent, at most 64 servers and 262144 bytes serialized" },
                    "serverId": { "type": "string", "description": "Connected host to create on (from list_hosts); omission selects this daemon" },
                    "notifyAgentId": { "type": "string", "description": "Local caller agent to notify durably when the remote child settles (requires serverId)" },
                    "notifyOnFinish": { "type": "boolean", "description": "Default true; false suppresses the parent finish notification" },
                    "idempotencyKey": { "type": "string", "minLength": 1, "description": "1..=256 bytes; daemon-wide creation key, a retry returns the same agent (omit prompt when set)" },
                    "images": { "type": "array", "description": "Not supported yet; non-empty is rejected" },
                    "attachments": { "type": "array", "description": "Not supported yet; non-empty is rejected" }
                }),
                &["provider", "cwd"],
            );
            // Keyed creation omits prompt (validator enforces
            // the same mutual exclusion as -32602), and a
            // durable finish watch needs the remote host it
            // observes: notifyAgentId requires serverId.
            schema["allOf"] = json!([
                { "not": present_all(&["idempotencyKey", "prompt"]) },
                { "if": present("notifyAgentId"),
                  "then": present("serverId") }
            ]);
            schema
        }
        "list_agents" => object(
            json!({
                "serverId": { "type": "string", "description": "Connected host to query (from list_hosts); omission selects this daemon" },
                "includeArchived": { "type": "boolean", "description": "Include archived agents (excluded by default)" },
                "includeBackground": { "type": "boolean", "description": "Include background agents (excluded by default)" }
            }),
            &[],
        ),
        "inspect_agent" => object(
            json!({
                "agentId": { "type": "string", "description": "Agent to inspect (from list_agents); archived/background agents inspect too" },
                "serverId": { "type": "string", "description": "Connected host owning the agent (from list_hosts); omission selects this daemon" }
            }),
            &["agentId"],
        ),
        "list_providers" => object(
            json!({
                "providerId": { "type": "string", "description": "Narrow to one provider's catalog; omission lists every provider. An unknown id is provider_unavailable" },
                "serverId": { "type": "string", "description": "Connected host to query (from list_hosts); omission selects this daemon" }
            }),
            &[],
        ),
        "agent_logs" => {
            let mut schema = object(
                json!({
                    "agentId": { "type": "string", "description": "Agent whose timeline to read (from list_agents)" },
                    "limit": { "type": "integer", "minimum": 1, "maximum": agents_core::timeline::MAX_FETCH_PAGE, "description": "Page size, default 200, 1..=1000 (CLI/RPC bound; larger is refused, never clamped)" },
                    "direction": { "type": "string", "enum": ["tail", "after", "before"], "description": "tail = most recent page (default without cursor); after/before page from cursor; a cursor alone defaults to after" },
                    "cursor": { "type": "object", "description": "Page cursor from a previous agent_logs page: {seq, epoch?, retirementCount?}; required for after/before, refused with tail", "properties": {
                        "seq": { "type": "integer", "minimum": 0 },
                        "epoch": { "type": ["string", "null"], "description": "Timeline epoch from the previous page; a stale epoch answers reset:true with a tail page" },
                        "retirementCount": { "type": ["integer", "null"], "minimum": 0 }
                    }, "required": ["seq"], "additionalProperties": false },
                    "wholeTurns": { "type": "boolean", "description": "Extend the page to whole-turn boundaries (daemon agent.logs parity)" },
                    "subagentId": { "type": "string", "description": "Provider subagent whose projected child timeline to read instead of the root (daemon agent.logs parity); omission reads the root timeline" },
                    "serverId": { "type": "string", "description": "Connected host owning the agent (from list_hosts); omission selects this daemon" }
                }),
                &["agentId"],
            );
            schema["allOf"] = json!([
                { "if": {
                      "properties": { "direction": { "enum": ["after", "before"] } },
                      "required": ["direction"]
                  },
                  "then": present("cursor") },
                { "not": {
                      "properties": {
                          "direction": { "const": "tail" },
                          "cursor": { "not": { "type": "null" } }
                      },
                      "required": ["direction", "cursor"]
                  } }
            ]);
            schema
        }
        "list_workspaces" => object(
            json!({
                "serverId": { "type": "string", "description": "Connected host to query (from list_hosts); omission selects this daemon" },
                "includeArchived": { "type": "boolean", "description": "Include archived workspaces (excluded by default)" },
                "includeBackground": { "type": "boolean", "description": "Include background workspaces (excluded by default)" }
            }),
            &[],
        ),
        "list_hosts" => object(json!({}), &[]),
        "schedule_list" => object(
            json!({
                "serverId": { "type": "string", "description": "Connected host owning the schedules (from list_hosts); omission selects this daemon" }
            }),
            &[],
        ),
        "schedule_pause" | "schedule_resume" | "schedule_delete" => object(
            json!({
                "scheduleId": { "type": "string" },
                "serverId": { "type": "string", "description": "Connected host owning the schedule (from list_hosts); omission selects this daemon" }
            }),
            &["scheduleId"],
        ),
        "schedule_update" => {
            let mut schema = object(
                json!({
                    "scheduleId": { "type": "string" },
                    "name": { "type": ["string", "null"], "description": "Display name; null clears" },
                    "prompt": { "type": "string" },
                    "cron": { "type": "string" },
                    "everyMs": { "type": "integer", "minimum": 1000, "maximum": 31622400000i64, "description": "Rolling interval cadence in milliseconds (xor cron)" },
                    "timezone": { "type": "string", "enum": UTC_ONLY_TIMEZONES, "description": "Cron timezone; UTC only (UTC, Etc/UTC, GMT, or Etc/GMT) — non-UTC timezones are not supported yet" },
                    "maxRuns": { "type": ["integer", "null"], "minimum": 0, "maximum": 4294967295u64, "description": "Run cap; null clears" },
                    "images": { "type": "array", "description": "Not supported yet; non-empty is rejected" },
                    "attachments": { "type": "array", "description": "Not supported yet; non-empty is rejected" },
                    "serverId": { "type": "string", "description": "Connected host owning the schedule (from list_hosts); omission selects this daemon" }
                }),
                &["scheduleId"],
            );
            schema["allOf"] = json!([
                { "not": present_all(&["cron", "everyMs"]) },
                { "not": present_all(&["timezone", "everyMs"]) }
            ]);
            schema
        }
        "send_agent_message" => {
            let mut schema = object(
                json!({
                    "agentId": { "type": "string" },
                    "message": { "type": "string" },
                    "serverId": { "type": "string", "description": "Connected host owning the agent (from list_hosts)" },
                    "notifyAgentId": { "type": "string", "description": "Local caller agent to notify durably when the remote child settles (requires serverId)" },
                    "notifyOnFinish": { "type": "boolean", "description": "Default true; false suppresses the parent finish notification until re-enabled" },
                    "activeTurnBehavior": { "type": "string", "enum": ["queue", "steer", "interrupt"], "description": "How to deliver relative to a running turn; default steer for agent callers, interrupt for humans" },
                    "messageId": { "type": "string", "minLength": 1, "description": "1..=256 bytes; idempotency key, a retry returns duplicate status" },
                    "images": { "type": "array", "description": "Not supported yet; non-empty is rejected" },
                    "attachments": { "type": "array", "description": "Not supported yet; non-empty is rejected" }
                }),
                &["agentId", "message"],
            );
            // Same finish-watch rule as create_agent:
            // notifyAgentId requires serverId (validator
            // enforces it as -32602, never silently ignored).
            schema["allOf"] = json!([
                { "if": present("notifyAgentId"),
                  "then": present("serverId") }
            ]);
            schema
        }
        "cancel_agent" | "archive_agent" => object(
            json!({
                "agentId": { "type": "string" },
                "serverId": { "type": "string", "description": "Connected host owning the agent (from list_hosts); omission selects this daemon" }
            }),
            &["agentId"],
        ),
        "switch_provider" => {
            let mut schema = object(
                json!({
                    "agentId": { "type": "string" },
                    "provider": { "type": "string", "description": "Target provider id" },
                    "prompt": { "type": "string", "description": "Non-empty prompt run on the target provider after the switch; exactly one of prompt/message" },
                    "model": { "type": "string" },
                    "modeId": { "type": "string" },
                    "thinkingOptionId": { "type": "string" },
                    "activeTurnBehavior": { "type": "string", "enum": ["queue", "direct", "interrupt"], "description": "Absent/direct inserts behind current-provider items; queue appends; interrupt promotes after admission" },
                    "message": { "type": "string", "description": "Alias for prompt; exactly one of prompt/message" },
                    "images": { "type": "array", "description": "Not supported yet; non-empty is rejected" },
                    "attachments": { "type": "array", "description": "Not supported yet; non-empty is rejected" },
                    "serverId": { "type": "string", "description": "Connected host owning the agent (from list_hosts); omission selects this daemon" }
                }),
                &["agentId", "provider"],
            );
            // prompt/message one-of: neither is in `required`
            // alone, exactly one must be present — both is as
            // invalid as neither (validator enforces the same
            // rule, including non-empty).
            schema["oneOf"] = json!([
                { "allOf": [present("prompt"), { "not": present("message") }] },
                { "allOf": [present("message"), { "not": present("prompt") }] }
            ]);
            schema
        }
        "list_agent_queue" => object(
            json!({
                "agentId": { "type": "string" },
                "sinceCursor": { "type": "string", "description": "Cursor from a previous list_agent_queue; when current, answers unchanged:true with no rows" },
                "serverId": { "type": "string", "description": "Connected host owning the agent (from list_hosts); omission selects this daemon" }
            }),
            &["agentId"],
        ),
        "withdraw_queued_message" => object(
            json!({
                "agentId": { "type": "string" },
                "messageId": { "type": "string", "minLength": 1, "description": "1..=256 bytes; queued message id from list_agent_queue, a dispatching row refuses" },
                "serverId": { "type": "string", "description": "Connected host owning the agent (from list_hosts); omission selects this daemon" }
            }),
            &["agentId", "messageId"],
        ),
        "promote_queued_message" => object(
            json!({
                "agentId": { "type": "string" },
                "messageId": { "type": "string", "minLength": 1, "description": "1..=256 bytes; queued message id from list_agent_queue, a dispatching row refuses" },
                "activeTurnBehavior": { "type": "string", "enum": ["steer", "interrupt"], "description": "Absent/steer enters the running turn (stays queued when the provider cannot steer); interrupt cuts it and dispatches in queue order. Provider-switch rows always promote through the switch path" },
                "serverId": { "type": "string", "description": "Connected host owning the agent (from list_hosts); omission selects this daemon" }
            }),
            &["agentId", "messageId"],
        ),
        "rewind_agent" => object(
            json!({
                "agentId": { "type": "string" },
                "messageId": { "type": "string", "minLength": 1, "description": "1..=256 bytes; timeline id of the user message to rewind to before (that message and everything after it leave the conversation)" },
                "serverId": { "type": "string", "description": "Connected host owning the agent (from list_hosts); omission selects this daemon" }
            }),
            &["agentId", "messageId"],
        ),
        "fork_agent" => object(
            json!({
                "agentId": { "type": "string" },
                "title": { "type": "string" },
                "serverId": { "type": "string", "description": "Connected host owning the agent (from list_hosts); omission selects this daemon" }
            }),
            &["agentId"],
        ),
        "create_workspace" => {
            let mut schema = object(
                json!({
                    "projectId": { "type": "string" },
                    "cwd": { "type": "string" },
                    "kind": { "type": "string", "enum": ["localCheckout", "local_checkout", "worktree", "directory"] },
                    "worktreeSlug": { "type": "string", "description": "Native worktree branch slug; with kind worktree cuts a new worktree, omission (or null) with kind worktree records an existing worktree at cwd" },
                    "refName": { "type": "string", "description": "Base/existing branch for the native worktree (requires worktreeSlug; required for action checkout/checkout-branch)" },
                    "action": { "type": "string", "enum": ["branch-off", "checkout", "checkout-branch"], "description": "Native worktree action (requires worktreeSlug); default branch-off; checkout-branch is the checkout alias the executor/RPC/CLI accept" },
                    "serverId": { "type": "string", "description": "Connected host to create on (from list_hosts)" },
                    "background": { "type": "boolean", "description": "Background workspace, hidden from default lists" },
                    "idempotencyKey": { "type": "string", "minLength": 1, "description": "1..=256 bytes; daemon-wide creation key, a retry returns the same workspace" }
                }),
                &["cwd"],
            );
            // Worktree fields are conditional (validator
            // enforces the same rules as -32602): kind
            // worktree alone records an existing worktree;
            // slug/refName/action require kind worktree, and
            // refName/action require the slug (they only
            // shape the native cut); action checkout
            // requires refName.
            schema["allOf"] = json!([
                { "if": { "anyOf": [
                      present("worktreeSlug"),
                      present("refName"),
                      present("action")
                  ] },
                  "then": { "allOf": [
                      { "properties": { "kind": { "const": "worktree" } },
                        "required": ["kind"] },
                      present("worktreeSlug")
                  ] } },
                { "if": {
                      "properties": { "action": { "enum": ["checkout", "checkout-branch"] } },
                      "required": ["action"]
                  },
                  "then": present("refName") }
            ]);
            schema
        }
        "workspace_status" => {
            let mut schema = object(
                json!({
                    "workspaceId": { "type": "string", "description": "Workspace record to snapshot (from list_workspaces; destination workspace with serverId); exactly one of workspaceId/cwd" },
                    "cwd": { "type": "string", "description": "Directory to snapshot directly; exactly one of workspaceId/cwd" },
                    "serverId": { "type": "string", "description": "Connected host owning the workspace (from list_hosts); omission selects this daemon" }
                }),
                &[],
            );
            // workspaceId|cwd one-of (daemon
            // workspace.git.status parity): neither is in
            // `required` alone, exactly one must be present
            // non-null — both is as invalid as neither
            // (validator enforces the same rule, including
            // non-empty).
            schema["oneOf"] = json!([
                { "allOf": [present("workspaceId"), { "not": present("cwd") }] },
                { "allOf": [present("cwd"), { "not": present("workspaceId") }] }
            ]);
            schema
        }
        "run_script" => object(
            json!({
                "workspaceId": { "type": "string", "description": "Workspace whose package.json script runs (destination workspace with serverId)" },
                "script": { "type": "string", "description": "Named package.json script; must exist in the manifest" },
                "serverId": { "type": "string", "description": "Connected host owning the workspace (from list_hosts); omission selects this daemon" }
            }),
            &["workspaceId", "script"],
        ),
        "schedule_create" => {
            let mut schema = object(
                json!({
                    "prompt": { "type": "string" },
                    "name": { "type": "string" },
                    "cron": { "type": "string", "description": "Five-field cron (xor everyMs)" },
                    "everyMs": { "type": "integer", "minimum": 1000, "maximum": 31622400000i64, "description": "Rolling interval cadence in milliseconds (xor cron)" },
                    "maxRuns": { "type": "integer", "minimum": 0, "maximum": 4294967295u64 },
                    "agentId": { "type": "string" },
                    "provider": { "type": "string" },
                    "cwd": { "type": "string" },
                    "model": { "type": "string" },
                    "modeId": { "type": "string" },
                    "thinkingOptionId": { "type": "string", "description": "Thinking option for each run's new agent" },
                    "title": { "type": "string", "description": "Title for each run's new agent (defaults to the schedule name)" },
                    "providerOptions": { "type": "object", "maxProperties": agents_core::provider::MAX_PROVIDER_OPTIONS_ENTRIES, "description": "Provider options for each run's new agent, at most 64 entries and 262144 bytes serialized; only Claude/Codex/OpenCode consume it, other providers reject non-null values at tick time" },
                    "featureValues": { "type": "object", "maxProperties": agents_core::provider::MAX_PROVIDER_OPTIONS_ENTRIES, "description": "Legacy feature preferences, folded under providerOptions; at most 64 entries and 262144 bytes serialized" },
                    "systemPrompt": { "type": "string", "description": "System prompt for each run's new agent, at most 262144 bytes (Claude/OpenCode drivers only; other providers reject it at run creation)" },
                    "mcpServers": { "type": "object", "maxProperties": agents_core::provider::MAX_MCP_SERVERS, "description": "MCP server configs for each run's new agent, at most 64 servers and 262144 bytes serialized" },
                    "timezone": { "type": "string", "enum": UTC_ONLY_TIMEZONES, "description": "Cron timezone; UTC only (UTC, Etc/UTC, GMT, or Etc/GMT) — non-UTC timezones are not supported yet" },
                    "images": { "type": "array", "description": "Not supported yet; non-empty is rejected" },
                    "attachments": { "type": "array", "description": "Not supported yet; non-empty is rejected" },
                    "serverId": { "type": "string", "description": "Connected host owning the schedule (from list_hosts); omission selects this daemon" }
                }),
                &["prompt"],
            );
            let new_agent_present: Vec<Value> = [
                "provider",
                "cwd",
                "model",
                "modeId",
                "thinkingOptionId",
                "title",
                "providerOptions",
                "featureValues",
                "systemPrompt",
                "mcpServers",
            ]
            .iter()
            .map(|field| present(field))
            .collect();
            schema["allOf"] = json!([
                { "oneOf": [
                    { "allOf": [present("cron"), { "not": present("everyMs") }] },
                    { "allOf": [present("everyMs"), { "not": present("cron") }] }
                ]},
                { "oneOf": [
                    { "allOf": [
                        present("agentId"),
                        { "not": { "anyOf": new_agent_present } }
                    ]},
                    { "allOf": [
                        present("provider"),
                        present("cwd"),
                        { "not": present("agentId") }
                    ]}
                ]},
                // timezone retimes a cron cadence only: with
                // everyMs (or no cadence) it would be silently
                // dropped, so it requires cron (validator
                // enforces the same rule as -32602).
                { "if": present("timezone"),
                  "then": { "allOf": [
                      present("cron"),
                      { "not": present("everyMs") }
                  ] } }
            ]);
            schema
        }
        "respond_to_permission" => {
            let mut schema = object(
                json!({
                    "agentId": { "type": "string" },
                    "requestId": { "type": "string" },
                    "behavior": { "type": "string", "enum": ["allow", "deny"], "description": "Required; omission is never consent" },
                    "selectedActionId": { "type": "string", "description": "ACP only: must name an option the request offered, on the same side as behavior; refused by drivers that cannot deliver it (Codex, OpenCode), leaving the request pending" },
                    "message": { "type": "string", "description": "Deny only; refused with behavior allow. Delivered as reject feedback where the driver has a wire shape for it (OpenCode, legacy Codex approvals); refused where it does not (ACP, current Codex approvals), leaving the request pending" },
                    "serverId": { "type": "string", "description": "Connected host owning the agent (from list_hosts); omission selects this daemon" }
                }),
                &["agentId", "requestId", "behavior"],
            );
            schema["allOf"] = json!([{
                "not": {
                    "properties": {
                        "behavior": { "const": "allow" },
                        "message": { "not": { "type": "null" } }
                    },
                    "required": ["behavior", "message"]
                }
            }]);
            schema
        }
        // Custom-catalog tools have no schema in this table:
        // advertise an open object, never a closed empty one
        // claiming no arguments are accepted. A declared
        // ToolDefinition.input_schema wins in list_tools.
        _ => json!({ "type": "object" }),
    };
    // Null-as-absent post-pass (see the fn doc): widen every
    // non-required property to accept explicit null.
    if KNOWN_TOOLS.contains(&name) {
        let required: Vec<String> = schema["required"]
            .as_array()
            .map(|fields| {
                fields
                    .iter()
                    .filter_map(|f| f.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();
        if let Some(properties) = schema["properties"].as_object_mut() {
            for (field, spec) in properties.iter_mut() {
                if required.contains(field) {
                    continue;
                }
                let Some(spec) = spec.as_object_mut() else {
                    continue;
                };
                let widened = match spec.get("type") {
                    Some(Value::String(kind)) => Some(json!([kind, "null"])),
                    Some(Value::Array(kinds))
                        if !kinds.iter().any(|k| k.as_str() == Some("null")) =>
                    {
                        let mut kinds = kinds.clone();
                        kinds.push(json!("null"));
                        Some(Value::Array(kinds))
                    }
                    _ => None,
                };
                if let Some(widened) = widened {
                    spec.insert("type".to_string(), widened);
                }
                if let Some(Value::Array(allowed)) = spec.get_mut("enum") {
                    if !allowed.iter().any(|v| v.is_null()) {
                        allowed.push(Value::Null);
                    }
                }
            }
        }
    }
    schema
}

/// Live-catalog watch state (`notifications/tools/
/// list_changed`): the signature of the catalog last
/// observed (the `tools/list` payload, so a description/
/// schema/annotation change counts, not only a name-set
/// change), whether the last refresh refused (broken
/// config: the cached list is stale even though no new
/// list can be served), and whether the client has
/// initialized (no server notification before that — a
/// change observed earlier is folded into the signature
/// and the client's first `tools/list` already sees it).
/// Shared (`Arc`) across the per-request server clones
/// `serve_stdio` dispatches on, so a change is claimed —
/// and announced — exactly once however it is observed:
/// the stdio watcher poll, a `tools/list`, or a
/// `tools/call` refresh, whichever sees it first.
struct CatalogWatch {
    signature: String,
    unavailable: bool,
    initialized: bool,
}

/// The MCP server: catalog + executor, speaking JSON-RPC 2.0.
pub struct McpServer {
    catalog: ToolCatalog,
    executor: Arc<dyn ToolExecutor>,
    watch: Arc<std::sync::Mutex<CatalogWatch>>,
    /// Serializes catalog refresh + watch noting across the
    /// stdio watcher and request handlers, so notes land in
    /// refresh order: two concurrent refreshes observing
    /// different catalogs cannot note the older one last
    /// and announce a stale intermediate state.
    catalog_refresh: Arc<tokio::sync::Mutex<()>>,
}

/// Stdio serve bounds, bundled so tests can inject a small
/// parse budget / short deadlines without a long parameter
/// list. Production values are the `MAX_STDIO_*` /
/// deadline / poll constants.
struct StdioBounds {
    max_in_flight: usize,
    byte_budget_units: u32,
    parse_budget: Arc<agents_core::parse_budget::ParseBudget>,
    writer_deadline: std::time::Duration,
    catalog_poll_interval: std::time::Duration,
    writer_queue_bytes: usize,
    max_response_bytes: usize,
}

impl StdioBounds {
    fn production() -> Self {
        StdioBounds {
            max_in_flight: MAX_STDIO_IN_FLIGHT,
            byte_budget_units: MAX_STDIO_IN_FLIGHT_BYTE_UNITS,
            parse_budget: agents_core::parse_budget::shared_parse_budget(),
            writer_deadline: STDIO_WRITER_PROGRESS_DEADLINE,
            catalog_poll_interval: CATALOG_POLL_INTERVAL,
            writer_queue_bytes: MAX_STDIO_WRITER_QUEUE_BYTES,
            max_response_bytes: MAX_STDIO_RESPONSE_BYTES,
        }
    }
}

/// How often `serve_stdio` re-fingerprints a live catalog
/// to announce `notifications/tools/list_changed` without
/// waiting for the client's next request (a client that
/// cached `tools/list` at initialize otherwise never
/// learns a policy patch shrank/grew the catalog until it
/// happens to call a tool). Matches the finish-observer
/// poll cadence; the refresh itself is a config
/// fingerprint, and an unchanged fingerprint skips the
/// parse/registry rebuild.
const CATALOG_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_secs(2);

/// The `notifications/tools/list_changed` line (no `id`:
/// a notification, never answered).
fn tools_list_changed_notification() -> String {
    serde_json::to_string(&json!({
        "jsonrpc": "2.0",
        "method": "notifications/tools/list_changed",
        "params": {},
    }))
    .unwrap_or_default()
}

/// At most this many stdio requests dispatched at once.
const MAX_STDIO_IN_FLIGHT: usize = 32;
/// Byte budget for dispatched stdio request lines, in
/// 1 MiB units ([`stdio_byte_weight`]): 128 MiB of request
/// lines in flight, however they are split across requests.
/// One maximum-size (100 MiB) line still fits alone.
const MAX_STDIO_IN_FLIGHT_BYTE_UNITS: u32 = 128;
/// No-progress deadline for one chunk of a stdio response
/// write. A client that stops reading stdout otherwise parks
/// the writer forever on a full pipe: responses queue behind
/// it, dispatched tasks block sending, and `serve_stdio`
/// never exits even after stdin closes. The deadline is per
/// 64 KiB chunk, not per response, so a large response to a
/// client that keeps reading makes progress and never trips
/// it. On expiry the writer signals close and in-flight
/// tasks are aborted instead of settling into a dead pipe.
const STDIO_WRITER_PROGRESS_DEADLINE: std::time::Duration = std::time::Duration::from_secs(30);
/// Byte budget for lines queued to (or being written by) the
/// stdio writer, matching the daemon's 64 MiB per-connection
/// outbound budget. The writer channel's count bound alone
/// (64) let 64 unbounded response strings pin memory behind a
/// slow client while their tasks had already ended and
/// released the in-flight/request-byte permits at enqueue, so
/// new requests kept dispatching into the same queue. Each
/// line now charges its length against this budget before
/// enqueue and the charge travels with the line, released
/// only after the write settles (or the queued line is
/// dropped unwritten on close). Charging is try-first for a
/// large line (see [`MAX_STDIO_WRITER_WAIT_BYTES`]): waiting
/// to charge would hold the full response in RAM outside
/// this budget, and 32 in-flight senders each holding a
/// 64 MiB line behind a full queue pinned ~2 GiB the budget
/// never accounted. A large line that cannot charge at once
/// is dropped and replaced by a small `resource_limit`
/// error; only that error (or an originally small line)
/// waits to charge, holding its in-flight permits, so
/// dispatch still backpressures instead of the queue
/// growing.
const MAX_STDIO_WRITER_QUEUE_BYTES: usize = 64 * 1024 * 1024;
/// Largest line that may wait to charge the writer byte
/// budget. One writer chunk: the senders are bounded (32
/// in-flight tasks plus the catalog watcher and the
/// reader) and a batch is at most a notification plus a
/// response, so batches waiting to charge retain at most
/// ~34 x 128 KiB outside the queue budget. A larger line
/// try-charges only; on insufficient budget it is replaced
/// by the small `resource_limit` error (null id, the same
/// trade as the over-cap replacement below) and the
/// reduced batch waits instead, so no large line is ever
/// retained waiting for budget.
const MAX_STDIO_WRITER_WAIT_BYTES: usize = 64 * 1024;
/// Largest single response/notification line accepted into
/// the writer queue: one maximum response fits the queue
/// budget alone, and anything larger is replaced by a small
/// `resource_limit` error (null id — the line is opaque at
/// the writer, and recovering the id would mean re-parsing
/// the oversize line being refused, the same trade as the
/// pre-parse budget refusal) instead of being queued or
/// truncated into invalid JSON.
const MAX_STDIO_RESPONSE_BYTES: usize = 64 * 1024 * 1024;

/// One line queued to the stdio writer. The batch charge
/// (see [`enqueue_writer_lines`]) rides on the batch's last
/// line, so it releases only after that write settles —
/// earlier lines of the batch are written first, in order,
/// while the charge still covers them. Dropping a queued
/// line unwritten (writer closed) releases it too.
struct QueuedWriterLine {
    line: String,
    _charge: Option<tokio::sync::OwnedSemaphorePermit>,
}

/// [`enqueue_writer_lines`] for a single line.
async fn enqueue_writer_line(
    tx: &tokio::sync::mpsc::Sender<QueuedWriterLine>,
    budget: &Arc<tokio::sync::Semaphore>,
    writer_queue_bytes: usize,
    max_response_bytes: usize,
    line: String,
) -> bool {
    enqueue_writer_lines(
        tx,
        budget,
        writer_queue_bytes,
        max_response_bytes,
        vec![line],
    )
    .await
}

/// Charge the batch's total length against the writer byte
/// budget, then enqueue its lines in order. The batch is
/// one request's notification(s) plus response (or a single
/// notification/error line): charging it atomically means
/// no line waits to charge while a sibling line is held
/// uncharged, and no partial charge can deadlock against a
/// sibling's wait. An over-cap line is replaced by the
/// small `resource_limit` error above before charging.
///
/// A batch containing a line over
/// [`MAX_STDIO_WRITER_WAIT_BYTES`] only try-charges: on
/// insufficient budget its largest line is
/// dropped and replaced by a small `resource_limit` error
/// instead of being retained in RAM waiting for budget the
/// queue may not free for a whole writer deadline (32 such
/// senders pinned ~2 GiB outside the budget). The reduced
/// batch — like any small batch — then waits to charge,
/// holding only small lines. Returns `false` when the
/// writer is gone. Cancel-safe while charging: if the
/// caller abandons the future (close signal) before the
/// send phase, no line is queued and any charge drops with
/// it; abandoning mid-send leaves the already-sent prefix
/// queued, as the per-line sends did before.
async fn enqueue_writer_lines(
    tx: &tokio::sync::mpsc::Sender<QueuedWriterLine>,
    budget: &Arc<tokio::sync::Semaphore>,
    writer_queue_bytes: usize,
    max_response_bytes: usize,
    mut lines: Vec<String>,
) -> bool {
    // A line larger than the whole queue budget could never
    // charge, so the effective cap never exceeds it.
    let cap = max_response_bytes.min(writer_queue_bytes).max(1);
    for line in &mut lines {
        if line.len() > cap {
            *line = error_response(
                None,
                -32603,
                &format!(
                    "resource_limit: response exceeds the {cap} byte stdio response cap; narrow the request"
                ),
            );
        }
    }
    let charge = loop {
        let total: usize = lines.iter().map(|line| line.len()).sum();
        // A batch larger than the whole budget can never
        // charge as-is; shed its largest line first. A small
        // batch over a test-injected budget below even its
        // size charges the whole budget instead, rather than
        // waiting for permits that can never exist.
        let charge = total.clamp(1, writer_queue_bytes.max(1)) as u32;
        if total <= writer_queue_bytes.max(1) {
            match budget.clone().try_acquire_many_owned(charge) {
                Ok(charge) => break charge,
                Err(tokio::sync::TryAcquireError::Closed) => return false,
                Err(tokio::sync::TryAcquireError::NoPermits) => {}
            }
        }
        let largest = lines
            .iter()
            .enumerate()
            .max_by_key(|(_, line)| line.len())
            .map(|(index, line)| (index, line.len()));
        match largest {
            // Shed the largest line and retry: the batch is
            // too large to retain waiting for budget.
            Some((index, len)) if len > MAX_STDIO_WRITER_WAIT_BYTES => {
                lines[index] = error_response(
                    None,
                    -32603,
                    &format!(
                        "resource_limit: response of {len} bytes does not fit the remaining stdio writer queue budget; narrow the request or retry"
                    ),
                );
            }
            // Small batch: wait to charge, holding only
            // small lines (bounded per sender, see
            // MAX_STDIO_WRITER_WAIT_BYTES).
            _ => {
                let Ok(charge) = budget.clone().acquire_many_owned(charge).await else {
                    return false;
                };
                break charge;
            }
        }
    };
    let last = lines.len().saturating_sub(1);
    let mut charge = Some(charge);
    for (index, line) in lines.into_iter().enumerate() {
        let queued = QueuedWriterLine {
            line,
            _charge: if index == last { charge.take() } else { None },
        };
        if tx.send(queued).await.is_err() {
            return false;
        }
    }
    true
}

/// Write one response line in chunks, each bounded by the
/// no-progress deadline (see
/// [`STDIO_WRITER_PROGRESS_DEADLINE`]).
async fn write_response_with_progress_deadline<W>(
    stdout: &mut W,
    response: &str,
    chunk_deadline: std::time::Duration,
) -> std::io::Result<()>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    use tokio::io::AsyncWriteExt as _;
    let stalled = || {
        std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "MCP stdio write stalled (client not reading)",
        )
    };
    for chunk in response.as_bytes().chunks(64 * 1024) {
        tokio::time::timeout(chunk_deadline, stdout.write_all(chunk))
            .await
            .map_err(|_| stalled())??;
    }
    tokio::time::timeout(chunk_deadline, stdout.write_all(b"\n"))
        .await
        .map_err(|_| stalled())??;
    tokio::time::timeout(chunk_deadline, stdout.flush())
        .await
        .map_err(|_| stalled())?
}

/// Weight of one request line against the byte budget:
/// whole MiB, rounded up, at least 1, never more than the
/// whole budget (a single line must always be dispatchable).
fn stdio_byte_weight(line_len: usize, budget_units: u32) -> u32 {
    let units = (line_len as u64).div_ceil(1024 * 1024).max(1);
    units.min(budget_units.max(1) as u64) as u32
}

/// Largest request-id string retained as a cancellation
/// registry key. Ids are client-chosen and normally short;
/// a longer string id still dispatches and answers normally,
/// it just cannot be cancelled by id (the registry would
/// otherwise pin a frame-sized key per buffered request).
const MAX_REQUEST_ID_BYTES: usize = 8 * 1024;

/// Cancellation registry key for one JSON-RPC request id.
/// String and integer ids are distinct (`"1"` never cancels
/// `1`), and integers above `i64::MAX` keep their own key
/// instead of wrapping.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum RequestKey {
    Str(String),
    Int(i64),
    UInt(u64),
}

/// Reader-side envelope probe: only `jsonrpc`, `method`,
/// `id`, and `params.requestId` are extracted, everything
/// else (tool arguments included) is skipped by the parser
/// without building a value tree, so a frame-sized
/// `tools/call` line is classified and registered for
/// cancellation without paying the handler's full parse in
/// the reader. Retained strings are capped (an over-cap
/// method/id reads as absent/invalid for probe purposes).
/// The skip itself is budgeted (see
/// [`MAX_ENVELOPE_PROBE_CHARGE_BYTES`]): an `IgnoredAny`
/// skip of a number-dense 100 MiB line otherwise scans the
/// whole frame in the reader, outside the dispatch parse
/// budget, and a cancellation queued behind it waits for
/// that scan. Any probe failure — malformed JSON, a batch
/// or non-object, duplicate probe fields, non-object
/// params, a non-string method/`jsonrpc`, an over-budget
/// skip — returns `None` and the line takes the normal
/// dispatch path, where `handle_request_with_budget`
/// charges the shared parse budget before parsing and
/// applies the exact envelope/notification rules; such a
/// line is simply not cancellable and a notification-shaped
/// one briefly takes the admission path before being
/// dropped (or refused pre-parse) there.
struct EnvelopeProbe {
    jsonrpc: Option<String>,
    method: Option<String>,
    /// Outer `None`: no `id` member (a notification). Inner
    /// `None`: an `id` member that is not a cancellable
    /// string/integer id (null/bool/object/array/fraction,
    /// or an over-cap string).
    id: Option<Option<RequestKey>>,
    params: Option<ParamsProbe>,
}

struct ParamsProbe {
    request_id: Option<Option<RequestKey>>,
}

// Manual `Deserialize` impls, map form only: the derive
// would also accept the seq form, so a batch array or
// `params: [123]` could probe as an envelope/cancellation
// the handler would refuse as a non-object.
impl<'de> serde::Deserialize<'de> for EnvelopeProbe {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct EnvelopeVisitor;
        impl<'de> serde::de::Visitor<'de> for EnvelopeVisitor {
            type Value = EnvelopeProbe;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a JSON-RPC envelope object")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                let mut jsonrpc = None;
                let mut method = None;
                let mut id = None;
                let mut params = None;
                while let Some(key) = map.next_key::<EnvelopeField>()? {
                    match key {
                        EnvelopeField::Jsonrpc => {
                            if jsonrpc.is_some() {
                                return Err(serde::de::Error::duplicate_field("jsonrpc"));
                            }
                            jsonrpc = Some(map.next_value::<ProbeJsonrpc>()?.0);
                        }
                        EnvelopeField::Method => {
                            if method.is_some() {
                                return Err(serde::de::Error::duplicate_field("method"));
                            }
                            method = Some(map.next_value::<ProbeMethod>()?.0);
                        }
                        EnvelopeField::Id => {
                            if id.is_some() {
                                return Err(serde::de::Error::duplicate_field("id"));
                            }
                            id = Some(map.next_value::<ProbeRequestKey>()?.0);
                        }
                        EnvelopeField::Params => {
                            if params.is_some() {
                                return Err(serde::de::Error::duplicate_field("params"));
                            }
                            params = Some(map.next_value::<ProbeParams>()?.0);
                        }
                        EnvelopeField::Unknown => {
                            map.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(EnvelopeProbe {
                    jsonrpc: jsonrpc.unwrap_or(None),
                    method: method.unwrap_or(None),
                    id: id.unwrap_or(None),
                    params: params.unwrap_or(None),
                })
            }
        }
        deserializer.deserialize_map(EnvelopeVisitor)
    }
}

enum EnvelopeField {
    Jsonrpc,
    Method,
    Id,
    Params,
    Unknown,
}

impl<'de> serde::Deserialize<'de> for EnvelopeField {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct FieldVisitor;
        impl serde::de::Visitor<'_> for FieldVisitor {
            type Value = EnvelopeField;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("an envelope field name")
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(match value {
                    "jsonrpc" => EnvelopeField::Jsonrpc,
                    "method" => EnvelopeField::Method,
                    "id" => EnvelopeField::Id,
                    "params" => EnvelopeField::Params,
                    _ => EnvelopeField::Unknown,
                })
            }
        }
        deserializer.deserialize_identifier(FieldVisitor)
    }
}

/// `params` value: an object (probed for `requestId`) or
/// null; anything else is a probe failure.
struct ProbeParams(Option<ParamsProbe>);

impl<'de> serde::Deserialize<'de> for ProbeParams {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct ParamsVisitor;
        impl<'de> serde::de::Visitor<'de> for ParamsVisitor {
            type Value = ProbeParams;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a params object or null")
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(ProbeParams(None))
            }

            fn visit_map<A>(self, map: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                params_probe_from_map(map).map(|probe| ProbeParams(Some(probe)))
            }
        }
        deserializer.deserialize_any(ParamsVisitor)
    }
}

fn params_probe_from_map<'de, A>(mut map: A) -> Result<ParamsProbe, A::Error>
where
    A: serde::de::MapAccess<'de>,
{
    let mut request_id = None;
    while let Some(key) = map.next_key::<ParamsField>()? {
        match key {
            ParamsField::RequestId => {
                if request_id.is_some() {
                    return Err(serde::de::Error::duplicate_field("requestId"));
                }
                request_id = Some(map.next_value::<ProbeRequestKey>()?.0);
            }
            ParamsField::Unknown => {
                map.next_value::<serde::de::IgnoredAny>()?;
            }
        }
    }
    Ok(ParamsProbe {
        request_id: request_id.unwrap_or(None),
    })
}

enum ParamsField {
    RequestId,
    Unknown,
}

impl<'de> serde::Deserialize<'de> for ParamsField {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct FieldVisitor;
        impl serde::de::Visitor<'_> for FieldVisitor {
            type Value = ParamsField;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a params field name")
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(match value {
                    "requestId" => ParamsField::RequestId,
                    _ => ParamsField::Unknown,
                })
            }
        }
        deserializer.deserialize_identifier(FieldVisitor)
    }
}

struct ProbeJsonrpc(Option<String>);

impl<'de> serde::Deserialize<'de> for ProbeJsonrpc {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        de_probe_jsonrpc(deserializer).map(ProbeJsonrpc)
    }
}

struct ProbeMethod(Option<String>);

impl<'de> serde::Deserialize<'de> for ProbeMethod {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        de_probe_method(deserializer).map(ProbeMethod)
    }
}

struct ProbeRequestKey(Option<Option<RequestKey>>);

impl<'de> serde::Deserialize<'de> for ProbeRequestKey {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        de_request_key(deserializer).map(ProbeRequestKey)
    }
}

/// Budget for one reader-side envelope probe, charged with
/// the parse-expansion estimator
/// (`agents_core::parse_budget::estimate_json_parse_charge`):
/// raw bytes plus a per-node token charge plus string
/// content. The estimator stops as soon as the charge
/// passes this cap (and a line longer than the cap refuses
/// on its raw length alone), so refusing an over-budget
/// probe costs a bounded prefix scan, never a full pass
/// over a 100 MiB frame. A line within the cap bounds the
/// probe's `IgnoredAny` skip work the same way — every
/// skipped token charges a node, every skipped string its
/// content, and raw length charges whitespace and scalar
/// text — so the reader classifies it in work proportional
/// to the cap and a cancellation behind it is not stuck
/// behind an unbounded skip. 16 MiB of charge admits a
/// ~8 MiB string payload or ~250k dense tokens, far past
/// any ordinary envelope; past it the line still dispatches
/// and answers normally under the shared parse budget, it
/// just cannot be cancelled by id (and a notification-shaped
/// one is dropped/refused on the dispatch path instead of
/// in the reader).
const MAX_ENVELOPE_PROBE_CHARGE_BYTES: usize = 16 * 1024 * 1024;

fn probe_envelope(line: &str) -> Option<EnvelopeProbe> {
    if agents_core::parse_budget::estimate_json_parse_charge(
        line.as_bytes(),
        MAX_ENVELOPE_PROBE_CHARGE_BYTES,
    ) > MAX_ENVELOPE_PROBE_CHARGE_BYTES
    {
        return None;
    }
    serde_json::from_str(line).ok()
}

/// A capped optional string field: absent/null and
/// over-cap strings read as `None`; a non-string value is
/// a probe failure (the dispatch path then applies the
/// envelope rules).
fn de_capped_string<'de, const CAP: usize, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct CappedString<const CAP: usize>;
    impl<'de, const CAP: usize> serde::de::Visitor<'de> for CappedString<CAP> {
        type Value = Option<String>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a string or null")
        }

        fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok((value.len() <= CAP).then(|| value.to_string()))
        }

        fn visit_string<E>(self, value: String) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok((value.len() <= CAP).then_some(value))
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(None)
        }
    }
    deserializer.deserialize_any(CappedString::<CAP>)
}

fn de_probe_jsonrpc<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    de_capped_string::<16, D>(deserializer)
}

fn de_probe_method<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    // The longest method the probe must recognize is
    // `notifications/cancelled`; anything longer is some
    // other method and need not be retained.
    de_capped_string::<64, D>(deserializer)
}

/// An `id` / `params.requestId` value as a registry key:
/// `Some(Some(key))` for a string/integer id within the
/// cap, `Some(None)` for a present but non-cancellable id.
/// Absence is the field default (`None`), never produced
/// here.
fn de_request_key<'de, D>(deserializer: D) -> Result<Option<Option<RequestKey>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct RequestKeyVisitor;
    impl<'de> serde::de::Visitor<'de> for RequestKeyVisitor {
        type Value = Option<Option<RequestKey>>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a string or integer request id")
        }

        fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(Some(
                (value.len() <= MAX_REQUEST_ID_BYTES).then(|| RequestKey::Str(value.to_string())),
            ))
        }

        fn visit_string<E>(self, value: String) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(Some(
                (value.len() <= MAX_REQUEST_ID_BYTES).then_some(RequestKey::Str(value)),
            ))
        }

        fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(Some(Some(RequestKey::Int(value))))
        }

        fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(Some(Some(match i64::try_from(value) {
                Ok(value) => RequestKey::Int(value),
                Err(_) => RequestKey::UInt(value),
            })))
        }

        fn visit_f64<E>(self, _value: f64) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            // Fractional/exponent ids are invalid envelopes
            // (the handler answers -32600); not cancellable.
            Ok(Some(None))
        }

        fn visit_bool<E>(self, _value: bool) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(Some(None))
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(Some(None))
        }

        fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
        where
            A: serde::de::SeqAccess<'de>,
        {
            while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
            Ok(Some(None))
        }

        fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
        where
            A: serde::de::MapAccess<'de>,
        {
            while map
                .next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?
                .is_some()
            {}
            Ok(Some(None))
        }
    }
    deserializer.deserialize_any(RequestKeyVisitor)
}

/// In-flight/pending requests by id, for
/// `notifications/cancelled`. Duplicate ids (a client
/// protocol violation) each get an entry and a cancel
/// aborts all of them: the client named that id, so none
/// of its responses may be sent. Each entry carries a
/// generation token so a finishing task's cleanup removes
/// only its own entry, never a newer duplicate's.
#[derive(Default)]
struct RequestRegistry {
    next_generation: u64,
    entries: std::collections::HashMap<RequestKey, Vec<RequestRegistryEntry>>,
}

struct RequestRegistryEntry {
    generation: u64,
    /// Filled in by the reader right after spawning, with
    /// no await in between, so a cancellation (processed
    /// only by the reader) never observes the placeholder.
    /// A task that finishes before the fill removes its
    /// entry via the guard and the fill then finds nothing.
    abort: Option<tokio::task::AbortHandle>,
}

type SharedRequestRegistry = Arc<std::sync::Mutex<RequestRegistry>>;

/// Removes its registry entry on drop: task completion,
/// cancellation abort, and panic all unregister, so a
/// later cancel for a completed id is a no-op and a reused
/// id registers cleanly.
struct RequestRegistryGuard {
    registry: SharedRequestRegistry,
    key: RequestKey,
    generation: u64,
}

impl Drop for RequestRegistryGuard {
    fn drop(&mut self) {
        let mut registry = self.registry.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entries) = registry.entries.get_mut(&self.key) {
            entries.retain(|entry| entry.generation != self.generation);
            if entries.is_empty() {
                registry.entries.remove(&self.key);
            }
        }
    }
}

fn register_request(registry: &SharedRequestRegistry, key: &RequestKey) -> RequestRegistryGuard {
    let mut locked = registry.lock().unwrap_or_else(|e| e.into_inner());
    let generation = locked.next_generation;
    locked.next_generation = locked.next_generation.wrapping_add(1);
    locked
        .entries
        .entry(key.clone())
        .or_default()
        .push(RequestRegistryEntry {
            generation,
            abort: None,
        });
    RequestRegistryGuard {
        registry: registry.clone(),
        key: key.clone(),
        generation,
    }
}

fn set_request_abort(
    registry: &SharedRequestRegistry,
    key: &RequestKey,
    generation: u64,
    abort: tokio::task::AbortHandle,
) {
    let mut locked = registry.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(entry) = locked
        .entries
        .get_mut(key)
        .and_then(|entries| entries.iter_mut().find(|e| e.generation == generation))
    {
        entry.abort = Some(abort);
    }
}

/// Abort every pending/in-flight request registered under
/// `key`. Unknown or already-completed ids are a no-op.
/// Aborting a pending task stops its admission (the
/// executor never runs); aborting an admitted task drops
/// the handler future, releasing its permits and
/// suppressing its response unless the response already
/// reached the writer queue. Work the handler already
/// detached (a `create_agent` initial turn, a finish
/// observer, a blocking commit thread) is a separate task
/// and is not recalled.
fn cancel_request(registry: &SharedRequestRegistry, key: &RequestKey) {
    let entries = registry
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .entries
        .remove(key)
        .unwrap_or_default();
    for entry in entries {
        if let Some(abort) = entry.abort {
            abort.abort();
        }
    }
}

impl McpServer {
    pub fn new(executor: Arc<dyn ToolExecutor>) -> Self {
        Self::with_catalog(builtin_tool_catalog(), executor)
    }

    pub fn with_catalog(catalog: ToolCatalog, executor: Arc<dyn ToolExecutor>) -> Self {
        let signature = Self::catalog_signature(&catalog);
        McpServer {
            catalog,
            executor,
            watch: Arc::new(std::sync::Mutex::new(CatalogWatch {
                signature,
                unavailable: false,
                initialized: false,
            })),
            catalog_refresh: Arc::new(tokio::sync::Mutex::new(())),
        }
    }

    /// Signature of one catalog as served: its `tools/list`
    /// payload serialized (entries are id-sorted, so the
    /// signature is order-stable).
    fn catalog_signature(catalog: &ToolCatalog) -> String {
        serde_json::to_string(&Self::list_tools_from(catalog)).unwrap_or_default()
    }

    /// Record one catalog refresh outcome; returns whether
    /// the client must be told (`notifications/tools/
    /// list_changed`). A change is a different served
    /// catalog than last observed, or a transition into /
    /// out of refusal (broken config: the cached list is
    /// stale, and recovery re-serves a list the client may
    /// have dropped when re-listing errored). Repeated
    /// refusals and unchanged catalogs announce nothing.
    /// Before `initialize` nothing is announced — the
    /// signature still advances, so the first list is
    /// current and no stale notification follows it. A
    /// static executor (`catalog_can_change` false) is
    /// never noted: its catalog cannot differ.
    fn note_catalog_refresh(&self, refresh: &Result<Option<ToolCatalog>, ToolCallError>) -> bool {
        if !self.executor.catalog_can_change() {
            return false;
        }
        let mut watch = self.watch.lock().unwrap_or_else(|e| e.into_inner());
        let changed = match refresh {
            Ok(catalog) => {
                let signature = match catalog {
                    Some(catalog) => Self::catalog_signature(catalog),
                    None => Self::catalog_signature(&self.catalog),
                };
                let changed = watch.unavailable || watch.signature != signature;
                watch.signature = signature;
                watch.unavailable = false;
                changed
            }
            Err(_) => {
                let changed = !watch.unavailable;
                watch.unavailable = true;
                changed
            }
        };
        changed && watch.initialized
    }

    /// Refresh the live catalog and note the outcome for
    /// `list_changed` announcement, serialized (see
    /// `catalog_refresh`). Returns the refresh and whether
    /// to announce.
    async fn refresh_catalog_noted(&self) -> (Result<Option<ToolCatalog>, ToolCallError>, bool) {
        let _guard = self.catalog_refresh.lock().await;
        let refresh = self.executor.refresh_catalog().await;
        let announce = self.note_catalog_refresh(&refresh);
        (refresh, announce)
    }

    /// Static catalog as a `tools/list` payload: one entry per
    /// catalog tool, sorted by id. `handle_request` asks a live
    /// executor for its current catalog first; this is the
    /// startup snapshot (and the drift-test surface).
    /// `annotations` carries the catalog's advisory
    /// `readOnlyHint`/`destructiveHint` classification
    /// (docs/mcp.md); both are always explicit, so a custom
    /// catalog tool defaults to neither hint rather than the
    /// MCP spec's destructive-by-default reading.
    pub fn list_tools(&self) -> Vec<Value> {
        Self::list_tools_from(&self.catalog)
    }

    fn list_tools_from(catalog: &ToolCatalog) -> Vec<Value> {
        catalog
            .list()
            .iter()
            .map(|t| {
                json!({
                    "name": t.id,
                    "description": t.description,
                    "inputSchema": t
                        .input_schema
                        .clone()
                        .unwrap_or_else(|| tool_input_schema(&t.id)),
                    "annotations": {
                        "readOnlyHint": t.read_only,
                        "destructiveHint": t.destructive,
                    },
                })
            })
            .collect()
    }

    /// Handle one JSON-RPC request line. Returns the response line, or
    /// `None` for notifications (an object with no `id` member),
    /// which get no reply and are never dispatched — even when
    /// the rest of the envelope is invalid. A catalog change
    /// this request observes is claimed here but its
    /// `notifications/tools/list_changed` line is dropped:
    /// embedders that can send server notifications use
    /// [`Self::handle_request_lines`] instead (the stdio
    /// server does).
    pub async fn handle_request(&self, line: &str) -> Option<String> {
        self.handle_request_with_budget(line, &agents_core::parse_budget::shared_parse_budget())
            .await
            .1
    }

    /// [`Self::handle_request`] plus any server notification
    /// lines the request triggered, in wire order
    /// (notification first, then the response): a live
    /// catalog that changed since last observed announces
    /// `notifications/tools/list_changed` ahead of the
    /// `tools/list`/`tools/call` response that observed it.
    pub async fn handle_request_lines(&self, line: &str) -> Vec<String> {
        let (notifications, response) = self
            .handle_request_with_budget(line, &agents_core::parse_budget::shared_parse_budget())
            .await;
        notifications.into_iter().chain(response).collect()
    }

    /// [`Self::handle_request`] against an explicit parse
    /// budget: `serve_stdio_bounded` injects one so tests can
    /// use a small account; production charges the shared
    /// account (see `agents_core::parse_budget`). Returns
    /// (server notification lines, response line).
    async fn handle_request_with_budget(
        &self,
        line: &str,
        parse_budget: &Arc<agents_core::parse_budget::ParseBudget>,
    ) -> (Vec<String>, Option<String>) {
        // Charge the estimated parse expansion before parsing:
        // the 100 MiB line cap and the 128 MiB dispatched-byte
        // budget bound raw lines, but a number-dense line
        // expands into a `Value` tree many times its raw size,
        // and 32 in flight multiply that. The guard is held
        // for the whole handler — raw line, parsed tree, and
        // the arguments moved into the executor are retained
        // until the response is built — and releases on every
        // return path. Refusal answers `-32603` with a null id:
        // recovering the id would mean paying the parse this
        // budget exists to bound.
        let Some(_parse_guard) = parse_budget.try_acquire_json(line.as_bytes()) else {
            return (
                Vec::new(),
                Some(error_response(
                    None,
                    -32603,
                    "resource_limit: request parse expansion exceeds the shared parse budget; retry",
                )),
            );
        };
        let mut req: Value = match serde_json::from_str(line) {
            Ok(v) => v,
            Err(_) => {
                return (
                    Vec::new(),
                    Some(error_response(
                        None,
                        -32700,
                        "Parse error: request is not valid JSON",
                    )),
                );
            }
        };
        // A notification is an object with no `id` member:
        // it never gets a reply and is never dispatched,
        // even when the rest of the envelope is invalid
        // (wrong jsonrpc, non-string method, array params,
        // unknown method, a tools/call shape). JSON-RPC
        // forbids answering notifications, and answering
        // only the invalid ones would leak which were
        // accepted. A batch/non-object has no id member to
        // claim notification status, and an object carrying
        // an invalid id (null/bool/object/array/fraction)
        // is a request with a bad id: both get -32600 below
        // with a null id.
        if req.as_object().is_some_and(|obj| !obj.contains_key("id")) {
            return (Vec::new(), None);
        }
        // Envelope validation (-32600): a batch array, a
        // non-object, a wrong/missing jsonrpc version, a
        // missing/empty/non-string method, a
        // null/bool/object/array/fractional id, or params
        // present but not an object (null and arrays
        // included) is an Invalid Request — previously
        // batches were silently dropped (client hung) and bad
        // shapes fell through to method-not-found/defaults.
        // Ids are strings (empty included) or integers;
        // extra top-level members are ignored.
        let valid_id =
            |v: &Value| v.as_str().is_some() || v.as_i64().is_some() || v.as_u64().is_some();
        let envelope_ok = req.is_object()
            && req.get("jsonrpc").and_then(|v| v.as_str()) == Some("2.0")
            && req
                .get("method")
                .and_then(|m| m.as_str())
                .is_some_and(|m| !m.is_empty())
            && req.get("id").is_none_or(valid_id)
            && req.get("params").is_none_or(|p| p.is_object());
        // Move id/method/params out of the parsed object by
        // value instead of cloning them: params (and the tool
        // arguments inside it) can be frame-sized, and a clone
        // would double the retained tree the parse guard just
        // charged for. A non-object request has no fields to
        // move and falls into the envelope refusal below.
        let (id, method, params) = match &mut req {
            Value::Object(map) => (
                map.remove("id"),
                match map.remove("method") {
                    Some(Value::String(method)) => method,
                    _ => String::new(),
                },
                map.remove("params").unwrap_or(Value::Null),
            ),
            _ => (None, String::new(), Value::Null),
        };
        if !envelope_ok {
            return (
                Vec::new(),
                Some(error_response(
                    id.filter(|v| valid_id(v)),
                    -32600,
                    "Invalid Request: expected a JSON-RPC 2.0 object with a string method, string/integer id, and object params",
                )),
            );
        }
        // Notifications returned above; a valid envelope
        // here always carries a valid id.
        if id.is_none() {
            return (Vec::new(), None);
        }
        // Server notifications this request triggers (a
        // catalog change its refresh observes), sent ahead
        // of the response.
        let mut notifications: Vec<String> = Vec::new();
        let result: Result<(Value, Option<agents_host_link::RetainedReplyGuard>), String> =
            match method.as_str() {
                // Negotiation only, no lifecycle gate: the
                // handler keeps no session state beyond the
                // catalog watch (requests dispatch concurrently),
                // so initialize is not required
                // before tools/list/tools/call/ping, may repeat,
                // and notifications/initialized is an optional
                // no-op notification. A missing/non-string/
                // unknown protocolVersion negotiates the newest
                // supported version; capabilities/clientInfo are
                // accepted and ignored. A live catalog declares
                // tools.listChanged (and this request arms the
                // announcement: no server notification is sent
                // before initialize); a static catalog declares
                // no listChanged, since its list cannot change.
                "initialize" => {
                    self.watch
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .initialized = true;
                    let client_version = params
                        .get("protocolVersion")
                        .and_then(|v| v.as_str())
                        .unwrap_or("");
                    let negotiated = if SUPPORTED_PROTOCOL_VERSIONS.contains(&client_version) {
                        client_version.to_string()
                    } else {
                        LATEST_PROTOCOL_VERSION.to_string()
                    };
                    Ok((
                        json!({
                            "protocolVersion": negotiated,
                            "capabilities": { "tools": if self.executor.catalog_can_change() {
                                json!({ "listChanged": true })
                            } else {
                                json!({})
                            } },
                            "serverInfo": { "name": MCP_SERVER_NAME, "version": MCP_SERVER_VERSION },
                        }),
                        None,
                    ))
                }
                "ping" => Ok((json!({}), None)),
                // A live executor re-fingerprints config here: a
                // policy patch since startup changes this list
                // (and the unknown-tool check below) without a
                // restart. A config that no longer parses fails
                // closed — internal error on list, `isError` on
                // call, the same refusal the executor returns —
                // never the startup catalog.
                "tools/list" => {
                    // Single page: the whole (policy-filtered)
                    // catalog fits one result and no nextCursor
                    // is ever issued, so any cursor a client
                    // sends back is unknown. Refuse it instead
                    // of ignoring it and re-serving page one,
                    // which a paging client would loop on.
                    // cursor:null is absent, like tool arguments.
                    if matches!(params.get("cursor"), Some(v) if !v.is_null()) {
                        return (
                        notifications,
                        Some(error_response(
                            id,
                            -32602,
                            "invalid params: unknown cursor (tools/list is a single page; no nextCursor is issued)",
                        )),
                    );
                    }
                    let (refresh, announce) = self.refresh_catalog_noted().await;
                    if announce {
                        notifications.push(tools_list_changed_notification());
                    }
                    match refresh {
                        Ok(Some(catalog)) => {
                            Ok((json!({ "tools": Self::list_tools_from(&catalog) }), None))
                        }
                        Ok(None) => Ok((json!({ "tools": self.list_tools() }), None)),
                        Err(e) => return (notifications, Some(error_response(id, -32603, &e.0))),
                    }
                }
                "tools/call" => {
                    let name = params
                        .get("name")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    // Arguments move out of params by value (see
                    // the envelope move above); absent arguments
                    // keep the historical empty-object default,
                    // an explicit null stays null for validation.
                    let args = match params {
                        Value::Object(mut map) => map.remove("arguments").unwrap_or(json!({})),
                        _ => json!({}),
                    };
                    let (refresh, announce) = self.refresh_catalog_noted().await;
                    if announce {
                        notifications.push(tools_list_changed_notification());
                    }
                    let catalog = match refresh {
                        Ok(catalog) => catalog,
                        Err(e) => {
                            return (
                                notifications,
                                Some(success_response(
                                    id,
                                    json!({
                                        "content": [{ "type": "text", "text": bounded_mcp_error(&e.0) }],
                                        "isError": true,
                                    }),
                                )),
                            );
                        }
                    };
                    if catalog
                        .as_ref()
                        .unwrap_or(&self.catalog)
                        .get(&name)
                        .is_none()
                    {
                        return (
                            notifications,
                            Some(error_response(
                                id,
                                -32602,
                                &format!("unknown tool '{}'", echo_capped(&name)),
                            )),
                        );
                    }
                    if let Err(e) = validate_tool_args(&name, &args) {
                        return (notifications, Some(error_response(id, -32602, &e.0)));
                    }
                    match self.executor.call_retained(&name, args).await {
                        Ok(out) => {
                            let ToolCallOutput { value, retained } = out;
                            // Pre-cap the wrap: the text copy plus
                            // structuredContent duplicates the
                            // value, so a result under the writer
                            // cap alone could wrap past it and be
                            // replaced by a null-id error after
                            // allocating ~2x. Refuse here with the
                            // id preserved, before allocating.
                            if wrapped_tools_call_len(&id, &value, MAX_STDIO_RESPONSE_BYTES)
                                .is_none()
                            {
                                Ok((
                                    json!({
                                        "content": [{ "type": "text", "text": format!("resource_limit: tool result exceeds the {MAX_STDIO_RESPONSE_BYTES} byte stdio response cap when wrapped; narrow the request") }],
                                        "isError": true,
                                    }),
                                    retained,
                                ))
                            } else {
                                // Move value into structuredContent
                                // (json! interpolation would clone
                                // the whole tree).
                                let text = serde_json::to_string(&value).unwrap_or_default();
                                let mut result = serde_json::Map::new();
                                result.insert(
                                    "content".to_string(),
                                    json!([{ "type": "text", "text": text }]),
                                );
                                result.insert("structuredContent".to_string(), value);
                                Ok((Value::Object(result), retained))
                            }
                        }
                        Err(e) => Ok((
                            json!({
                                "content": [{ "type": "text", "text": bounded_mcp_error(&e.0) }],
                                "isError": true,
                            }),
                            None,
                        )),
                    }
                }
                _ => {
                    return (
                        notifications,
                        Some(error_response(
                            id,
                            -32601,
                            &format!("method not found: '{}'", echo_capped(&method)),
                        )),
                    );
                }
            };
        match result {
            Ok((value, _retained)) => (notifications, Some(success_response(id, value))),
            Err(msg) => (notifications, Some(error_response(id, -32603, &msg))),
        }
    }

    /// Serve stdio: read newline-delimited JSON-RPC from stdin, write
    /// responses to stdout. Runs until stdin closes.
    pub async fn serve_stdio(&self) -> std::io::Result<()> {
        use tokio::io::BufReader;
        let stdin = tokio::io::stdin();
        let reader = BufReader::new(stdin);
        self.serve_stdio_inner(reader, tokio::io::stdout()).await
    }

    async fn serve_stdio_inner<R, W>(&self, reader: R, stdout: W) -> std::io::Result<()>
    where
        R: tokio::io::AsyncBufRead + Unpin + Send + 'static,
        W: tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        self.serve_stdio_bounded(reader, stdout, StdioBounds::production())
            .await
    }

    /// `serve_stdio_inner` with explicit bounds: tests inject
    /// a small parse budget, a short writer deadline, and a
    /// short catalog poll; production passes the shared
    /// budget, [`STDIO_WRITER_PROGRESS_DEADLINE`], and
    /// [`CATALOG_POLL_INTERVAL`].
    async fn serve_stdio_bounded<R, W>(
        &self,
        mut reader: R,
        mut stdout: W,
        bounds: StdioBounds,
    ) -> std::io::Result<()>
    where
        R: tokio::io::AsyncBufRead + Unpin + Send + 'static,
        W: tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        let StdioBounds {
            max_in_flight,
            byte_budget_units,
            parse_budget,
            writer_deadline,
            catalog_poll_interval,
            writer_queue_bytes,
            max_response_bytes,
        } = bounds;
        let writer_queue_bytes = writer_queue_bytes.clamp(1, tokio::sync::Semaphore::MAX_PERMITS);
        // Byte budget for the writer queue (see
        // MAX_STDIO_WRITER_QUEUE_BYTES): senders charge each
        // line's length before enqueue, the charge travels
        // with the line, and the writer releases it only
        // after the write settles.
        let writer_budget = std::sync::Arc::new(tokio::sync::Semaphore::new(writer_queue_bytes));
        // Concurrent dispatch: a long tools/call must not block
        // ping/tools/list behind it. Responses correlate by
        // JSON-RPC id, so completion order may differ from
        // request order. The reader reads lines without an
        // in-flight permit so notifications — above all
        // `notifications/cancelled` — stay readable while
        // every in-flight slot is busy; request lines spawn a
        // task that first waits for admission (the in-flight
        // semaphore below). Buffered lines (in-flight plus
        // pending admission, at most twice the in-flight
        // bound) and their bytes (the byte semaphore below)
        // stay bounded so a flooding client cannot spawn
        // unbounded tasks or pin unbounded request lines;
        // past the buffered bound the reader backpressures,
        // and a cancellation queued behind that flood waits
        // with it.
        let server = std::sync::Arc::new(McpServer {
            catalog: self.catalog.clone(),
            executor: self.executor.clone(),
            watch: self.watch.clone(),
            catalog_refresh: self.catalog_refresh.clone(),
        });
        let (tx, mut rx) = tokio::sync::mpsc::channel::<QueuedWriterLine>(64);
        // Close signal: if the client closed stdout (EPIPE on
        // write) or stopped reading it (writer progress
        // deadline) the reader must stop too — otherwise serve
        // hangs until stdin EOF (or, after EOF, on tasks
        // blocked sending into the stalled writer's channel)
        // while every response is discarded, and the process
        // never exits.
        let (close_tx, mut close_rx) = tokio::sync::watch::channel(false);
        let writer = tokio::spawn(async move {
            while let Some(queued) = rx.recv().await {
                let result = write_response_with_progress_deadline(
                    &mut stdout,
                    &queued.line,
                    writer_deadline,
                )
                .await;
                // Release the line's byte charge only now the
                // write has settled — not at enqueue, when the
                // sending task ended.
                drop(queued);
                if result.is_err() {
                    let _ = close_tx.send(true);
                    break;
                }
            }
        });
        // Live-catalog watcher: a client that cached
        // tools/list at initialize sends nothing until it
        // calls a tool, so a policy patch would otherwise go
        // unannounced until then (and a call to a just-
        // disabled tool would fail unknown with no warning).
        // Poll the executor's catalog refresh and announce
        // notifications/tools/list_changed on a claimed
        // change; the shared watch state claims each change
        // exactly once across watcher and request handlers.
        // Static executors are never polled. The watcher
        // holds a response-channel sender, so it is aborted
        // before the channel closes below; a stalled writer
        // closes it via the close signal instead of parking
        // it on a full channel.
        let catalog_watcher = if server.executor.catalog_can_change() {
            let server = server.clone();
            let tx = tx.clone();
            let writer_budget = writer_budget.clone();
            let mut close_rx = close_rx.clone();
            Some(tokio::spawn(async move {
                let mut interval = tokio::time::interval(catalog_poll_interval);
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                interval.tick().await;
                loop {
                    tokio::select! {
                        biased;
                        _ = close_rx.changed() => break,
                        _ = interval.tick() => {}
                    }
                    let (_refresh, announce) = server.refresh_catalog_noted().await;
                    if announce {
                        tokio::select! {
                            biased;
                            _ = close_rx.wait_for(|closed| *closed) => break,
                            sent = enqueue_writer_line(
                                &tx,
                                &writer_budget,
                                writer_queue_bytes,
                                max_response_bytes,
                                tools_list_changed_notification(),
                            ) => {
                                if !sent {
                                    break;
                                }
                            }
                        }
                    }
                }
            }))
        } else {
            None
        };
        let semaphore = std::sync::Arc::new(tokio::sync::Semaphore::new(max_in_flight));
        // Buffered-line bound: in-flight plus the same number
        // pending admission. A pending task holds its line
        // (charged to the byte budget) while waiting for an
        // in-flight permit, and is cancellable in that state,
        // so a cancellation behind a queued request is still
        // read and stops the queued request's admission.
        let buffered_semaphore =
            std::sync::Arc::new(tokio::sync::Semaphore::new(max_in_flight.saturating_mul(2)));
        // Byte-weighted budget over buffered request lines
        // (pending plus dispatched), in 1 MiB units. A line's
        // weight is only known once read, so the reader may
        // hold one extra line (at most the 100 MiB line cap)
        // while waiting for budget; the buffered set — line +
        // parsed value + response work in each task — stays
        // within the budget.
        let byte_semaphore =
            std::sync::Arc::new(tokio::sync::Semaphore::new(byte_budget_units as usize));
        // Pending/in-flight requests by id for
        // `notifications/cancelled` (see `cancel_request`).
        let registry: SharedRequestRegistry =
            Arc::new(std::sync::Mutex::new(RequestRegistry::default()));
        let mut tasks = tokio::task::JoinSet::new();
        let mut client_closed = false;
        loop {
            if *close_rx.borrow() {
                client_closed = true;
                break;
            }
            let line = tokio::select! {
                biased;
                _ = close_rx.changed() => {
                    client_closed = true;
                    break;
                }
                line = agents_core::line_reader::read_line_bounded(
                    &mut reader,
                    agents_core::line_reader::MAX_STDIO_LINE_BYTES,
                ) => line?,
            };
            let line = match line {
                agents_core::line_reader::BoundedLine::Line(line) => line,
                agents_core::line_reader::BoundedLine::TooLong => {
                    tokio::select! {
                        biased;
                        _ = close_rx.changed() => {
                            client_closed = true;
                            break;
                        }
                        result = agents_core::line_reader::discard_until_newline(&mut reader) => result?,
                    }
                    // Select on close: a stalled writer fills
                    // the writer byte budget, and charging this
                    // send must not park the reader past the
                    // writer's progress deadline.
                    tokio::select! {
                        biased;
                        _ = close_rx.wait_for(|closed| *closed) => {
                            client_closed = true;
                            break;
                        }
                        _ = enqueue_writer_line(
                            &tx,
                            &writer_budget,
                            writer_queue_bytes,
                            max_response_bytes,
                            error_response(None, -32700, "line exceeds 100 MiB cap"),
                        ) => {}
                    }
                    continue;
                }
                agents_core::line_reader::BoundedLine::Eof => break,
            };
            // Trim in place: cloning a frame-sized line just to
            // strip whitespace doubles its memory.
            let mut trimmed = line;
            let start = trimmed.len() - trimmed.trim_start().len();
            let end = trimmed.trim_end().len();
            if start >= end {
                continue;
            }
            trimmed.drain(..start);
            trimmed.truncate(end - start);
            // Classify in the reader (budgeted probe: method,
            // id, params.requestId only, skip work capped by
            // MAX_ENVELOPE_PROBE_CHARGE_BYTES) so notifications
            // never take an in-flight or buffered permit and
            // `notifications/cancelled` is acted on even when
            // every in-flight slot is busy. A notification is
            // dropped here exactly as the handler drops it —
            // never dispatched, never answered — and a valid
            // cancellation aborts the named pending/in-flight
            // request (unknown/completed ids are a no-op).
            // Probe failures (including an over-budget skip)
            // fall through to dispatch, where the handler
            // charges the parse budget and applies the exact
            // envelope rules.
            let request_key = match probe_envelope(&trimmed) {
                Some(probe) if probe.id.is_none() => {
                    if probe.jsonrpc.as_deref() == Some("2.0")
                        && probe.method.as_deref() == Some("notifications/cancelled")
                    {
                        if let Some(key) = probe
                            .params
                            .as_ref()
                            .and_then(|params| params.request_id.as_ref())
                            .and_then(|key| key.as_ref())
                        {
                            cancel_request(&registry, key);
                        }
                    }
                    while tasks.try_join_next().is_some() {}
                    continue;
                }
                Some(probe) => probe.id.flatten(),
                None => None,
            };
            let buffered_permit = tokio::select! {
                biased;
                _ = close_rx.changed() => {
                    client_closed = true;
                    break;
                }
                permit = buffered_semaphore.clone().acquire_owned() => {
                    permit.expect("semaphore open")
                }
            };
            let byte_permit = tokio::select! {
                biased;
                _ = close_rx.changed() => {
                    client_closed = true;
                    break;
                }
                permit = byte_semaphore
                    .clone()
                    .acquire_many_owned(stdio_byte_weight(trimmed.len(), byte_budget_units)) => {
                    permit.expect("semaphore open")
                }
            };
            let server = server.clone();
            let tx = tx.clone();
            let writer_budget = writer_budget.clone();
            let mut task_close_rx = close_rx.clone();
            let parse_budget = parse_budget.clone();
            let admission = semaphore.clone();
            // Register before spawning so the pending task is
            // cancellable while it waits for admission; the
            // abort handle is filled in right after the spawn
            // with no await in between (see
            // `RequestRegistryEntry::abort`).
            let guard = request_key
                .as_ref()
                .map(|key| register_request(&registry, key));
            let abort_target = guard
                .as_ref()
                .map(|guard| (guard.key.clone(), guard.generation));
            let abort = tasks.spawn(async move {
                let _guard = guard;
                let _buffered_permit = buffered_permit;
                let _byte_permit = byte_permit;
                // Admission: at most `max_in_flight` handlers
                // run at once. A cancellation abort drops this
                // future here, before the executor ever runs;
                // a dead writer ends the task instead of
                // admitting work nobody will read. Stdin EOF
                // alone does not stop admission — queued
                // requests still drain and answer.
                let _permit = tokio::select! {
                    biased;
                    _ = task_close_rx.wait_for(|closed| *closed) => return,
                    permit = admission.acquire_owned() => {
                        permit.expect("semaphore open")
                    }
                };
                let (notifications, response) = server
                    .handle_request_with_budget(&trimmed, &parse_budget)
                    .await;
                // Charge the batch (notification(s) plus
                // response) against the writer byte budget
                // before enqueue; the charge then travels
                // with the batch and releases after its last
                // write, so this task ending (and releasing
                // its in-flight permits) no longer frees
                // budget for unbounded queued responses. A
                // large response that cannot charge at once
                // is replaced by a small `resource_limit`
                // error rather than retained waiting (see
                // MAX_STDIO_WRITER_WAIT_BYTES); waiting to
                // charge the reduced/small batch holds the
                // in-flight permits, backpressuring dispatch.
                // A dead writer closes instead of parking
                // the task on the budget.
                let lines: Vec<String> = notifications.into_iter().chain(response).collect();
                if !lines.is_empty() {
                    tokio::select! {
                        biased;
                        _ = task_close_rx.wait_for(|closed| *closed) => {}
                        _ = enqueue_writer_lines(
                            &tx,
                            &writer_budget,
                            writer_queue_bytes,
                            max_response_bytes,
                            lines,
                        ) => {}
                    }
                }
            });
            if let Some((key, generation)) = abort_target {
                set_request_abort(&registry, &key, generation, abort);
            }
            while tasks.try_join_next().is_some() {}
        }
        if *close_rx.borrow() {
            client_closed = true;
        }
        if client_closed {
            // Nobody is reading responses; do not wait for
            // in-flight calls to settle into a dead pipe.
            tasks.abort_all();
        }
        // Drain, but keep watching the close signal: stdin
        // EOF does not mean the client is still reading. If
        // the writer stalls (progress deadline) or EPIPEs
        // while tasks are blocked sending responses or still
        // executing, abort them instead of waiting forever —
        // serve must exit bounded after stdin closes.
        while !tasks.is_empty() {
            tokio::select! {
                biased;
                _ = close_rx.changed(), if !client_closed => {
                    client_closed = true;
                    tasks.abort_all();
                }
                _ = tasks.join_next() => {}
            }
        }
        if let Some(watcher) = catalog_watcher {
            watcher.abort();
        }
        drop(tx);
        let _ = writer.await;
        Ok(())
    }
}

/// Exact serialized length of a wrapped tools/call success
/// response for `value`, or `None` past `cap`, counted
/// without allocating: the value appears twice, once as
/// structuredContent (serialized length S) and once as a
/// JSON string holding its serialization (S plus one escape
/// byte per quote/backslash in S; control characters are
/// already escaped inside S and non-ASCII passes through).
fn wrapped_tools_call_len(id: &Option<Value>, value: &Value, cap: usize) -> Option<usize> {
    struct Counter {
        count: usize,
        escapes: usize,
        cap: usize,
    }
    impl std::io::Write for Counter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.count = self.count.saturating_add(buf.len());
            self.escapes = self
                .escapes
                .saturating_add(buf.iter().filter(|b| matches!(b, b'"' | b'\\')).count());
            if self.count.saturating_mul(2).saturating_add(self.escapes) > self.cap {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "wrapped length over cap",
                ));
            }
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut counter = Counter {
        count: 0,
        escapes: 0,
        cap,
    };
    if serde_json::to_writer(&mut counter, value).is_err() {
        return None;
    }
    let id_len = agents_core::serialized_len_capped(id, cap);
    // Envelope around the two copies, with the id and both
    // copies removed:
    // {"jsonrpc":"2.0","id":,"result":{"content":[{"type":"text","text":""}],"structuredContent":}}
    const ENVELOPE: usize = 93;
    let total = ENVELOPE
        .saturating_add(id_len)
        .saturating_add(counter.count.saturating_mul(2))
        .saturating_add(counter.escapes);
    (total <= cap).then_some(total)
}

fn success_response(id: Option<Value>, result: Value) -> String {
    let mut envelope = serde_json::Map::new();
    envelope.insert("jsonrpc".to_string(), json!("2.0"));
    envelope.insert("id".to_string(), id.unwrap_or(Value::Null));
    envelope.insert("result".to_string(), result);
    serde_json::to_string(&Value::Object(envelope)).unwrap_or_default()
}

const MAX_MCP_ERROR_BYTES: usize = 8192;
fn bounded_mcp_error(message: &str) -> String {
    if message.len() <= MAX_MCP_ERROR_BYTES {
        return message.to_string();
    }
    let mut cut = MAX_MCP_ERROR_BYTES;
    while !message.is_char_boundary(cut) {
        cut -= 1;
    }
    format!("{}…", &message[..cut])
}
fn error_response(id: Option<Value>, code: i32, message: &str) -> String {
    serde_json::to_string(&json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": { "code": code, "message": bounded_mcp_error(message) },
    }))
    .unwrap_or_default()
}

/// Convenience: build a server backed by a live `AgentsCore`.
pub fn core_mcp_server(core: AgentsCore) -> McpServer {
    McpServer::new(Arc::new(CoreToolExecutor::new(core)))
}

/// Server whose catalog is filtered by the resolved core-tool
/// policy (`daemon.tools` ∩ provider `paseoTools`): disabled
/// tools are absent from `tools/list` and rejected by
/// `tools/call` as unknown.
pub fn core_mcp_server_with_policy(
    core: AgentsCore,
    policy: &agents_core::tools::ToolPolicy,
) -> McpServer {
    core_mcp_server_with_policy_and_caller(core, policy, None)
}

/// Policy-filtered server bound to a caller agent identity
/// (per-session injection passes `--caller-agent <id>`).
/// Static snapshot: registry and policy are whatever the
/// caller registered/resolved at startup. The injected
/// secondary server uses
/// [`core_mcp_server_with_live_config`] instead.
pub fn core_mcp_server_with_policy_and_caller(
    core: AgentsCore,
    policy: &agents_core::tools::ToolPolicy,
    caller_agent_id: Option<String>,
) -> McpServer {
    McpServer::with_catalog(
        agents_core::tools::builtin_tool_catalog().filtered_catalog(policy),
        Arc::new(CoreToolExecutor::new(core).with_caller_agent(caller_agent_id)),
    )
}

/// Injected/secondary server that follows `config.json`
/// live: `initial_policy` filters the catalog until the
/// first `tools/list`/`tools/call`, which fingerprints the
/// config and — on any change since startup — replaces the
/// provider registry and re-resolves the policy for
/// `provider_id` (`--provider`; `None` is global only),
/// enforced at the executor. Daemon config patches (new/
/// disabled providers, `daemon.tools`, provider
/// `agentsTools`) apply without restarting the agent
/// session that owns this server; a config that no longer
/// parses, or a provider that is no longer known, refuses
/// tools until fixed.
pub fn core_mcp_server_with_live_config(
    core: AgentsCore,
    provider_id: Option<String>,
    caller_agent_id: Option<String>,
    initial_policy: &agents_core::tools::ToolPolicy,
) -> McpServer {
    McpServer::with_catalog(
        agents_core::tools::builtin_tool_catalog().filtered_catalog(initial_policy),
        Arc::new(
            CoreToolExecutor::new(core)
                .with_caller_agent(caller_agent_id)
                .with_live_config_reload(provider_id),
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::collections::HashMap;

    /// Mock executor for unit tests: canned results per tool name.
    struct MockExecutor {
        results: HashMap<String, Value>,
    }

    #[async_trait]
    impl ToolExecutor for MockExecutor {
        async fn call(&self, name: &str, _args: Value) -> Result<Value, ToolCallError> {
            self.results
                .get(name)
                .cloned()
                .ok_or_else(|| ToolCallError(format!("mock has no result for '{name}'")))
        }
    }

    #[test]
    fn error_response_caps_huge_message() {
        let huge = "x".repeat(1_000_000);
        let out = error_response(None, -32602, &huge);
        assert!(out.len() < 9000, "{}", out.len());
        assert!(out.contains('…'));
    }

    #[test]
    fn core_errors_carry_wire_code_prefix() {
        let err = ToolCallError::from(agents_core::AgentsError::AgentNotFound("a".into()));
        assert_eq!(err.0, "agent_not_found: agent not found: a");
        let err = ToolCallError::from(agents_core::AgentsError::InvalidConfig("x".into()));
        assert!(err.0.starts_with("invalid_request: "), "{}", err.0);
        // Native-worktree branch failures carry their typed
        // codes as the prefix, same as daemon RPC / CLI.
        let err = ToolCallError::from(agents_core::AgentsError::UnknownBranch("feat".into()));
        assert_eq!(err.0, "unknown_branch: unknown branch 'feat'");
        let err = ToolCallError::from(agents_core::AgentsError::BranchAlreadyCheckedOut {
            branch: "main".into(),
            message: "already checked out".into(),
        });
        assert!(
            err.0.starts_with("branch_already_checked_out: "),
            "{}",
            err.0
        );
    }

    fn mock_server() -> McpServer {
        let mut results = HashMap::new();
        results.insert(
            "list_agents".to_string(),
            json!({ "agents": [{ "id": "agt_1", "provider": "mock", "status": "idle" }] }),
        );
        McpServer::new(Arc::new(MockExecutor { results }))
    }

    #[tokio::test]
    async fn stdio_permit_bounds_in_flight_dispatch() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        struct BlockingExecutor {
            entered: Arc<AtomicUsize>,
            in_flight: Arc<AtomicUsize>,
            max_in_flight: Arc<AtomicUsize>,
            release: tokio::sync::watch::Receiver<bool>,
        }
        #[async_trait]
        impl ToolExecutor for BlockingExecutor {
            async fn call(&self, _name: &str, _args: Value) -> Result<Value, ToolCallError> {
                self.entered.fetch_add(1, Ordering::SeqCst);
                let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                self.max_in_flight.fetch_max(now, Ordering::SeqCst);
                let mut release = self.release.clone();
                let _ = release.wait_for(|released| *released).await;
                self.in_flight.fetch_sub(1, Ordering::SeqCst);
                Ok(json!({ "ok": true }))
            }
        }

        let entered = Arc::new(AtomicUsize::new(0));
        let in_flight = Arc::new(AtomicUsize::new(0));
        let max_in_flight = Arc::new(AtomicUsize::new(0));
        let (release_tx, release_rx) = tokio::sync::watch::channel(false);
        let server = McpServer::new(Arc::new(BlockingExecutor {
            entered: entered.clone(),
            in_flight,
            max_in_flight: max_in_flight.clone(),
            release: release_rx,
        }));
        let (mut client_in, server_in) = tokio::io::duplex(64 * 1024);
        let (server_out, client_out) = tokio::io::duplex(64 * 1024);
        let serve = tokio::spawn(async move {
            server
                .serve_stdio_inner(BufReader::new(server_in), server_out)
                .await
        });
        for id in 0..40 {
            let line = json!({
                "jsonrpc": "2.0", "id": id, "method": "tools/call",
                "params": { "name": "list_agents", "arguments": {} }
            })
            .to_string();
            client_in
                .write_all(format!("{line}\n").as_bytes())
                .await
                .unwrap();
        }
        // Exactly the 32 in-flight permits dispatch; the
        // remaining lines wait pending admission (buffered,
        // cancellable) instead of entering the executor.
        for _ in 0..100 {
            if entered.load(Ordering::SeqCst) >= 32 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert_eq!(entered.load(Ordering::SeqCst), 32);
        assert_eq!(max_in_flight.load(Ordering::SeqCst), 32);
        release_tx.send(true).unwrap();
        client_in.shutdown().await.unwrap();
        let mut lines = BufReader::new(client_out).lines();
        let mut responses = 0;
        while let Some(line) = lines.next_line().await.unwrap() {
            if !line.trim().is_empty() {
                responses += 1;
            }
        }
        assert_eq!(responses, 40);
        serve.await.unwrap().unwrap();
    }

    #[test]
    fn envelope_probe_extracts_id_method_and_request_id() {
        // A request: id and method extracted, a nested
        // `arguments.requestId` is not `params.requestId`.
        let probe = probe_envelope(
            r#"{"jsonrpc":"2.0","id":"1","method":"tools/call","params":{"name":"list_agents","arguments":{"requestId":99}}}"#,
        )
        .unwrap();
        assert_eq!(probe.id, Some(Some(RequestKey::Str("1".to_string()))));
        assert_eq!(probe.method.as_deref(), Some("tools/call"));
        assert_eq!(probe.params.unwrap().request_id, None);

        // A cancellation: no id member, integer requestId —
        // distinct from the string "1" above.
        let probe = probe_envelope(
            r#"{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1,"reason":"x"}}"#,
        )
        .unwrap();
        assert_eq!(probe.id, None);
        assert_eq!(probe.jsonrpc.as_deref(), Some("2.0"));
        assert_eq!(probe.method.as_deref(), Some("notifications/cancelled"));
        assert_eq!(
            probe.params.unwrap().request_id,
            Some(Some(RequestKey::Int(1)))
        );

        // Escaped spellings decode before comparison.
        let probe = probe_envelope(
            r#"{"jsonrpc":"2.0","method":"\u006eotifications/cancelled","params":{"requestId":"a"}}"#,
        )
        .unwrap();
        assert_eq!(probe.method.as_deref(), Some("notifications/cancelled"));
        assert_eq!(
            probe.params.unwrap().request_id,
            Some(Some(RequestKey::Str("a".to_string())))
        );

        // Integer edges: u64 above i64::MAX keeps its own
        // key; fractions (and -0, which serde_json reads as
        // a float, matching the handler's invalid-id rule)
        // are present-but-invalid.
        let key = |line: &str| probe_envelope(line).unwrap().id;
        assert_eq!(key(r#"{"id":-0}"#), Some(None));
        assert_eq!(
            key(r#"{"id":18446744073709551615}"#),
            Some(Some(RequestKey::UInt(u64::MAX)))
        );
        assert_eq!(key(r#"{"id":1.5}"#), Some(None));
        assert_eq!(key(r#"{"id":null}"#), Some(None));
        assert_eq!(key(r#"{"id":true}"#), Some(None));
        assert_eq!(key(r#"{"id":{"x":1}}"#), Some(None));
        assert_eq!(key(r#"{"id":[1,2]}"#), Some(None));

        // Over-cap id/method strings are not retained.
        let long_id = format!(r#"{{"id":"{}"}}"#, "x".repeat(MAX_REQUEST_ID_BYTES + 1));
        assert_eq!(key(&long_id), Some(None));
        let long_method = format!(r#"{{"id":1,"method":"{}"}}"#, "x".repeat(65));
        assert_eq!(probe_envelope(&long_method).unwrap().method, None);

        // Probe failures fall back to dispatch: malformed,
        // batch/non-object, duplicate probe fields,
        // non-object params, non-string method.
        assert!(probe_envelope("not json").is_none());
        assert!(probe_envelope(r#"[{"id":1}]"#).is_none());
        assert!(probe_envelope(r#"{"id":1,"id":2}"#).is_none());
        assert!(probe_envelope(r#"{"id":1,"params":[1]}"#).is_none());
        assert!(probe_envelope(r#"{"id":1,"method":3}"#).is_none());
        // Seq form is not an envelope/params object.
        assert!(
            probe_envelope(r#"["2.0","notifications/cancelled",null,{"requestId":1}]"#).is_none()
        );
        assert!(probe_envelope(
            r#"{"jsonrpc":"2.0","method":"notifications/cancelled","params":[1]}"#
        )
        .is_none());
        // Escaped field names still match; deeply nested
        // arguments are skipped iteratively (the handler's
        // own parse still refuses them), not a crash.
        assert_eq!(key(r#"{"i\u0064":7}"#), Some(Some(RequestKey::Int(7))));
        let deep = format!(
            r#"{{"id":1,"params":{{"arguments":{}}}}}"#,
            "[".repeat(200) + &"]".repeat(200)
        );
        assert_eq!(
            probe_envelope(&deep).unwrap().id,
            Some(Some(RequestKey::Int(1)))
        );

        // The skip is budgeted: a number-dense unknown field
        // (top-level, inside params, or as an id array) past
        // the probe charge fails the probe instead of being
        // scanned whole in the reader — the line falls
        // through to dispatch and its parse budget. 1M zeros
        // is ~2 MiB raw but ~64 MiB of node charge.
        let dense = "0,".repeat(500_000) + "0";
        for line in [
            format!(
                r#"{{"jsonrpc":"2.0","method":"notifications/cancelled","params":{{"requestId":1}},"pad":[{}]}}"#,
                dense
            ),
            format!(
                r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"x","arguments":{{}},"pad":[{}]}}}}"#,
                dense
            ),
            format!(r#"{{"jsonrpc":"2.0","id":[{}],"method":"ping"}}"#, dense),
        ] {
            assert!(
                probe_envelope(&line).is_none(),
                "dense skip past the probe budget must fail the probe"
            );
        }
        // A string-heavy unknown field past the byte side of
        // the budget (raw + content charge) fails too.
        let padded = format!(
            r#"{{"jsonrpc":"2.0","id":1,"method":"ping","pad":"{}"}}"#,
            "x".repeat(9 * 1024 * 1024)
        );
        assert!(probe_envelope(&padded).is_none());
        // Ordinary dense arguments within the budget still
        // probe (and stay cancellable).
        let moderate = format!(
            r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"x","arguments":{{}},"pad":[{}0]}}}}"#,
            "0,".repeat(10_000)
        );
        assert_eq!(
            probe_envelope(&moderate).unwrap().id,
            Some(Some(RequestKey::Int(1)))
        );
    }

    #[tokio::test]
    async fn cancel_registry_generation_guard_keeps_newer_duplicate() {
        let registry: SharedRequestRegistry =
            Arc::new(std::sync::Mutex::new(RequestRegistry::default()));
        let key = RequestKey::Str("dup".to_string());
        let first_guard = register_request(&registry, &key);
        let mut first = tokio::spawn(std::future::pending::<()>());
        set_request_abort(
            &registry,
            &key,
            first_guard.generation,
            first.abort_handle(),
        );
        let second_guard = register_request(&registry, &key);
        let second = tokio::spawn(std::future::pending::<()>());
        set_request_abort(
            &registry,
            &key,
            second_guard.generation,
            second.abort_handle(),
        );
        // The first task finishing must not unregister the
        // newer duplicate.
        drop(first_guard);
        cancel_request(&registry, &key);
        assert!(second.await.unwrap_err().is_cancelled());
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), &mut first)
                .await
                .is_err(),
            "stale guard cleanup exposed the first task to the cancel"
        );
        first.abort();
        drop(second_guard);
        // Unknown id: no-op, no panic.
        cancel_request(&registry, &RequestKey::Int(7));
    }

    #[tokio::test]
    async fn stdio_cancelled_aborts_blocking_call_and_pending_request() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        struct BlockingExecutor {
            entered: Arc<AtomicUsize>,
            release: tokio::sync::watch::Receiver<bool>,
        }
        #[async_trait]
        impl ToolExecutor for BlockingExecutor {
            async fn call(&self, _name: &str, _args: Value) -> Result<Value, ToolCallError> {
                self.entered.fetch_add(1, Ordering::SeqCst);
                let mut release = self.release.clone();
                let _ = release.wait_for(|released| *released).await;
                Ok(json!({ "ok": true }))
            }
        }

        let entered = Arc::new(AtomicUsize::new(0));
        let (_release_tx, release_rx) = tokio::sync::watch::channel(false);
        let server = McpServer::new(Arc::new(BlockingExecutor {
            entered: entered.clone(),
            release: release_rx,
        }));
        let (mut client_in, server_in) = tokio::io::duplex(64 * 1024);
        let (server_out, client_out) = tokio::io::duplex(64 * 1024);
        // One in-flight slot: the ping behind the blocking
        // call stays pending until the call is cancelled.
        let serve = tokio::spawn(async move {
            server
                .serve_stdio_bounded(
                    BufReader::new(server_in),
                    server_out,
                    StdioBounds {
                        max_in_flight: 1,
                        ..StdioBounds::production()
                    },
                )
                .await
        });
        let mut responses = BufReader::new(client_out).lines();
        macro_rules! send {
            ($line:expr) => {
                client_in
                    .write_all(format!("{}\n", $line).as_bytes())
                    .await
                    .unwrap()
            };
        }
        send!(json!({"jsonrpc":"2.0","id":"1","method":"tools/call",
                   "params":{"name":"list_agents","arguments":{}}})
        .to_string());
        for _ in 0..200 {
            if entered.load(Ordering::SeqCst) >= 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(entered.load(Ordering::SeqCst), 1);
        send!(json!({"jsonrpc":"2.0","id":2,"method":"ping"}).to_string());
        // Integer 1 does not cancel string "1".
        send!(json!({"jsonrpc":"2.0","method":"notifications/cancelled",
                   "params":{"requestId":1}})
        .to_string());
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(150), responses.next_line())
                .await
                .is_err(),
            "integer requestId cancelled the string-id call (or the pending ping ran)"
        );
        // Cancel the pending ping (stops its admission),
        // then the blocking call (aborts it, suppresses its
        // response, frees the only in-flight permit).
        send!(json!({"jsonrpc":"2.0","method":"notifications/cancelled",
                   "params":{"requestId":2}})
        .to_string());
        send!(json!({"jsonrpc":"2.0","method":"notifications/cancelled",
                   "params":{"requestId":"1","reason":"user stopped it"}})
        .to_string());
        send!(json!({"jsonrpc":"2.0","id":3,"method":"ping"}).to_string());
        let resp: Value = serde_json::from_str(
            &tokio::time::timeout(std::time::Duration::from_secs(5), responses.next_line())
                .await
                .expect("permit was not freed by the cancellation")
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(resp["id"], json!(3), "cancelled response leaked: {resp}");
        assert!(resp.get("result").is_some(), "{resp}");
        client_in.shutdown().await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), serve)
            .await
            .expect("serve must end after stdin closes")
            .unwrap()
            .unwrap();
        // Nothing else ever answers: not the call, not the
        // pending ping.
        while let Some(line) = responses.next_line().await.unwrap() {
            assert!(line.trim().is_empty(), "extra response: {line}");
        }
        assert_eq!(entered.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn stdio_dense_unknown_notification_falls_through_and_cancel_still_lands() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        struct BlockingExecutor {
            entered: Arc<AtomicUsize>,
            release: tokio::sync::watch::Receiver<bool>,
        }
        #[async_trait]
        impl ToolExecutor for BlockingExecutor {
            async fn call(&self, _name: &str, _args: Value) -> Result<Value, ToolCallError> {
                self.entered.fetch_add(1, Ordering::SeqCst);
                let mut release = self.release.clone();
                let _ = release.wait_for(|released| *released).await;
                Ok(json!({ "ok": true }))
            }
        }

        let entered = Arc::new(AtomicUsize::new(0));
        let (_release_tx, release_rx) = tokio::sync::watch::channel(false);
        let server = McpServer::new(Arc::new(BlockingExecutor {
            entered: entered.clone(),
            release: release_rx,
        }));
        let (mut client_in, server_in) = tokio::io::duplex(256 * 1024);
        let (server_out, client_out) = tokio::io::duplex(64 * 1024);
        // One in-flight slot and a small parse budget: the
        // dense notification below cannot probe (skip past
        // the probe budget), so it takes the dispatch path
        // pending admission and is refused pre-parse by the
        // parse budget once admitted; the cancellation
        // behind it must still be read promptly and abort
        // the blocking call — previously the reader scanned
        // the whole dense unknown field before reading it.
        let serve = tokio::spawn(async move {
            server
                .serve_stdio_bounded(
                    BufReader::new(server_in),
                    server_out,
                    StdioBounds {
                        max_in_flight: 1,
                        parse_budget: agents_core::parse_budget::ParseBudget::new(200_000),
                        ..StdioBounds::production()
                    },
                )
                .await
        });
        let mut responses = BufReader::new(client_out).lines();
        client_in
            .write_all(
                b"{\"jsonrpc\":\"2.0\",\"id\":\"1\",\"method\":\"tools/call\",\"params\":{\"name\":\"list_agents\",\"arguments\":{}}}\n",
            )
            .await
            .unwrap();
        for _ in 0..200 {
            if entered.load(Ordering::SeqCst) >= 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(entered.load(Ordering::SeqCst), 1);
        // ~2 MiB raw, ~64 MiB node charge: past the probe
        // budget and past the injected parse budget.
        let dense = format!(
            "{{\"jsonrpc\":\"2.0\",\"method\":\"notifications/unknown\",\"params\":{{\"pad\":[{}0]}}}}\n",
            "0,".repeat(500_000)
        );
        client_in.write_all(dense.as_bytes()).await.unwrap();
        client_in
            .write_all(
                b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/cancelled\",\"params\":{\"requestId\":\"1\"}}\n",
            )
            .await
            .unwrap();
        client_in
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"ping\"}\n")
            .await
            .unwrap();
        // First answer: the dense line's pre-parse refusal
        // (null id), admitted only after the cancellation
        // freed the slot. Second: the ping. The cancelled
        // call never answers.
        let refusal: Value = serde_json::from_str(
            &tokio::time::timeout(std::time::Duration::from_secs(5), responses.next_line())
                .await
                .expect("dense line was not refused on the dispatch path")
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(refusal["error"]["code"], -32603, "{refusal}");
        assert!(
            refusal["error"]["message"]
                .as_str()
                .is_some_and(|m| m.starts_with("resource_limit:")),
            "{refusal}"
        );
        assert!(refusal["id"].is_null(), "{refusal}");
        let pong: Value = serde_json::from_str(
            &tokio::time::timeout(std::time::Duration::from_secs(5), responses.next_line())
                .await
                .expect("cancellation behind the dense line did not land")
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(pong["id"], json!(3), "cancelled call leaked: {pong}");
        assert!(pong.get("result").is_some(), "{pong}");
        client_in.shutdown().await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), serve)
            .await
            .expect("serve must end after stdin closes")
            .unwrap()
            .unwrap();
        while let Some(line) = responses.next_line().await.unwrap() {
            assert!(line.trim().is_empty(), "extra response: {line}");
        }
        assert_eq!(entered.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn stdio_cancelled_when_in_flight_full_admits_pending_33rd() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        struct BlockingExecutor {
            entered: Arc<AtomicUsize>,
            release: tokio::sync::watch::Receiver<bool>,
        }
        #[async_trait]
        impl ToolExecutor for BlockingExecutor {
            async fn call(&self, _name: &str, _args: Value) -> Result<Value, ToolCallError> {
                self.entered.fetch_add(1, Ordering::SeqCst);
                let mut release = self.release.clone();
                let _ = release.wait_for(|released| *released).await;
                Ok(json!({ "ok": true }))
            }
        }

        let entered = Arc::new(AtomicUsize::new(0));
        let (release_tx, release_rx) = tokio::sync::watch::channel(false);
        let server = McpServer::new(Arc::new(BlockingExecutor {
            entered: entered.clone(),
            release: release_rx,
        }));
        let (mut client_in, server_in) = tokio::io::duplex(64 * 1024);
        let (server_out, client_out) = tokio::io::duplex(64 * 1024);
        let serve = tokio::spawn(async move {
            server
                .serve_stdio_inner(BufReader::new(server_in), server_out)
                .await
        });
        let call = |id: usize| {
            json!({"jsonrpc":"2.0","id":id,"method":"tools/call",
                   "params":{"name":"list_agents","arguments":{}}})
            .to_string()
        };
        for id in 0..32 {
            client_in
                .write_all(format!("{}\n", call(id)).as_bytes())
                .await
                .unwrap();
        }
        for _ in 0..200 {
            if entered.load(Ordering::SeqCst) >= 32 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(entered.load(Ordering::SeqCst), 32);
        // The 33rd queues pending admission; the
        // cancellation behind it is still read (the reader
        // holds no in-flight permit) and frees a slot.
        client_in
            .write_all(format!("{}\n", call(32)).as_bytes())
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert_eq!(entered.load(Ordering::SeqCst), 32);
        client_in
            .write_all(
                b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/cancelled\",\"params\":{\"requestId\":0}}\n",
            )
            .await
            .unwrap();
        for _ in 0..200 {
            if entered.load(Ordering::SeqCst) >= 33 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(
            entered.load(Ordering::SeqCst),
            33,
            "cancelling one of 32 did not admit the pending 33rd"
        );
        release_tx.send(true).unwrap();
        client_in.shutdown().await.unwrap();
        let mut lines = BufReader::new(client_out).lines();
        let mut ids: Vec<i64> = Vec::new();
        while let Some(line) = lines.next_line().await.unwrap() {
            if !line.trim().is_empty() {
                let resp: Value = serde_json::from_str(&line).unwrap();
                assert!(resp.get("result").is_some(), "{resp}");
                ids.push(resp["id"].as_i64().unwrap());
            }
        }
        ids.sort_unstable();
        assert_eq!(ids, (1..=32).collect::<Vec<_>>(), "id 0 must not answer");
        serve.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn stdio_cancelled_unknown_completed_and_duplicate_ids() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        struct GatedExecutor {
            entered: Arc<AtomicUsize>,
            blocking: Arc<AtomicBool>,
            release: tokio::sync::watch::Receiver<bool>,
        }
        #[async_trait]
        impl ToolExecutor for GatedExecutor {
            async fn call(&self, _name: &str, _args: Value) -> Result<Value, ToolCallError> {
                self.entered.fetch_add(1, Ordering::SeqCst);
                if self.blocking.load(Ordering::SeqCst) {
                    let mut release = self.release.clone();
                    let _ = release.wait_for(|released| *released).await;
                }
                Ok(json!({ "ok": true }))
            }
        }

        let entered = Arc::new(AtomicUsize::new(0));
        let blocking = Arc::new(AtomicBool::new(false));
        let (release_tx, release_rx) = tokio::sync::watch::channel(false);
        let server = McpServer::new(Arc::new(GatedExecutor {
            entered: entered.clone(),
            blocking: blocking.clone(),
            release: release_rx,
        }));
        let (mut client_in, server_in) = tokio::io::duplex(64 * 1024);
        let (server_out, client_out) = tokio::io::duplex(64 * 1024);
        let serve = tokio::spawn(async move {
            server
                .serve_stdio_inner(BufReader::new(server_in), server_out)
                .await
        });
        let mut responses = BufReader::new(client_out).lines();
        macro_rules! send {
            ($line:expr) => {
                client_in
                    .write_all(format!("{}\n", $line).as_bytes())
                    .await
                    .unwrap()
            };
        }
        macro_rules! recv_id {
            () => {{
                let resp: Value = serde_json::from_str(
                    &tokio::time::timeout(std::time::Duration::from_secs(5), responses.next_line())
                        .await
                        .expect("response timed out")
                        .unwrap()
                        .unwrap(),
                )
                .unwrap();
                assert!(resp.get("result").is_some(), "{resp}");
                resp["id"].clone()
            }};
        }
        let cancelled = |request_id: Value| {
            json!({"jsonrpc":"2.0","method":"notifications/cancelled",
                   "params":{"requestId":request_id}})
            .to_string()
        };
        let call = |id: Value| {
            json!({"jsonrpc":"2.0","id":id,"method":"tools/call",
                   "params":{"name":"list_agents","arguments":{}}})
            .to_string()
        };

        // Unknown id: a no-op; the server keeps serving.
        send!(cancelled(json!("nope")));
        send!(json!({"jsonrpc":"2.0","id":1,"method":"ping"}).to_string());
        assert_eq!(recv_id!(), json!(1));

        // Completed id: cancelling after the response is a
        // no-op, and the id is not poisoned.
        send!(call(json!("done")));
        assert_eq!(recv_id!(), json!("done"));
        send!(cancelled(json!("done")));
        send!(json!({"jsonrpc":"2.0","id":2,"method":"ping"}).to_string());
        assert_eq!(recv_id!(), json!(2));

        // Duplicate ids: both blocking calls register under
        // "dup" and one cancellation aborts both. A third
        // call reusing the id afterwards registers cleanly
        // and is cancellable again. Releasing the gate at
        // the end proves none of them was merely parked:
        // any survivor would answer during the drain.
        blocking.store(true, Ordering::SeqCst);
        send!(call(json!("dup")));
        send!(call(json!("dup")));
        for _ in 0..200 {
            if entered.load(Ordering::SeqCst) >= 3 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(entered.load(Ordering::SeqCst), 3);
        send!(cancelled(json!("dup")));
        send!(call(json!("dup")));
        for _ in 0..200 {
            if entered.load(Ordering::SeqCst) >= 4 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(entered.load(Ordering::SeqCst), 4);
        send!(cancelled(json!("dup")));
        release_tx.send(true).unwrap();
        send!(json!({"jsonrpc":"2.0","id":4,"method":"ping"}).to_string());
        assert_eq!(recv_id!(), json!(4));
        client_in.shutdown().await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), serve)
            .await
            .expect("serve must end after stdin closes")
            .unwrap()
            .unwrap();
        while let Some(line) = responses.next_line().await.unwrap() {
            assert!(
                line.trim().is_empty(),
                "cancelled duplicate answered: {line}"
            );
        }
    }

    #[tokio::test]
    async fn stdio_byte_budget_bounds_buffered_request_bytes() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        assert_eq!(stdio_byte_weight(0, 128), 1);
        assert_eq!(stdio_byte_weight(1024 * 1024, 128), 1);
        assert_eq!(stdio_byte_weight(1024 * 1024 + 1, 128), 2);
        assert_eq!(stdio_byte_weight(100 * 1024 * 1024, 128), 100);
        assert_eq!(stdio_byte_weight(100 * 1024 * 1024, 4), 4, "one line fits");

        struct BlockingExecutor {
            entered: Arc<AtomicUsize>,
            release: tokio::sync::watch::Receiver<bool>,
        }
        #[async_trait]
        impl ToolExecutor for BlockingExecutor {
            async fn call(&self, _name: &str, _args: Value) -> Result<Value, ToolCallError> {
                self.entered.fetch_add(1, Ordering::SeqCst);
                let mut release = self.release.clone();
                let _ = release.wait_for(|released| *released).await;
                Ok(json!({ "ok": true }))
            }
        }

        let entered = Arc::new(AtomicUsize::new(0));
        let (release_tx, release_rx) = tokio::sync::watch::channel(false);
        let server = McpServer::new(Arc::new(BlockingExecutor {
            entered: entered.clone(),
            release: release_rx,
        }));
        let (mut client_in, server_in) = tokio::io::duplex(64 * 1024);
        let (server_out, client_out) = tokio::io::duplex(64 * 1024);
        // 4 MiB byte budget; each line is ~1.5 MiB (weight 2),
        // so exactly two dispatch while the executor blocks,
        // far under the 32 count bound.
        let serve = tokio::spawn(async move {
            server
                .serve_stdio_bounded(
                    BufReader::new(server_in),
                    server_out,
                    StdioBounds {
                        max_in_flight: 32,
                        byte_budget_units: 4,
                        ..StdioBounds::production()
                    },
                )
                .await
        });
        let pad = "x".repeat(3 * 1024 * 1024 / 2);
        let writer = tokio::spawn(async move {
            for id in 0..6 {
                let line = json!({
                    "jsonrpc": "2.0", "id": id, "method": "tools/call",
                    "params": { "name": "list_agents", "arguments": {}, "pad": pad }
                })
                .to_string();
                client_in
                    .write_all(format!("{line}\n").as_bytes())
                    .await
                    .unwrap();
            }
            client_in.shutdown().await.unwrap();
        });
        for _ in 0..200 {
            if entered.load(Ordering::SeqCst) >= 2 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert_eq!(
            entered.load(Ordering::SeqCst),
            2,
            "byte budget dispatched more"
        );
        release_tx.send(true).unwrap();
        writer.await.unwrap();
        let mut lines = BufReader::new(client_out).lines();
        let mut responses = 0;
        while let Some(line) = lines.next_line().await.unwrap() {
            if !line.trim().is_empty() {
                responses += 1;
            }
        }
        assert_eq!(responses, 6);
        serve.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn stdio_parse_budget_refuses_dense_admits_string_heavy_and_releases() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        struct CountingExecutor {
            entered: Arc<AtomicUsize>,
        }
        #[async_trait]
        impl ToolExecutor for CountingExecutor {
            async fn call(&self, _name: &str, _args: Value) -> Result<Value, ToolCallError> {
                self.entered.fetch_add(1, Ordering::SeqCst);
                Ok(json!({ "ok": true }))
            }
        }

        let entered = Arc::new(AtomicUsize::new(0));
        let server = McpServer::new(Arc::new(CountingExecutor {
            entered: entered.clone(),
        }));
        // One string-heavy line below charges ~132 KiB (raw +
        // string content); the budget fits exactly one. The
        // number-dense line of the same raw size charges
        // >2 MiB (32k nodes) and must be refused pre-parse.
        let budget = agents_core::parse_budget::ParseBudget::new(200_000);
        let (mut client_in, server_in) = tokio::io::duplex(256 * 1024);
        let (server_out, client_out) = tokio::io::duplex(64 * 1024);
        let serve_budget = budget.clone();
        let serve = tokio::spawn(async move {
            server
                .serve_stdio_bounded(
                    BufReader::new(server_in),
                    server_out,
                    StdioBounds {
                        parse_budget: serve_budget,
                        ..StdioBounds::production()
                    },
                )
                .await
        });
        let mut responses = BufReader::new(client_out).lines();
        let dense = format!(
            "{{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{{\"name\":\"list_agents\",\"arguments\":{{}},\"dense\":[{}0]}}}}",
            "0,".repeat(32 * 1024)
        );
        client_in
            .write_all(format!("{dense}\n").as_bytes())
            .await
            .unwrap();
        let resp: Value =
            serde_json::from_str(&responses.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(resp["error"]["code"], -32603, "{resp}");
        assert!(
            resp["error"]["message"]
                .as_str()
                .is_some_and(|m| m.starts_with("resource_limit:")),
            "{resp}"
        );
        assert!(resp["id"].is_null(), "refusal is pre-parse: {resp}");
        assert_eq!(
            entered.load(Ordering::SeqCst),
            0,
            "dense request reached the executor"
        );
        // String-heavy line of the same raw size passes, twice
        // in sequence: the second only fits if the first
        // request's guard was released when it finished.
        let text = format!(
            "{{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{{\"name\":\"list_agents\",\"arguments\":{{}},\"pad\":\"{}\"}}}}",
            "x".repeat(64 * 1024)
        );
        for _ in 0..2 {
            client_in
                .write_all(format!("{text}\n").as_bytes())
                .await
                .unwrap();
            let resp: Value =
                serde_json::from_str(&responses.next_line().await.unwrap().unwrap()).unwrap();
            assert!(resp.get("result").is_some(), "{resp}");
        }
        assert_eq!(entered.load(Ordering::SeqCst), 2);
        client_in.shutdown().await.unwrap();
        serve.await.unwrap().unwrap();
        assert_eq!(budget.used_bytes(), 0, "parse guard leaked");
    }

    #[tokio::test]
    async fn stdio_parse_budget_refuses_second_concurrent_dense_request() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        struct BlockingExecutor {
            entered: Arc<AtomicUsize>,
            release: tokio::sync::watch::Receiver<bool>,
        }
        #[async_trait]
        impl ToolExecutor for BlockingExecutor {
            async fn call(&self, _name: &str, _args: Value) -> Result<Value, ToolCallError> {
                self.entered.fetch_add(1, Ordering::SeqCst);
                let mut release = self.release.clone();
                let _ = release.wait_for(|released| *released).await;
                Ok(json!({ "ok": true }))
            }
        }

        let entered = Arc::new(AtomicUsize::new(0));
        let (release_tx, release_rx) = tokio::sync::watch::channel(false);
        let server = McpServer::new(Arc::new(BlockingExecutor {
            entered: entered.clone(),
            release: release_rx,
        }));
        // One dense line charges ~540 KiB; the budget fits one
        // in flight, not two. The first holds its guard for
        // the whole handler, including the executor call.
        let budget = agents_core::parse_budget::ParseBudget::new(800_000);
        let (mut client_in, server_in) = tokio::io::duplex(256 * 1024);
        let (server_out, client_out) = tokio::io::duplex(64 * 1024);
        let serve_budget = budget.clone();
        let serve = tokio::spawn(async move {
            server
                .serve_stdio_bounded(
                    BufReader::new(server_in),
                    server_out,
                    StdioBounds {
                        parse_budget: serve_budget,
                        ..StdioBounds::production()
                    },
                )
                .await
        });
        let dense = |id: u64| {
            format!(
                "{{\"jsonrpc\":\"2.0\",\"id\":{id},\"method\":\"tools/call\",\"params\":{{\"name\":\"list_agents\",\"arguments\":{{}},\"dense\":[{}0]}}}}",
                "0,".repeat(8 * 1024)
            )
        };
        client_in
            .write_all(format!("{}\n", dense(1)).as_bytes())
            .await
            .unwrap();
        for _ in 0..200 {
            if entered.load(Ordering::SeqCst) >= 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(entered.load(Ordering::SeqCst), 1);
        assert!(budget.used_bytes() > 0, "guard held during executor call");
        client_in
            .write_all(format!("{}\n", dense(2)).as_bytes())
            .await
            .unwrap();
        let mut responses = BufReader::new(client_out).lines();
        // The first response back is the second request's
        // refusal; the first is still blocked in the executor.
        let resp: Value = serde_json::from_str(
            &tokio::time::timeout(std::time::Duration::from_secs(5), responses.next_line())
                .await
                .expect("second dense request must be refused, not queued")
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(resp["error"]["code"], -32603, "{resp}");
        assert!(
            resp["error"]["message"]
                .as_str()
                .is_some_and(|m| m.starts_with("resource_limit:")),
            "{resp}"
        );
        assert_eq!(
            entered.load(Ordering::SeqCst),
            1,
            "second dense request reached the executor"
        );
        release_tx.send(true).unwrap();
        client_in.shutdown().await.unwrap();
        let resp: Value =
            serde_json::from_str(&responses.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(resp["id"], 1, "{resp}");
        assert!(resp.get("result").is_some(), "{resp}");
        serve.await.unwrap().unwrap();
        assert_eq!(budget.used_bytes(), 0, "parse guard leaked");
    }

    #[tokio::test]
    async fn serve_stdio_writer_stall_exits_bounded_after_stdin_close() {
        use tokio::io::{AsyncWriteExt, BufReader};
        // Writer that never accepts a byte: the client stopped
        // reading stdout. Responses fill the writer channel,
        // dispatched tasks block sending, and stdin then
        // closes — serve must still exit once the writer
        // progress deadline trips and aborts the tasks,
        // instead of hanging on the dead pipe forever.
        struct StalledWriter;
        impl tokio::io::AsyncWrite for StalledWriter {
            fn poll_write(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
                _buf: &[u8],
            ) -> std::task::Poll<std::io::Result<usize>> {
                std::task::Poll::Pending
            }
            fn poll_flush(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                std::task::Poll::Pending
            }
            fn poll_shutdown(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                std::task::Poll::Ready(Ok(()))
            }
        }
        let server = mock_server();
        let (mut client_in, server_in) = tokio::io::duplex(64 * 1024);
        let serve = tokio::spawn(async move {
            server
                .serve_stdio_bounded(
                    BufReader::new(server_in),
                    StalledWriter,
                    StdioBounds {
                        writer_deadline: std::time::Duration::from_millis(100),
                        ..StdioBounds::production()
                    },
                )
                .await
        });
        // More pings than the response channel + in-flight
        // bound can absorb, so tasks end up blocked sending.
        for id in 0..200 {
            client_in
                .write_all(
                    format!("{{\"jsonrpc\":\"2.0\",\"id\":{id},\"method\":\"ping\"}}\n").as_bytes(),
                )
                .await
                .unwrap();
        }
        client_in.shutdown().await.unwrap();
        let result = tokio::time::timeout(std::time::Duration::from_secs(5), serve)
            .await
            .expect("serve must exit bounded when the client stops reading")
            .unwrap();
        assert!(result.is_ok(), "{result:?}");
    }

    #[tokio::test]
    async fn writer_line_charge_held_until_queued_line_dropped() {
        // The charge is taken before enqueue and released
        // only when the queued line drops (the writer drops
        // it after the write settles): a second line of the
        // same size cannot charge while the first is queued.
        let budget = Arc::new(tokio::sync::Semaphore::new(100));
        let (tx, mut rx) = tokio::sync::mpsc::channel::<QueuedWriterLine>(4);
        assert!(
            enqueue_writer_line(&tx, &budget, 100, 100, "x".repeat(100)).await,
            "first line charges the whole budget"
        );
        assert_eq!(budget.available_permits(), 0);
        let second = tokio::spawn({
            let tx = tx.clone();
            let budget = budget.clone();
            async move { enqueue_writer_line(&tx, &budget, 100, 100, "y".repeat(100)).await }
        });
        let mut second = second;
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), &mut second)
                .await
                .is_err(),
            "second line charged while the first was still queued"
        );
        let queued = rx.recv().await.unwrap();
        assert_eq!(
            budget.available_permits(),
            0,
            "receiving the line must not release its charge"
        );
        drop(queued);
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(5), &mut second)
                .await
                .expect("second line must charge once the first drops")
                .unwrap()
        );
        assert_eq!(
            budget.available_permits(),
            0,
            "second line holds its charge"
        );
        drop(rx.recv().await.unwrap());
        assert_eq!(budget.available_permits(), 100, "charge leaked");
    }

    #[tokio::test]
    async fn writer_large_line_shed_to_error_when_budget_insufficient() {
        // A line over the wait bound only try-charges: with
        // most of the budget held by a queued line, the next
        // large line must not wait (retaining its full
        // length in RAM outside the budget) — it is dropped
        // at once and replaced by a small `resource_limit`
        // error, which charges the remaining budget.
        let budget = Arc::new(tokio::sync::Semaphore::new(200_000));
        let (tx, mut rx) = tokio::sync::mpsc::channel::<QueuedWriterLine>(4);
        assert!(
            enqueue_writer_line(&tx, &budget, 200_000, 200_000, "x".repeat(150_000)).await,
            "first line charges most of the budget"
        );
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_secs(1),
                enqueue_writer_line(&tx, &budget, 200_000, 200_000, "y".repeat(100_000)),
            )
            .await
            .expect("large line must shed, not wait for budget"),
            "replacement error enqueues"
        );
        let first = rx.recv().await.unwrap();
        assert_eq!(first.line.len(), 150_000);
        let second = rx.recv().await.unwrap();
        assert!(
            second.line.len() <= MAX_STDIO_WRITER_WAIT_BYTES,
            "shed line queued at {} bytes",
            second.line.len()
        );
        let resp: Value = serde_json::from_str(&second.line).unwrap();
        assert_eq!(resp["error"]["code"], -32603, "{resp}");
        assert!(
            resp["error"]["message"]
                .as_str()
                .is_some_and(|m| m.starts_with("resource_limit:")),
            "{resp}"
        );
        assert!(resp["id"].is_null(), "{resp}");
        drop(first);
        drop(second);
        assert_eq!(budget.available_permits(), 200_000, "charge leaked");
    }

    #[tokio::test]
    async fn writer_batch_notification_survives_shed_large_response() {
        // The batch charges atomically: a `list_changed`
        // notification ahead of a large response that cannot
        // charge is still delivered, in order, ahead of the
        // small `resource_limit` error replacing the
        // response — the notification neither waits holding
        // the response uncharged nor is shed with it.
        let budget = Arc::new(tokio::sync::Semaphore::new(200_000));
        let (tx, mut rx) = tokio::sync::mpsc::channel::<QueuedWriterLine>(4);
        assert!(enqueue_writer_line(&tx, &budget, 200_000, 200_000, "x".repeat(150_000)).await);
        let notification = tools_list_changed_notification();
        assert!(tokio::time::timeout(
            std::time::Duration::from_secs(1),
            enqueue_writer_lines(
                &tx,
                &budget,
                200_000,
                200_000,
                vec![notification.clone(), "z".repeat(100_000)],
            ),
        )
        .await
        .expect("batch must shed the large line, not wait for budget"));
        let queued: Vec<QueuedWriterLine> = vec![
            rx.recv().await.unwrap(),
            rx.recv().await.unwrap(),
            rx.recv().await.unwrap(),
        ];
        assert_eq!(queued[0].line.len(), 150_000);
        assert_eq!(queued[1].line, notification);
        let resp: Value = serde_json::from_str(&queued[2].line).unwrap();
        assert_eq!(resp["error"]["code"], -32603, "{resp}");
        assert!(
            resp["error"]["message"]
                .as_str()
                .is_some_and(|m| m.starts_with("resource_limit:")),
            "{resp}"
        );
        drop(queued);
        assert_eq!(budget.available_permits(), 200_000, "charge leaked");
    }

    #[tokio::test]
    async fn stdio_gated_writer_full_budget_sheds_next_large_response() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use tokio::io::{AsyncWriteExt, BufReader};

        struct PadExecutor {
            entered: Arc<AtomicUsize>,
        }
        #[async_trait]
        impl ToolExecutor for PadExecutor {
            async fn call(&self, _name: &str, _args: Value) -> Result<Value, ToolCallError> {
                self.entered.fetch_add(1, Ordering::SeqCst);
                Ok(json!({ "pad": "x".repeat(70_000) }))
            }
        }
        // Writer gated shut until the test opens it: the
        // first large response charges the whole queue
        // budget and cannot drain, so the second large
        // response cannot charge. It must be shed to a
        // small `resource_limit` error instead of waiting
        // with its full line retained outside the budget.
        struct GatedWriter {
            open: Arc<AtomicBool>,
            waker: Arc<std::sync::Mutex<Option<std::task::Waker>>>,
            written: Arc<std::sync::Mutex<Vec<u8>>>,
        }
        impl tokio::io::AsyncWrite for GatedWriter {
            fn poll_write(
                self: std::pin::Pin<&mut Self>,
                cx: &mut std::task::Context<'_>,
                buf: &[u8],
            ) -> std::task::Poll<std::io::Result<usize>> {
                if !self.open.load(Ordering::SeqCst) {
                    *self.waker.lock().unwrap() = Some(cx.waker().clone());
                    return std::task::Poll::Pending;
                }
                self.written.lock().unwrap().extend_from_slice(buf);
                std::task::Poll::Ready(Ok(buf.len()))
            }
            fn poll_flush(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                std::task::Poll::Ready(Ok(()))
            }
            fn poll_shutdown(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                std::task::Poll::Ready(Ok(()))
            }
        }

        let request = |id: usize| {
            json!({
                "jsonrpc": "2.0", "id": format!("req-{id}"), "method": "tools/call",
                "params": { "name": "list_agents", "arguments": {} }
            })
            .to_string()
        };
        // Measure one response line, then size the queue
        // budget to hold exactly one of them.
        let probe = McpServer::new(Arc::new(PadExecutor {
            entered: Arc::new(AtomicUsize::new(0)),
        }));
        let line_len = probe.handle_request(&request(0)).await.unwrap().len();
        assert!(line_len > MAX_STDIO_WRITER_WAIT_BYTES, "{line_len}");

        let entered = Arc::new(AtomicUsize::new(0));
        let server = McpServer::new(Arc::new(PadExecutor {
            entered: entered.clone(),
        }));
        let open = Arc::new(AtomicBool::new(false));
        let waker = Arc::new(std::sync::Mutex::new(None));
        let written = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (mut client_in, server_in) = tokio::io::duplex(64 * 1024);
        let (gate_open, gate_waker, gate_written) = (open.clone(), waker.clone(), written.clone());
        let serve = tokio::spawn(async move {
            server
                .serve_stdio_bounded(
                    BufReader::new(server_in),
                    GatedWriter {
                        open,
                        waker,
                        written,
                    },
                    StdioBounds {
                        max_in_flight: 2,
                        writer_queue_bytes: line_len,
                        max_response_bytes: 4 * line_len,
                        ..StdioBounds::production()
                    },
                )
                .await
        });
        for id in 0..2 {
            client_in
                .write_all(format!("{}\n", request(id)).as_bytes())
                .await
                .unwrap();
        }
        for _ in 0..200 {
            if entered.load(Ordering::SeqCst) >= 2 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(entered.load(Ordering::SeqCst), 2);
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        assert!(
            gate_written.lock().unwrap().is_empty(),
            "writer gate leaked"
        );
        // Open the gate: the charged response writes and
        // releases the budget, then the shed response's
        // small error charges and writes.
        gate_open.store(true, Ordering::SeqCst);
        if let Some(waker) = gate_waker.lock().unwrap().take() {
            waker.wake();
        }
        client_in.shutdown().await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), serve)
            .await
            .expect("serve must drain once the writer opens")
            .unwrap()
            .unwrap();
        let written = gate_written.lock().unwrap();
        let lines: Vec<&str> = std::str::from_utf8(&written)
            .unwrap()
            .lines()
            .filter(|line| !line.trim().is_empty())
            .collect();
        assert_eq!(lines.len(), 2, "{lines:?}");
        let first: Value = serde_json::from_str(lines[0]).unwrap();
        let first_text: Value =
            serde_json::from_str(first["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(
            first_text["pad"].as_str().map(str::len),
            Some(70_000),
            "first line must be the charged large response"
        );
        assert!(
            lines[1].len() <= MAX_STDIO_WRITER_WAIT_BYTES,
            "shed response written at {} bytes",
            lines[1].len()
        );
        let second: Value = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(second["error"]["code"], -32603, "{second}");
        assert!(
            second["error"]["message"]
                .as_str()
                .is_some_and(|m| m.starts_with("resource_limit:")),
            "{second}"
        );
        assert!(second["id"].is_null(), "{second}");
    }

    #[tokio::test]
    async fn stdio_writer_byte_budget_backpressures_dispatch_until_write() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use tokio::io::{AsyncWriteExt, BufReader};

        struct PadExecutor {
            entered: Arc<AtomicUsize>,
        }
        #[async_trait]
        impl ToolExecutor for PadExecutor {
            async fn call(&self, _name: &str, _args: Value) -> Result<Value, ToolCallError> {
                self.entered.fetch_add(1, Ordering::SeqCst);
                Ok(json!({ "pad": "x".repeat(500) }))
            }
        }
        // Writer gated shut until the test opens it: queued
        // responses cannot drain, so the byte budget — not
        // the channel count — must stop further dispatch.
        struct GatedWriter {
            open: Arc<AtomicBool>,
            waker: Arc<std::sync::Mutex<Option<std::task::Waker>>>,
            written: Arc<std::sync::Mutex<Vec<u8>>>,
        }
        impl tokio::io::AsyncWrite for GatedWriter {
            fn poll_write(
                self: std::pin::Pin<&mut Self>,
                cx: &mut std::task::Context<'_>,
                buf: &[u8],
            ) -> std::task::Poll<std::io::Result<usize>> {
                if !self.open.load(Ordering::SeqCst) {
                    *self.waker.lock().unwrap() = Some(cx.waker().clone());
                    return std::task::Poll::Pending;
                }
                self.written.lock().unwrap().extend_from_slice(buf);
                std::task::Poll::Ready(Ok(buf.len()))
            }
            fn poll_flush(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                std::task::Poll::Ready(Ok(()))
            }
            fn poll_shutdown(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                std::task::Poll::Ready(Ok(()))
            }
        }

        let request = |id: usize| {
            json!({
                "jsonrpc": "2.0", "id": format!("req-{id:02}"), "method": "tools/call",
                "params": { "name": "list_agents", "arguments": {} }
            })
            .to_string()
        };
        // Measure one response line, then size the queue
        // budget to hold exactly two of them.
        let probe = McpServer::new(Arc::new(PadExecutor {
            entered: Arc::new(AtomicUsize::new(0)),
        }));
        let line_len = probe.handle_request(&request(0)).await.unwrap().len();

        let entered = Arc::new(AtomicUsize::new(0));
        let server = McpServer::new(Arc::new(PadExecutor {
            entered: entered.clone(),
        }));
        let open = Arc::new(AtomicBool::new(false));
        let waker = Arc::new(std::sync::Mutex::new(None));
        let written = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (mut client_in, server_in) = tokio::io::duplex(64 * 1024);
        let (gate_open, gate_waker, gate_written) = (open.clone(), waker.clone(), written.clone());
        let serve = tokio::spawn(async move {
            server
                .serve_stdio_bounded(
                    BufReader::new(server_in),
                    GatedWriter {
                        open,
                        waker,
                        written,
                    },
                    StdioBounds {
                        max_in_flight: 2,
                        writer_queue_bytes: 2 * line_len,
                        max_response_bytes: 4 * line_len,
                        ..StdioBounds::production()
                    },
                )
                .await
        });
        for id in 0..8 {
            client_in
                .write_all(format!("{}\n", request(id)).as_bytes())
                .await
                .unwrap();
        }
        // Two responses charge the whole queue budget (one
        // being written, one queued) and their tasks end;
        // the next two dispatch and block charging, holding
        // both in-flight permits. Dispatch then stalls:
        // before the byte charge, all eight enqueued into
        // the count-64 channel and released their permits.
        for _ in 0..200 {
            if entered.load(Ordering::SeqCst) >= 4 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        assert_eq!(
            entered.load(Ordering::SeqCst),
            4,
            "writer queue bytes did not backpressure dispatch"
        );
        // Open the gate: writes settle, charges release, the
        // rest dispatch and answer.
        gate_open.store(true, Ordering::SeqCst);
        if let Some(waker) = gate_waker.lock().unwrap().take() {
            waker.wake();
        }
        client_in.shutdown().await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), serve)
            .await
            .expect("serve must drain once the writer opens")
            .unwrap()
            .unwrap();
        assert_eq!(entered.load(Ordering::SeqCst), 8);
        let written = gate_written.lock().unwrap();
        let mut ids: Vec<String> = String::from_utf8_lossy(&written)
            .lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| {
                let resp: Value = serde_json::from_str(line).unwrap();
                assert!(resp.get("result").is_some(), "{resp}");
                resp["id"].as_str().unwrap().to_string()
            })
            .collect();
        ids.sort();
        assert_eq!(ids.len(), 8, "{ids:?}");
        assert_eq!(ids[0], "req-00");
        assert_eq!(ids[7], "req-07");
    }

    #[test]
    fn wrapped_tools_call_len_matches_actual_and_caps() {
        for value in [
            json!({"pad": "x".repeat(100)}),
            json!({"q": "\"\\\\\n\u{1}é"}),
            json!([1, "two", null, true]),
        ] {
            let id = Some(json!("req-1"));
            let actual = success_response(
                id.clone(),
                json!({
                    "content": [{ "type": "text", "text": serde_json::to_string(&value).unwrap() }],
                    "structuredContent": value.clone(),
                }),
            )
            .len();
            assert_eq!(
                wrapped_tools_call_len(&id, &value, usize::MAX),
                Some(actual)
            );
            assert_eq!(wrapped_tools_call_len(&id, &value, actual), Some(actual));
            assert_eq!(wrapped_tools_call_len(&id, &value, actual - 1), None);
        }
    }

    #[tokio::test]
    async fn stdio_oversize_response_replaced_by_resource_limit_error() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        struct PadExecutor;
        #[async_trait]
        impl ToolExecutor for PadExecutor {
            async fn call(&self, _name: &str, _args: Value) -> Result<Value, ToolCallError> {
                Ok(json!({ "pad": "x".repeat(4096) }))
            }
        }
        let server = McpServer::new(Arc::new(PadExecutor));
        let (mut client_in, server_in) = tokio::io::duplex(64 * 1024);
        let (server_out, client_out) = tokio::io::duplex(64 * 1024);
        let serve = tokio::spawn(async move {
            server
                .serve_stdio_bounded(
                    BufReader::new(server_in),
                    server_out,
                    StdioBounds {
                        writer_queue_bytes: 8192,
                        max_response_bytes: 1024,
                        ..StdioBounds::production()
                    },
                )
                .await
        });
        let mut responses = BufReader::new(client_out).lines();
        client_in
            .write_all(
                b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"list_agents\",\"arguments\":{}}}\n",
            )
            .await
            .unwrap();
        let line = responses.next_line().await.unwrap().unwrap();
        assert!(
            line.len() <= 1024,
            "oversize line queued: {} bytes",
            line.len()
        );
        let resp: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(resp["error"]["code"], -32603, "{resp}");
        assert!(
            resp["error"]["message"]
                .as_str()
                .is_some_and(|m| m.starts_with("resource_limit:")),
            "{resp}"
        );
        assert!(resp["id"].is_null(), "{resp}");
        // The queue is not poisoned: a normal response still
        // charges, writes, and releases.
        client_in
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"ping\"}\n")
            .await
            .unwrap();
        let resp: Value =
            serde_json::from_str(&responses.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(resp["id"], 2, "{resp}");
        assert!(resp.get("result").is_some(), "{resp}");
        client_in.shutdown().await.unwrap();
        serve.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn stdio_writer_progress_deadline_is_per_chunk_not_per_response() {
        // Accepts one 64 KiB chunk every 60 ms: a 256 KiB
        // response takes ~240 ms total, past the 100 ms
        // deadline, but each chunk makes progress inside it.
        struct SlowWriter {
            next_ready: Option<std::time::Instant>,
            written: usize,
        }
        impl tokio::io::AsyncWrite for SlowWriter {
            fn poll_write(
                mut self: std::pin::Pin<&mut Self>,
                cx: &mut std::task::Context<'_>,
                buf: &[u8],
            ) -> std::task::Poll<std::io::Result<usize>> {
                if let Some(ready) = self.next_ready {
                    let now = std::time::Instant::now();
                    if now < ready {
                        let waker = cx.waker().clone();
                        let wait = ready - now;
                        tokio::spawn(async move {
                            tokio::time::sleep(wait).await;
                            waker.wake();
                        });
                        return std::task::Poll::Pending;
                    }
                }
                let n = buf.len().min(64 * 1024);
                self.written += n;
                self.next_ready =
                    Some(std::time::Instant::now() + std::time::Duration::from_millis(60));
                std::task::Poll::Ready(Ok(n))
            }
            fn poll_flush(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                std::task::Poll::Ready(Ok(()))
            }
            fn poll_shutdown(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                std::task::Poll::Ready(Ok(()))
            }
        }
        let mut writer = SlowWriter {
            next_ready: None,
            written: 0,
        };
        let response = "x".repeat(256 * 1024);
        write_response_with_progress_deadline(
            &mut writer,
            &response,
            std::time::Duration::from_millis(100),
        )
        .await
        .expect("progressing writer must not trip the per-chunk deadline");
        assert_eq!(writer.written, response.len() + 1);
    }

    #[test]
    fn explicit_null_optional_args_are_absent_matrix() {
        // Every optional argument of every known tool:
        // schema advertises [type, "null"] (enum gains null
        // too) and the validator accepts an explicit null on
        // a valid base call — null is absent, matching the
        // executor and daemon RPC opt-field reads. Required
        // arguments stay non-null in schema and validator.
        // The only validator refusals are the conditional-
        // required fields whose null-as-absent leaves the
        // call without a required alternative (switch
        // message with no prompt; schedule_create agentId /
        // cron with no provider+cwd / everyMs) — refused as
        // missing-required, never as a type error.
        let bases: Vec<(&str, Value)> = vec![
            ("create_agent", json!({ "provider": "mock", "cwd": "/tmp" })),
            ("list_agents", json!({})),
            ("inspect_agent", json!({ "agentId": "a" })),
            ("list_providers", json!({})),
            ("agent_logs", json!({ "agentId": "a" })),
            (
                "send_agent_message",
                json!({ "agentId": "a", "message": "hi" }),
            ),
            ("cancel_agent", json!({ "agentId": "a" })),
            ("archive_agent", json!({ "agentId": "a" })),
            (
                "switch_provider",
                json!({ "agentId": "a", "provider": "mock2", "message": "go" }),
            ),
            ("list_agent_queue", json!({ "agentId": "a" })),
            (
                "withdraw_queued_message",
                json!({ "agentId": "a", "messageId": "m" }),
            ),
            (
                "promote_queued_message",
                json!({ "agentId": "a", "messageId": "m" }),
            ),
            ("rewind_agent", json!({ "agentId": "a", "messageId": "m" })),
            ("fork_agent", json!({ "agentId": "a" })),
            ("create_workspace", json!({ "cwd": "/tmp" })),
            ("list_workspaces", json!({})),
            ("workspace_status", json!({ "cwd": "/tmp" })),
            (
                "run_script",
                json!({ "workspaceId": "w", "script": "build" }),
            ),
            (
                "schedule_create",
                json!({ "prompt": "x", "cron": "0 9 * * *", "agentId": "a" }),
            ),
            ("schedule_list", json!({})),
            ("schedule_pause", json!({ "scheduleId": "s" })),
            ("schedule_resume", json!({ "scheduleId": "s" })),
            ("schedule_delete", json!({ "scheduleId": "s" })),
            ("schedule_update", json!({ "scheduleId": "s" })),
            ("list_hosts", json!({})),
            (
                "respond_to_permission",
                json!({ "agentId": "a", "requestId": "r", "behavior": "allow" }),
            ),
        ];
        assert_eq!(
            bases.iter().map(|(tool, _)| *tool).collect::<Vec<_>>(),
            KNOWN_TOOLS,
            "matrix must cover every known tool"
        );
        let conditional_required = [
            ("switch_provider", "message"),
            ("schedule_create", "agentId"),
            ("schedule_create", "cron"),
            // workspace_status base is the cwd form; null
            // cwd leaves neither subject.
            ("workspace_status", "cwd"),
        ];
        let mut optional_count = 0usize;
        for (tool, base) in &bases {
            assert!(validate_tool_args(tool, base).is_ok(), "{tool} base {base}");
            let schema = tool_input_schema(tool);
            let required: Vec<&str> = schema["required"]
                .as_array()
                .map(|fields| fields.iter().filter_map(|f| f.as_str()).collect())
                .unwrap_or_default();
            for (field, spec) in schema["properties"].as_object().unwrap() {
                let mut args = base.clone();
                args[field] = Value::Null;
                if required.contains(&field.as_str()) {
                    assert!(
                        !spec["type"].to_string().contains("null"),
                        "{tool}.{field} required but nullable: {spec}"
                    );
                    assert!(
                        validate_tool_args(tool, &args).is_err(),
                        "{tool}.{field} required null accepted"
                    );
                    continue;
                }
                optional_count += 1;
                let types = spec["type"].as_array().unwrap_or_else(|| {
                    panic!("{tool}.{field} optional type not [x, null]: {spec}")
                });
                assert_eq!(types.len(), 2, "{tool}.{field}: {spec}");
                assert_eq!(types[1], "null", "{tool}.{field}: {spec}");
                if let Some(allowed) = spec["enum"].as_array() {
                    assert!(
                        allowed.iter().any(|v| v.is_null()),
                        "{tool}.{field} enum lacks null: {spec}"
                    );
                }
                match validate_tool_args(tool, &args) {
                    Ok(()) => assert!(
                        !conditional_required.contains(&(*tool, field.as_str())),
                        "{tool}.{field} null should leave a conditional requirement unmet"
                    ),
                    Err(e) => {
                        assert!(
                            conditional_required.contains(&(*tool, field.as_str())),
                            "{tool}.{field} explicit null refused: {}",
                            e.0
                        );
                        assert!(e.0.contains("required"), "{tool}.{field}: {}", e.0);
                    }
                }
            }
        }
        assert!(
            optional_count >= 90,
            "matrix covered only {optional_count} optional args"
        );
        // Conditional combinations: a null partner never
        // counts as present for exclusivity/requirement.
        for (tool, args) in [
            (
                "create_agent",
                json!({ "provider": "mock", "cwd": "/tmp", "idempotencyKey": "k", "prompt": null }),
            ),
            (
                "create_agent",
                json!({ "provider": "mock", "cwd": "/tmp", "idempotencyKey": null, "prompt": "hi" }),
            ),
            (
                "switch_provider",
                json!({ "agentId": "a", "provider": "mock2", "prompt": "go", "message": null }),
            ),
            (
                "create_workspace",
                json!({ "cwd": "/tmp", "kind": "worktree", "worktreeSlug": null, "refName": null, "action": null }),
            ),
            (
                "schedule_create",
                json!({ "prompt": "x", "everyMs": 60000, "cron": null, "timezone": null, "provider": "mock", "cwd": "/tmp", "agentId": null }),
            ),
            (
                "schedule_update",
                json!({ "scheduleId": "s", "cron": "0 9 * * *", "everyMs": null, "timezone": null }),
            ),
            (
                "respond_to_permission",
                json!({ "agentId": "a", "requestId": "r", "behavior": "allow", "message": null }),
            ),
            (
                "workspace_status",
                json!({ "workspaceId": "w", "cwd": null }),
            ),
            (
                "workspace_status",
                json!({ "workspaceId": null, "cwd": "/tmp" }),
            ),
        ] {
            assert!(validate_tool_args(tool, &args).is_ok(), "{tool} {args}");
        }
        // notifyAgentId present with serverId null still
        // refuses: null serverId is absent, not a host.
        assert!(validate_tool_args(
            "create_agent",
            &json!({ "provider": "mock", "cwd": "/tmp", "notifyAgentId": "p", "serverId": null })
        )
        .is_err());
        // Executor-side behavior mapping and routed params
        // agree: null behavior is the default, routed
        // schedule_update drops a null prompt but forwards
        // the null-clear name, routed slug-less worktree
        // forwards kind with no slug.
        assert_eq!(
            switch_behavior(&json!({ "activeTurnBehavior": null })).unwrap(),
            (agents_core::ProviderSwitchBehavior::Direct, false)
        );
        assert_eq!(
            promote_behavior(&json!({ "activeTurnBehavior": null })).unwrap(),
            agents_core::ActiveTurnBehavior::Steer
        );
        let (_, params) = routed_params(
            "schedule_update",
            &json!({ "scheduleId": "s", "name": null, "prompt": null, "maxRuns": null }),
        )
        .unwrap();
        assert!(params["name"].is_null(), "{params}");
        assert!(params["maxRuns"].is_null(), "{params}");
        assert!(params.get("prompt").is_none(), "{params}");
        let (rpc, params) = routed_params(
            "create_workspace",
            &json!({ "cwd": "/tmp", "kind": "worktree", "worktreeSlug": null }),
        )
        .unwrap();
        assert_eq!(rpc, "workspace.create");
        assert_eq!(params["kind"], "worktree");
        assert!(params.get("worktreeSlug").is_none(), "{params}");
    }

    #[tokio::test]
    async fn create_workspace_slugless_worktree_records_existing() {
        // kind=worktree with no slug (or explicit nulls)
        // records the existing directory as a worktree
        // workspace; it does not cut a native worktree.
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf()));
        let executor = CoreToolExecutor::new(core.clone());
        let cwd = home.path().to_string_lossy().into_owned();
        let created = executor
            .call(
                "create_workspace",
                json!({
                    "cwd": cwd,
                    "kind": "worktree",
                    "worktreeSlug": null,
                    "refName": null,
                    "action": null,
                    "serverId": null,
                    "background": null,
                }),
            )
            .await
            .unwrap();
        let workspace_id = created["workspaceId"].as_str().unwrap();
        let workspaces = core.list_workspaces_filtered(true, true).await;
        let workspace = workspaces
            .iter()
            .find(|w| w.workspace_id == workspace_id)
            .expect("recorded workspace");
        assert_eq!(workspace.kind, WorkspaceKind::Worktree);
        assert_eq!(workspace.cwd, cwd);
        assert!(!workspace.is_agents_owned_worktree);
        // Null optional booleans on list tools are absent.
        let listed = executor
            .call(
                "list_workspaces",
                json!({ "includeArchived": null, "includeBackground": null, "serverId": null }),
            )
            .await
            .unwrap();
        assert_eq!(listed["workspaces"].as_array().unwrap().len(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn self_server_id_repeat_resolution_does_not_stall_under_lock_contention() {
        // The server id is write-once per home, so a repeat
        // resolution must serve from cache: with the server-id
        // flock held by another process, the second resolution
        // returns promptly and sibling tasks keep running.
        // One worker thread makes the stall observable: an
        // inline flock poll blocks the sibling until release.
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf()));
        let executor = Arc::new(CoreToolExecutor::new(core));
        let first = executor.self_server_id().await.unwrap();

        let lock_path = agents_fs::file_lock::lock_path_for(&home.path().join("server-id"));
        let (held_tx, held_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let holder = std::thread::spawn(move || {
            let _lock = agents_fs::file_lock::FileLock::acquire(
                &lock_path,
                std::time::Duration::from_secs(5),
            )
            .unwrap();
            held_tx.send(()).unwrap();
            // Held until the test signals: completion before
            // release is the proof, no wall-clock window.
            let _ = release_rx.recv_timeout(std::time::Duration::from_secs(30));
        });
        held_rx.recv().unwrap();

        let resolve_executor = executor.clone();
        let resolve = tokio::spawn(async move { resolve_executor.self_server_id().await });
        let sibling = tokio::spawn(async {});
        // Both must finish while the flock is still held
        // (released only on the test signal below): the
        // sibling proves the worker is not blocked, the
        // resolution proves the repeat call never waited on
        // the flock (it served the cached identity). The
        // timeout is only a hang guard.
        tokio::time::timeout(std::time::Duration::from_secs(5), sibling)
            .await
            .expect("sibling task stalled behind repeat server-id resolution")
            .unwrap();
        let second = tokio::time::timeout(std::time::Duration::from_secs(5), resolve)
            .await
            .expect("repeat server-id resolution waited on the flock")
            .unwrap()
            .unwrap();
        release_tx.send(()).unwrap();
        holder.join().unwrap();
        assert_eq!(second, first);
    }

    #[tokio::test]
    async fn self_server_id_cache_survives_identity_file_removal() {
        // Repeat resolution serves the cached identity: it
        // must not re-read (or recreate) the identity file.
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf()));
        let executor = CoreToolExecutor::new(core);
        let first = executor.self_server_id().await.unwrap();
        std::fs::remove_file(home.path().join("server-id")).unwrap();
        let second = executor.self_server_id().await.unwrap();
        assert_eq!(second, first, "repeat resolution re-read the identity file");
    }

    #[tokio::test]
    async fn self_server_id_error_is_not_cached() {
        // A corrupt identity file errors; fixing it must let
        // the next resolution succeed (no negative caching),
        // and the recovered id is then the cached one.
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf()));
        let executor = CoreToolExecutor::new(core);
        std::fs::write(home.path().join("server-id"), "").unwrap();
        assert!(executor.self_server_id().await.is_err());
        std::fs::write(home.path().join("server-id"), "pinned-id\n").unwrap();
        assert_eq!(executor.self_server_id().await.unwrap(), "pinned-id");
    }

    #[tokio::test]
    async fn list_hosts_matches_sync_registry_listing() {
        // list_hosts output shape is pinned against the sync
        // registry listing: same hosts, same order and fields,
        // plus this home's own server id.
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf()));
        let executor = CoreToolExecutor::new(core);
        let registry = agents_core::HostRegistry::new(home.path());
        for (key, label) in [("dest-a", "A"), ("dest-b", "B")] {
            registry
                .add(
                    "producer",
                    key,
                    Some(label.to_string()),
                    agents_core::HostTarget {
                        kind: "direct".into(),
                        url: format!("ws://127.0.0.1:9/{key}"),
                        credential: None,
                        auth_kind: None,
                        extra: Default::default(),
                    },
                    false,
                )
                .unwrap();
        }
        let listed = executor.call("list_hosts", json!({})).await.unwrap();
        let expected = serde_json::to_value(registry.list().unwrap()).unwrap();
        assert_eq!(listed["hosts"], expected);
        assert_eq!(
            listed["self"]["serverId"],
            json!(agents_core::load_or_create_server_id(home.path()).unwrap())
        );
    }

    #[test]
    fn agent_config_input_caps_reject_before_clone_or_route() {
        // create_agent/schedule_create config inputs are
        // retained durably (agent record / schedule target),
        // so oversized providerOptions/featureValues/
        // systemPrompt/mcpServers refuse as invalid params
        // in validate_tool_args — before the executor or the
        // routed mapping clones them — with the schema
        // advertising the same count/byte caps.
        use agents_core::provider::{
            MAX_MCP_SERVERS, MAX_PROVIDER_OPTIONS_BYTES, MAX_PROVIDER_OPTIONS_ENTRIES,
            MAX_SYSTEM_PROMPT_BYTES,
        };
        for tool in ["create_agent", "schedule_create"] {
            let schema = tool_input_schema(tool);
            for (field, max) in [
                ("providerOptions", MAX_PROVIDER_OPTIONS_ENTRIES),
                ("featureValues", MAX_PROVIDER_OPTIONS_ENTRIES),
                ("mcpServers", MAX_MCP_SERVERS),
            ] {
                let spec = &schema["properties"][field];
                assert_eq!(spec["maxProperties"], json!(max), "{tool}.{field}");
                assert!(
                    spec["description"]
                        .as_str()
                        .is_some_and(|d| d.contains(&MAX_PROVIDER_OPTIONS_BYTES.to_string())),
                    "{tool}.{field}: {spec}"
                );
            }
            assert!(
                schema["properties"]["systemPrompt"]["description"]
                    .as_str()
                    .is_some_and(|d| d.contains(&MAX_SYSTEM_PROMPT_BYTES.to_string())),
                "{tool} systemPrompt"
            );
        }
        let create = |extra: Value| {
            let mut args = json!({"provider": "mock", "cwd": "/tmp"});
            args.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            args
        };
        let schedule = |extra: Value| {
            let mut args =
                json!({"prompt": "x", "everyMs": 60000, "provider": "mock", "cwd": "/tmp"});
            args.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            args
        };
        // At-cap small config passes both tools.
        for (tool, args) in [
            (
                "create_agent",
                create(json!({
                    "systemPrompt": "be terse",
                    "providerOptions": {"effort": "high"},
                    "mcpServers": {"docs": {"type": "stdio", "command": "docs-mcp"}}
                })),
            ),
            (
                "schedule_create",
                schedule(json!({
                    "systemPrompt": "be terse",
                    "providerOptions": {"effort": "high"},
                    "mcpServers": {"docs": {"type": "stdio", "command": "docs-mcp"}}
                })),
            ),
        ] {
            assert!(validate_tool_args(tool, &args).is_ok(), "{tool} {args}");
        }
        let many_options: serde_json::Map<String, Value> = (0..=MAX_PROVIDER_OPTIONS_ENTRIES)
            .map(|i| (format!("k{i}"), Value::Null))
            .collect();
        let many_servers: serde_json::Map<String, Value> = (0..=MAX_MCP_SERVERS)
            .map(|i| {
                (
                    format!("s{i}"),
                    json!({"type": "stdio", "command": "docs-mcp"}),
                )
            })
            .collect();
        for extra in [
            json!({"systemPrompt": "x".repeat(MAX_SYSTEM_PROMPT_BYTES + 1)}),
            json!({"providerOptions": {"settings": "x".repeat(MAX_PROVIDER_OPTIONS_BYTES)}}),
            json!({"featureValues": {"settings": "x".repeat(MAX_PROVIDER_OPTIONS_BYTES)}}),
            json!({"providerOptions": many_options}),
            json!({"mcpServers": many_servers}),
            json!({"mcpServers": {"docs": {
                "type": "stdio", "command": "docs-mcp",
                "args": vec!["a"; agents_core::provider::MAX_MCP_SERVER_ARGS + 1]
            }}}),
            json!({"mcpServers": {"docs": {
                "type": "stdio", "command": "docs-mcp",
                "env": (0..=agents_core::provider::MAX_MCP_SERVER_MAP_ENTRIES)
                    .map(|i| (format!("K{i}"), json!("v")))
                    .collect::<serde_json::Map<String, Value>>()
            }}}),
            // Node-dense: serialized under the cap, retained
            // over the backstop.
            json!({"providerOptions": {
                "allowedTools": vec![0; agents_core::provider::MAX_AGENT_CONFIG_RETAINED_BYTES / 32]
            }}),
        ] {
            for (tool, args) in [
                ("create_agent", create(extra.clone())),
                ("schedule_create", schedule(extra)),
            ] {
                let err = validate_tool_args(tool, &args).unwrap_err();
                assert!(err.to_string().contains("limit"), "{tool}: {err}");
            }
        }
        // Routed schedule_create also refuses through the
        // shared target builder (core admission caps) even
        // if a caller bypassed validate_tool_args.
        let err = routed_params(
            "schedule_create",
            &schedule(json!({
                "systemPrompt": "x".repeat(MAX_SYSTEM_PROMPT_BYTES + 1)
            })),
        )
        .unwrap_err();
        assert!(err.to_string().contains("'systemPrompt'"), "{err}");
    }

    #[test]
    fn parity_validators_and_schemas() {
        // create_agent accepts the full config surface.
        let schema = tool_input_schema("create_agent");
        for field in [
            "thinkingOptionId",
            "systemPrompt",
            "mcpServers",
            "featureValues",
        ] {
            assert!(schema["properties"].get(field).is_some(), "{field}");
        }
        assert!(validate_tool_args(
            "create_agent",
            &json!({"provider": "mock", "cwd": "/tmp", "thinkingOptionId": "high"})
        )
        .is_ok());
        // schedule_create conditional sync with the executor.
        for bad in [
            json!({"prompt": "x", "cron": "0 9 * * *", "agentId": "a1", "model": "m"}),
            json!({"prompt": "x", "everyMs": 60000, "timezone": "UTC", "provider": "mock", "cwd": "/tmp"}),
            json!({"prompt": "x", "cron": "0 9 * * *", "agentId": "  "}),
            json!({"prompt": "x", "cron": "0 9 * * *", "provider": "", "cwd": "/tmp"}),
        ] {
            assert!(
                validate_tool_args("schedule_create", &bad).is_err(),
                "{bad}"
            );
        }
        // Schedule timezone is UTC-only in schema and validator
        // alike (the four aliases the core accepts).
        for tool in ["schedule_create", "schedule_update"] {
            let timezone = &tool_input_schema(tool)["properties"]["timezone"];
            assert_eq!(
                timezone["enum"],
                json!(["UTC", "Etc/UTC", "GMT", "Etc/GMT", null]),
                "{tool}"
            );
            assert!(
                timezone["description"]
                    .as_str()
                    .is_some_and(|d| d.contains("UTC only")),
                "{tool}: {timezone}"
            );
        }
        for timezone in ["UTC", "Etc/UTC", "GMT", "Etc/GMT"] {
            assert!(validate_tool_args(
                "schedule_create",
                &json!({"prompt": "x", "cron": "0 9 * * *", "timezone": timezone, "provider": "mock", "cwd": "/tmp"})
            )
            .is_ok());
            assert!(validate_tool_args(
                "schedule_update",
                &json!({"scheduleId": "s1", "timezone": timezone})
            )
            .is_ok());
        }
        // schedule_update cadence exclusivity is a validator
        // (-32602) failure, not an executor isError; timezone
        // alone (retime) stays valid above.
        assert!(validate_tool_args(
            "schedule_update",
            &json!({"scheduleId": "s1", "cron": "0 9 * * *", "everyMs": 60000})
        )
        .is_err());
        assert!(validate_tool_args(
            "schedule_update",
            &json!({"scheduleId": "s1", "timezone": "UTC", "everyMs": 60000})
        )
        .is_err());
        assert!(tool_input_schema("schedule_update")["allOf"].is_array());
        // respond_to_permission message is deny-only.
        assert!(validate_tool_args(
            "respond_to_permission",
            &json!({"agentId": "a", "requestId": "r", "behavior": "allow", "message": "no"})
        )
        .is_err());
        assert!(validate_tool_args(
            "respond_to_permission",
            &json!({"agentId": "a", "requestId": "r", "behavior": "deny", "message": "no"})
        )
        .is_ok());
        // Clearing a schedule name is null, not a blank string.
        assert!(validate_tool_args(
            "schedule_update",
            &json!({"scheduleId": "s1", "name": null})
        )
        .is_ok());
        // 256-byte fields carry no maxLength (chars) in the
        // schema; the description states the byte bound the
        // validator enforces.
        for (tool, field) in [
            ("create_agent", "idempotencyKey"),
            ("create_workspace", "idempotencyKey"),
            ("send_agent_message", "messageId"),
            ("withdraw_queued_message", "messageId"),
            ("promote_queued_message", "messageId"),
            ("rewind_agent", "messageId"),
        ] {
            let spec = &tool_input_schema(tool)["properties"][field];
            assert!(spec.get("maxLength").is_none(), "{tool}.{field}: {spec}");
            assert!(
                spec["description"]
                    .as_str()
                    .is_some_and(|d| d.contains("1..=256 bytes")),
                "{tool}.{field}: {spec}"
            );
        }
        // create_workspace worktree conditionals: kind
        // worktree alone records an existing worktree
        // (daemon parity), refName/action without a slug
        // have nothing to shape and refuse.
        assert!(validate_tool_args(
            "create_workspace",
            &json!({"cwd": "/tmp", "kind": "worktree"})
        )
        .is_ok());
        assert!(validate_tool_args(
            "create_workspace",
            &json!({"cwd": "/tmp", "kind": "worktree", "worktreeSlug": null, "refName": null, "action": null})
        )
        .is_ok());
        for bad in [
            json!({"cwd": "/tmp", "kind": "worktree", "refName": "main"}),
            json!({"cwd": "/tmp", "kind": "worktree", "action": "branch-off"}),
        ] {
            assert!(
                validate_tool_args("create_workspace", &bad).is_err(),
                "{bad}"
            );
        }
        assert!(validate_tool_args(
            "create_workspace",
            &json!({"cwd": "/tmp", "worktreeSlug": "feat-x"})
        )
        .is_err());
        assert!(validate_tool_args(
            "create_workspace",
            &json!({"cwd": "/tmp", "kind": "worktree", "worktreeSlug": "feat-x", "action": "checkout"})
        )
        .is_err());
        // checkout-branch is the alias the executor/RPC/CLI
        // accept: schema enum carries it and the refName
        // conditional applies to it exactly as to checkout.
        assert_eq!(
            tool_input_schema("create_workspace")["properties"]["action"]["enum"],
            json!(["branch-off", "checkout", "checkout-branch", null])
        );
        assert!(validate_tool_args(
            "create_workspace",
            &json!({"cwd": "/tmp", "kind": "worktree", "worktreeSlug": "feat-x", "action": "checkout-branch"})
        )
        .is_err());
        assert!(validate_tool_args(
            "create_workspace",
            &json!({"cwd": "/tmp", "kind": "worktree", "worktreeSlug": "feat-x", "action": "checkout-branch", "refName": "main"})
        )
        .is_ok());
        assert!(validate_tool_args(
            "create_workspace",
            &json!({"cwd": "/tmp", "kind": "worktree", "worktreeSlug": "feat-x"})
        )
        .is_ok());
        // Conditional rules are one shared table: each row
        // pins the exact JSON Schema fragment advertising the
        // rule AND an argument set the validator rejects for
        // it (plus a valid counterpart it accepts), so schema
        // and validator cannot drift apart in either
        // direction — a client generating calls from the
        // schema must never produce a -32602 the schema
        // allowed, and a rule dropped from the validator
        // fails here even if the schema keeps it.
        // (tool, schema key, fragment, rejected args, accepted args)
        // Non-null presence fragment (explicit null is
        // absent, so bare `required` would miscount it).
        let present = |field: &str| {
            let mut properties = serde_json::Map::new();
            properties.insert(field.to_string(), json!({ "not": { "type": "null" } }));
            json!({ "properties": properties, "required": [field] })
        };
        let notify_fragment = json!({
            "if": present("notifyAgentId"),
            "then": present("serverId")
        });
        let worktree_fragment = json!({
            "if": { "anyOf": [
                present("worktreeSlug"),
                present("refName"),
                present("action")
            ] },
            "then": { "allOf": [
                { "properties": { "kind": { "const": "worktree" } },
                  "required": ["kind"] },
                present("worktreeSlug")
            ] }
        });
        let conditionals: Vec<(&str, &str, Value, Value, Value)> = vec![
            (
                "switch_provider",
                "oneOf",
                json!([
                    { "allOf": [present("prompt"), { "not": present("message") }] },
                    { "allOf": [present("message"), { "not": present("prompt") }] }
                ]),
                json!({"agentId": "a", "provider": "mock2", "prompt": "x", "message": "y"}),
                json!({"agentId": "a", "provider": "mock2", "message": "y"}),
            ),
            (
                "schedule_create",
                "allOf",
                json!({
                    "if": present("timezone"),
                    "then": { "allOf": [
                        present("cron"),
                        { "not": present("everyMs") }
                    ] }
                }),
                json!({"prompt": "x", "everyMs": 60000, "timezone": "UTC", "provider": "mock", "cwd": "/tmp"}),
                json!({"prompt": "x", "cron": "0 9 * * *", "timezone": "UTC", "provider": "mock", "cwd": "/tmp"}),
            ),
            (
                "create_workspace",
                "allOf",
                worktree_fragment.clone(),
                json!({"cwd": "/tmp", "kind": "directory", "worktreeSlug": "feat-x"}),
                // Slug-less kind worktree records the
                // existing worktree at cwd.
                json!({"cwd": "/tmp", "kind": "worktree"}),
            ),
            (
                "create_workspace",
                "allOf",
                worktree_fragment.clone(),
                json!({"cwd": "/tmp", "kind": "worktree", "refName": "main"}),
                json!({"cwd": "/tmp", "kind": "worktree", "worktreeSlug": null}),
            ),
            (
                "create_workspace",
                "allOf",
                worktree_fragment.clone(),
                json!({"cwd": "/tmp", "kind": "directory", "refName": "main"}),
                json!({"cwd": "/tmp", "kind": "directory"}),
            ),
            (
                "create_workspace",
                "allOf",
                worktree_fragment,
                json!({"cwd": "/tmp", "action": "branch-off"}),
                json!({"cwd": "/tmp", "kind": "worktree", "worktreeSlug": "feat-x", "action": "branch-off"}),
            ),
            (
                "create_workspace",
                "allOf",
                json!({
                    "if": {
                        "properties": { "action": { "enum": ["checkout", "checkout-branch"] } },
                        "required": ["action"]
                    },
                    "then": present("refName")
                }),
                json!({"cwd": "/tmp", "kind": "worktree", "worktreeSlug": "feat-x", "action": "checkout"}),
                json!({"cwd": "/tmp", "kind": "worktree", "worktreeSlug": "feat-x", "action": "checkout", "refName": "main"}),
            ),
            (
                "create_agent",
                "allOf",
                notify_fragment.clone(),
                json!({"provider": "mock", "cwd": "/tmp", "notifyAgentId": "parent"}),
                json!({"provider": "mock", "cwd": "/tmp", "notifyAgentId": "parent", "serverId": "dest"}),
            ),
            (
                "send_agent_message",
                "allOf",
                notify_fragment,
                json!({"agentId": "a", "message": "hi", "notifyAgentId": "parent"}),
                json!({"agentId": "a", "message": "hi", "notifyAgentId": "parent", "serverId": "dest"}),
            ),
        ];
        for (tool, key, fragment, rejected, accepted) in conditionals {
            let schema = tool_input_schema(tool);
            let advertised = if key == "allOf" {
                schema["allOf"]
                    .as_array()
                    .is_some_and(|rules| rules.contains(&fragment))
            } else {
                schema[key] == fragment
            };
            assert!(
                advertised,
                "{tool} schema does not advertise {key} fragment {fragment}: {schema}"
            );
            assert!(
                validate_tool_args(tool, &rejected).is_err(),
                "{tool} validator accepted {rejected}"
            );
            assert!(
                validate_tool_args(tool, &accepted).is_ok(),
                "{tool} validator rejected {accepted}"
            );
        }
    }

    #[tokio::test]
    async fn serve_stdio_broken_pipe_exits_cleanly() {
        use tokio::io::AsyncWriteExt;
        // Writer that always EPIPEs; reader stays open. Serve
        // must return Ok promptly instead of hanging on stdin.
        struct BrokenPipe;
        impl tokio::io::AsyncWrite for BrokenPipe {
            fn poll_write(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
                _buf: &[u8],
            ) -> std::task::Poll<std::io::Result<usize>> {
                std::task::Poll::Ready(Err(std::io::Error::from(std::io::ErrorKind::BrokenPipe)))
            }
            fn poll_flush(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                std::task::Poll::Ready(Ok(()))
            }
            fn poll_shutdown(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                std::task::Poll::Ready(Ok(()))
            }
        }
        let server = mock_server();
        let (mut client_in, server_in) = tokio::io::duplex(64 * 1024);
        let serve = tokio::spawn(async move {
            server
                .serve_stdio_inner(tokio::io::BufReader::new(server_in), BrokenPipe)
                .await
        });
        client_in
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}\n")
            .await
            .unwrap();
        // client_in deliberately stays open.
        let result = tokio::time::timeout(std::time::Duration::from_secs(5), serve)
            .await
            .expect("serve must not hang on broken pipe")
            .unwrap();
        assert!(result.is_ok(), "{result:?}");
        drop(client_in);
    }

    #[tokio::test]
    async fn initialize_negotiates_protocol_version() {
        let server = mock_server();
        let resp = server
            .handle_request(
                r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"test","version":"0"}}}"#,
            )
            .await
            .unwrap();
        let v: Value = serde_json::from_str(&resp).unwrap();
        assert_eq!(v["result"]["protocolVersion"], "2025-03-26");
        assert_eq!(v["result"]["serverInfo"]["name"], MCP_SERVER_NAME);
        // Static catalog: no listChanged declared, since the
        // list cannot change (live servers declare it; see
        // the list_changed tests).
        assert_eq!(v["result"]["capabilities"]["tools"], json!({}));
        // Lenient negotiation, no lifecycle gate (docs/mcp.md):
        // missing/non-string/unknown versions negotiate the
        // newest supported, initialize may repeat, and
        // tools/list works without any initialize at all.
        for line in [
            r#"{"jsonrpc":"2.0","id":2,"method":"initialize"}"#,
            r#"{"jsonrpc":"2.0","id":3,"method":"initialize","params":{}}"#,
            r#"{"jsonrpc":"2.0","id":4,"method":"initialize","params":{"protocolVersion":7}}"#,
            r#"{"jsonrpc":"2.0","id":5,"method":"initialize","params":{"protocolVersion":"1999-01-01"}}"#,
        ] {
            let resp = server.handle_request(line).await.unwrap();
            let v: Value = serde_json::from_str(&resp).unwrap();
            assert_eq!(
                v["result"]["protocolVersion"], LATEST_PROTOCOL_VERSION,
                "{line}"
            );
        }
    }

    #[tokio::test]
    async fn tools_list_cursor_is_unknown_single_page() {
        let server = mock_server();
        // No nextCursor is ever issued; a cursor back is
        // unknown and refused, never ignored into a re-served
        // first page a paging client would loop on.
        for params in [
            json!({ "cursor": "abc" }),
            json!({ "cursor": "" }),
            json!({ "cursor": 7 }),
        ] {
            let req =
                json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": params });
            let resp = server.handle_request(&req.to_string()).await.unwrap();
            let v: Value = serde_json::from_str(&resp).unwrap();
            assert_eq!(v["error"]["code"], -32602, "{params}: {v}");
            assert!(
                v["error"]["message"].as_str().unwrap().contains("cursor"),
                "{v}"
            );
        }
        // cursor:null is absent; the result carries no
        // nextCursor member at all.
        let resp = server
            .handle_request(
                r#"{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{"cursor":null}}"#,
            )
            .await
            .unwrap();
        let v: Value = serde_json::from_str(&resp).unwrap();
        assert!(v["result"]["tools"].is_array(), "{v}");
        assert!(v["result"].get("nextCursor").is_none(), "{v}");
    }

    #[tokio::test]
    async fn tools_list_exposes_the_catalog() {
        let server = mock_server();
        let resp = server
            .handle_request(r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#)
            .await
            .unwrap();
        let v: Value = serde_json::from_str(&resp).unwrap();
        let tools = v["result"]["tools"].as_array().unwrap();
        let names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
        // Same tools as the TS mcp-server's catalog (via builtin_tool_catalog).
        for expected in [
            "create_agent",
            "list_agents",
            "agent_logs",
            "send_agent_message",
            "cancel_agent",
            "archive_agent",
            "switch_provider",
            "list_agent_queue",
            "withdraw_queued_message",
            "promote_queued_message",
            "rewind_agent",
            "create_workspace",
            "list_workspaces",
            "schedule_create",
            "schedule_list",
        ] {
            assert!(names.contains(&expected), "missing tool {expected}");
        }
        // Every tool carries a JSON input schema.
        for t in tools {
            assert_eq!(t["inputSchema"]["type"], "object", "{}", t["name"]);
        }
    }

    #[tokio::test]
    async fn tools_call_against_mock_executor() {
        let server = mock_server();
        let resp = server
            .handle_request(
                r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"list_agents","arguments":{}}}"#,
            )
            .await
            .unwrap();
        let v: Value = serde_json::from_str(&resp).unwrap();
        assert_eq!(v["result"]["structuredContent"]["agents"][0]["id"], "agt_1");
        assert!(v["result"]["isError"].is_null());
    }

    #[tokio::test]
    async fn tools_call_unknown_tool_is_method_error() {
        let server = mock_server();
        let resp = server
            .handle_request(
                r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"nope","arguments":{}}}"#,
            )
            .await
            .unwrap();
        let v: Value = serde_json::from_str(&resp).unwrap();
        assert_eq!(v["error"]["code"], -32602);
    }

    #[tokio::test]
    async fn executor_error_becomes_is_error_result() {
        // Valid arguments, failing executor: isError result.
        // (Missing required arguments are -32602 instead; see
        // missing_required_arguments_are_invalid_params.)
        let server = mock_server();
        let resp = server
            .handle_request(
                r#"{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"send_agent_message","arguments":{"agentId":"a","message":"hi"}}}"#,
            )
            .await
            .unwrap();
        let v: Value = serde_json::from_str(&resp).unwrap();
        assert_eq!(v["result"]["isError"], true);
    }

    #[tokio::test]
    async fn notification_gets_no_response() {
        let server = mock_server();
        let resp = server
            .handle_request(r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#)
            .await;
        assert!(resp.is_none());
        // No id member = notification: no reply even when
        // the rest of the envelope is invalid or the method
        // is a request method — and never dispatched (a
        // no-id tools/call must not run the tool).
        for line in [
            r#"{"method":"ping"}"#,
            r#"{"jsonrpc":"1.0","method":"ping"}"#,
            r#"{"jsonrpc":"2.0","method":7}"#,
            r#"{"jsonrpc":"2.0"}"#,
            r#"{"jsonrpc":"2.0","method":"ping","params":[1]}"#,
            r#"{"jsonrpc":"2.0","method":"resources/list"}"#,
            r#"{"jsonrpc":"2.0","method":"tools/call","params":{"name":"list_agents","arguments":{}}}"#,
            r#"{"jsonrpc":"2.0","method":"initialize","params":{"protocolVersion":"2025-03-26"}}"#,
        ] {
            assert!(server.handle_request(line).await.is_none(), "{line}");
        }
    }

    #[tokio::test]
    async fn invalid_envelope_is_minus_32600_not_silence() {
        let server = mock_server();
        for line in [
            r#"[{"jsonrpc":"2.0","id":1,"method":"ping"}]"#,
            r#"{"id":1,"method":"ping"}"#,
            r#"{"jsonrpc":"1.0","id":1,"method":"ping"}"#,
            r#"{"jsonrpc":"2.0","id":null,"method":"ping"}"#,
            r#"{"jsonrpc":"2.0","id":true,"method":"ping"}"#,
            r#"{"jsonrpc":"2.0","id":1}"#,
            r#"{"jsonrpc":"2.0","id":1,"method":7}"#,
            r#"{"jsonrpc":"2.0","id":1,"method":"ping","params":[1]}"#,
            r#"{"jsonrpc":"2.0","id":1,"method":"ping","params":null}"#,
            r#"{"jsonrpc":"2.0","id":[1],"method":"ping"}"#,
            r#"{"jsonrpc":"2.0","id":1.5,"method":"ping"}"#,
            r#"{"jsonrpc":"2.0","id":1,"method":""}"#,
            r#""just a string""#,
        ] {
            let resp = server.handle_request(line).await.unwrap();
            let v: Value = serde_json::from_str(&resp).unwrap();
            assert_eq!(v["error"]["code"], -32600, "{line}");
        }
        // Valid request + notification still behave. Ids
        // echo exactly: string (empty included), integer
        // (negative included); extra members are ignored;
        // params may be absent or an object.
        for (line, id) in [
            (r#"{"jsonrpc":"2.0","id":"x","method":"ping"}"#, json!("x")),
            (
                r#"{"jsonrpc":"2.0","id":"","method":"ping","params":{}}"#,
                json!(""),
            ),
            (
                r#"{"jsonrpc":"2.0","id":-3,"method":"ping","extra":true}"#,
                json!(-3),
            ),
        ] {
            let resp = server.handle_request(line).await.unwrap();
            let v: Value = serde_json::from_str(&resp).unwrap();
            assert_eq!(v["id"], id, "{line}");
            assert!(v.get("result").is_some(), "{line}");
        }
    }

    #[tokio::test]
    async fn unknown_method_is_method_not_found() {
        let server = mock_server();
        let resp = server
            .handle_request(r#"{"jsonrpc":"2.0","id":6,"method":"resources/list"}"#)
            .await
            .unwrap();
        let v: Value = serde_json::from_str(&resp).unwrap();
        assert_eq!(v["error"]["code"], -32601);
        // Hostile method name: the echo caps at 256 bytes,
        // never the whole frame-sized value.
        let hostile = "m".repeat(100_000);
        let line = json!({"jsonrpc": "2.0", "id": 7, "method": hostile}).to_string();
        let resp = server.handle_request(&line).await.unwrap();
        let v: Value = serde_json::from_str(&resp).unwrap();
        assert_eq!(v["error"]["code"], -32601);
        let message = v["error"]["message"].as_str().unwrap();
        assert!(message.len() < 320, "echo unbounded: {}", message.len());
        assert!(message.contains(&"m".repeat(256)));
        assert!(!message.contains(&"m".repeat(257)));
    }

    #[tokio::test]
    async fn malformed_json_is_parse_error() {
        let server = mock_server();
        let resp = server.handle_request("{not json").await.unwrap();
        let v: Value = serde_json::from_str(&resp).unwrap();
        assert_eq!(v["error"]["code"], -32700);
    }

    #[tokio::test]
    async fn secondary_list_reloads_daemon_created_agents() {
        // MCP core loads secondary; the daemon (primary core on
        // the same home) creates an agent afterwards. list must
        // reload state instead of serving the stale snapshot.
        let home = tempfile::tempdir().unwrap();
        let secondary = AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf()));
        secondary
            .register_provider(Arc::new(agents_providers::MockClient::new()))
            .await;
        secondary
            .start_with_mode(agents_core::StartMode::Secondary)
            .await
            .unwrap();
        let primary = AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf()));
        primary
            .register_provider(Arc::new(agents_providers::MockClient::new()))
            .await;
        primary.start().await.unwrap();
        let created = primary
            .agents()
            .create(AgentSessionConfig {
                provider: "mock".to_string(),
                cwd: home.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        let executor = CoreToolExecutor::new(secondary);
        let hosts = executor.call("list_hosts", json!({})).await.unwrap();
        assert!(
            hosts["hosts"].is_array() && hosts["self"]["serverId"].is_string(),
            "{hosts}"
        );
        let listed = executor.call("list_agents", json!({})).await.unwrap();
        let ids: Vec<&str> = listed["agents"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|a| a["id"].as_str())
            .collect();
        assert!(ids.contains(&created.id.as_str()), "listed: {ids:?}");
        primary.stop().await.unwrap();
    }

    /// Secondary core + live-config executor/server built the
    /// way `main` builds them: startup config loaded,
    /// registry registered, policy resolved for `provider`.
    async fn live_config_server(
        home: &std::path::Path,
        provider: &str,
    ) -> (AgentsCore, Arc<CoreToolExecutor>, McpServer) {
        let core = AgentsCore::new(agents_core::CoreConfig::new(home.to_path_buf()));
        let config = core.load_daemon_config().unwrap();
        let policy = agents_core::tools::ToolPolicy::resolve_daemon(
            &config.daemon,
            config
                .agents
                .providers
                .get(provider)
                .and_then(|p| p.agents_tools.as_ref()),
        );
        core.register_provider_registry(agents_providers::registry_with_overrides(
            &config.agents.providers,
        ))
        .await;
        core.start_with_mode(agents_core::StartMode::Secondary)
            .await
            .unwrap();
        let executor = Arc::new(
            CoreToolExecutor::new(core.clone()).with_live_config_reload(Some(provider.to_string())),
        );
        let server = McpServer::with_catalog(
            builtin_tool_catalog().filtered_catalog(&policy),
            executor.clone(),
        );
        (core, executor, server)
    }

    async fn mcp_request(server: &McpServer, method: &str, params: Value) -> Value {
        let line = json!({
            "jsonrpc": "2.0", "id": 1, "method": method, "params": params,
        })
        .to_string();
        serde_json::from_str(&server.handle_request(&line).await.unwrap()).unwrap()
    }

    async fn mcp_tool_names(server: &McpServer) -> Vec<String> {
        let resp = mcp_request(server, "tools/list", json!({})).await;
        resp["result"]["tools"]
            .as_array()
            .unwrap_or_else(|| panic!("tools/list must succeed: {resp}"))
            .iter()
            .map(|t| t["name"].as_str().unwrap().to_string())
            .collect()
    }

    async fn mcp_create_agent(server: &McpServer, provider: &str, cwd: &str) -> Value {
        mcp_request(
            server,
            "tools/call",
            json!({
                "name": "create_agent",
                "arguments": { "provider": provider, "cwd": cwd },
            }),
        )
        .await
    }

    #[tokio::test]
    async fn live_config_refresh_fast_path_skips_apply_tail() {
        // Loop 59 M8: once a refresh has published the new
        // fingerprint, a concurrent refresh with the same
        // fingerprint returns the published policy without
        // queueing behind the first refresh's registry
        // apply tail (session closes).
        let home = tempfile::tempdir().unwrap();
        let write_config = |text: &str| {
            std::fs::write(home.path().join("config.json"), text).unwrap();
        };
        write_config(r#"{"version":1}"#);
        let gate = RefreshApplyGate::new();
        let core = AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf()));
        let config = core.load_daemon_config().unwrap();
        core.register_provider_registry(agents_providers::registry_with_overrides(
            &config.agents.providers,
        ))
        .await;
        core.start_with_mode(agents_core::StartMode::Secondary)
            .await
            .unwrap();
        let mut executor =
            CoreToolExecutor::new(core).with_live_config_reload(Some("mock".to_string()));
        executor.live_config.as_mut().unwrap().apply_gate = Some(gate.clone());
        let executor = Arc::new(executor);
        // Prime the applied fingerprint (gate open), then
        // arm the gate for the applying refresh.
        gate.released
            .store(true, std::sync::atomic::Ordering::SeqCst);
        executor.refresh_live_config().await.unwrap();
        gate.entered
            .store(false, std::sync::atomic::Ordering::SeqCst);
        gate.released
            .store(false, std::sync::atomic::Ordering::SeqCst);
        write_config(r#"{"version":1,"daemon":{"tools":{"groups":{"schedules":false}}}}"#);
        let applying = {
            let executor = executor.clone();
            tokio::spawn(async move { executor.refresh_live_config().await })
        };
        // Wait until the applying refresh parks in its tail.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !gate.entered.load(std::sync::atomic::Ordering::SeqCst) {
            assert!(
                std::time::Instant::now() < deadline,
                "applying refresh never reached the gate"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let fast = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            executor.refresh_live_config(),
        )
        .await
        .expect("unchanged-fingerprint refresh queued behind the apply tail");
        fast.unwrap();
        gate.released
            .store(true, std::sync::atomic::Ordering::SeqCst);
        applying.await.unwrap().unwrap();
        // The published policy is live: schedules disabled.
        let err = executor.call("schedule_list", json!({})).await.unwrap_err();
        assert_eq!(err.0, "unknown tool 'schedule_list'");
    }

    #[tokio::test]
    async fn live_config_reload_applies_provider_and_policy_patches_without_restart() {
        // Injected MCP secondary: the daemon patches config
        // live, so this process must follow — new provider
        // available, disabled provider refused, tool policy
        // re-resolved — with no restart of the MCP server.
        let home = tempfile::tempdir().unwrap();
        let cwd = home.path().to_string_lossy().into_owned();
        let write_config = |text: &str| {
            std::fs::write(home.path().join("config.json"), text).unwrap();
        };
        write_config(r#"{"version":1}"#);
        let (core, executor, server) = live_config_server(home.path(), "mock").await;

        let names = mcp_tool_names(&server).await;
        for expected in ["create_agent", "list_agents", "schedule_list"] {
            assert!(names.iter().any(|n| n == expected), "{names:?}");
        }
        let created = mcp_create_agent(&server, "mock", &cwd).await;
        assert!(
            created["result"]["structuredContent"]["agentId"].is_string(),
            "{created}"
        );

        // Patch: disable mock (its agentsTools also disables
        // list_agents for this caller) and add custom-mock.
        write_config(
            r#"{"version":1,"agents":{"providers":{
                "mock":{"enabled":false,"agentsTools":{"disabledTools":["list_agents"]}},
                "custom-mock":{"extends":"mock"}
            }}}"#,
        );
        let names = mcp_tool_names(&server).await;
        assert!(names.iter().any(|n| n == "create_agent"), "{names:?}");
        assert!(!names.iter().any(|n| n == "list_agents"), "{names:?}");
        // Enforced at the executor too, not only filtered
        // from the catalog.
        let err = executor.call("list_agents", json!({})).await.unwrap_err();
        assert_eq!(err.0, "unknown tool 'list_agents'");
        let refused = mcp_create_agent(&server, "mock", &cwd).await;
        assert_eq!(refused["result"]["isError"], true, "{refused}");
        assert!(
            refused["result"]["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("provider_unavailable"),
            "{refused}"
        );
        let created = mcp_create_agent(&server, "custom-mock", &cwd).await;
        assert!(
            created["result"]["structuredContent"]["agentId"].is_string(),
            "{created}"
        );

        // Patch: daemon.tools disables the schedules group.
        let patched = r#"{"version":1,
            "daemon":{"tools":{"groups":{"schedules":false}}},
            "agents":{"providers":{
                "mock":{"enabled":false,"agentsTools":{"disabledTools":["list_agents"]}},
                "custom-mock":{"extends":"mock"}
            }}}"#;
        write_config(patched);
        let names = mcp_tool_names(&server).await;
        assert!(names.iter().any(|n| n == "create_agent"), "{names:?}");
        assert!(!names.iter().any(|n| n == "schedule_list"), "{names:?}");
        let err = executor.call("schedule_list", json!({})).await.unwrap_err();
        assert_eq!(err.0, "unknown tool 'schedule_list'");

        // Broken config fails closed (no startup snapshot),
        // then recovers when fixed — still no restart.
        write_config("{not json");
        let resp = mcp_request(&server, "tools/list", json!({})).await;
        assert_eq!(resp["error"]["code"], -32603, "{resp}");
        assert!(
            resp["error"]["message"]
                .as_str()
                .unwrap()
                .contains("config load failed"),
            "{resp}"
        );
        let err = executor
            .call(
                "create_agent",
                json!({ "provider": "custom-mock", "cwd": cwd }),
            )
            .await
            .unwrap_err();
        assert!(err.0.contains("invalid_request"), "{}", err.0);
        assert!(err.0.contains("config load failed"), "{}", err.0);
        let refused = mcp_create_agent(&server, "custom-mock", &cwd).await;
        assert_eq!(refused["result"]["isError"], true, "{refused}");

        write_config(patched);
        let names = mcp_tool_names(&server).await;
        assert!(names.iter().any(|n| n == "create_agent"), "{names:?}");
        assert!(!names.iter().any(|n| n == "schedule_list"), "{names:?}");
        let created = mcp_create_agent(&server, "custom-mock", &cwd).await;
        assert!(
            created["result"]["structuredContent"]["agentId"].is_string(),
            "{created}"
        );
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn live_config_reload_refuses_when_injected_provider_is_removed() {
        // Removing the --provider entry must not silently
        // widen to the global policy (the startup refusal,
        // live); restoring it serves again.
        let home = tempfile::tempdir().unwrap();
        let config = r#"{"version":1,"agents":{"providers":{"custom-mock":{"extends":"mock"}}}}"#;
        std::fs::write(home.path().join("config.json"), config).unwrap();
        let (core, executor, server) = live_config_server(home.path(), "custom-mock").await;
        assert!(mcp_tool_names(&server)
            .await
            .iter()
            .any(|n| n == "create_agent"));

        std::fs::write(home.path().join("config.json"), r#"{"version":1}"#).unwrap();
        let resp = mcp_request(&server, "tools/list", json!({})).await;
        assert_eq!(resp["error"]["code"], -32603, "{resp}");
        assert!(
            resp["error"]["message"]
                .as_str()
                .unwrap()
                .contains("unknown --provider"),
            "{resp}"
        );
        let err = executor.call("list_agents", json!({})).await.unwrap_err();
        assert!(err.0.contains("unknown --provider"), "{}", err.0);

        std::fs::write(home.path().join("config.json"), config).unwrap();
        assert!(mcp_tool_names(&server)
            .await
            .iter()
            .any(|n| n == "create_agent"));
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn server_id_routing_unknown_host_errors_and_self_is_local() {
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf()));
        let executor = CoreToolExecutor::new(core);
        // Unknown destination: explicit error, no local fallback.
        let err = executor
            .call("list_agents", json!({ "serverId": "no-such-host" }))
            .await
            .unwrap_err();
        assert!(err.0.contains("no connected host"), "{}", err.0);
        // Own id selects local execution.
        let self_id = executor.self_server_id().await.unwrap();
        let local = executor
            .call("list_agents", json!({ "serverId": self_id }))
            .await
            .unwrap();
        assert_eq!(local["agents"].as_array().unwrap().len(), 0);
        // Remote prompt routes via agent.prompt acknowledgement;
        // an unknown destination errors explicitly, no local send.
        let err = executor
            .call(
                "send_agent_message",
                json!({ "agentId": "agt_1", "message": "hi", "serverId": "dest" }),
            )
            .await
            .unwrap_err();
        assert!(err.0.contains("no connected host"), "{}", err.0);
        // Workspace tools route too: unknown host errors explicitly,
        // and local create without projectId opens the cwd project.
        let err = executor
            .call("list_workspaces", json!({ "serverId": "no-such-host" }))
            .await
            .unwrap_err();
        assert!(err.0.contains("no connected host"), "{}", err.0);
        let created = executor
            .call(
                "create_workspace",
                json!({ "cwd": home.path().to_string_lossy() }),
            )
            .await
            .unwrap();
        assert!(!created["workspaceId"].as_str().unwrap().is_empty());
        let listed = executor.call("list_workspaces", json!({})).await.unwrap();
        assert_eq!(listed["workspaces"].as_array().unwrap().len(), 1);
        // Schemas advertise serverId on routed tools.
        let schema = tool_input_schema("list_agents");
        assert_eq!(
            schema["properties"]["serverId"]["type"],
            json!(["string", "null"])
        );
        let schema = tool_input_schema("create_agent");
        assert_eq!(
            schema["properties"]["serverId"]["type"],
            json!(["string", "null"])
        );
        // respond_to_permission routes too: an unknown host
        // errors explicitly instead of answering locally, and
        // its schema advertises serverId (null = absent).
        let err = executor
            .call(
                "respond_to_permission",
                json!({
                    "agentId": "agt_1", "requestId": "perm-1",
                    "behavior": "allow", "serverId": "no-such-host",
                }),
            )
            .await
            .unwrap_err();
        assert!(err.0.contains("no connected host"), "{}", err.0);
        let schema = tool_input_schema("respond_to_permission");
        assert_eq!(
            schema["properties"]["serverId"]["type"],
            json!(["string", "null"])
        );
        assert!(validate_tool_args(
            "respond_to_permission",
            &json!({
                "agentId": "a", "requestId": "r",
                "behavior": "deny", "serverId": null,
            })
        )
        .is_ok());
        // run_script routes too: unknown host errors
        // explicitly (never a silent local run), and the
        // schema advertises serverId.
        let err = executor
            .call(
                "run_script",
                json!({ "workspaceId": "w1", "script": "hello", "serverId": "no-such-host" }),
            )
            .await
            .unwrap_err();
        assert!(err.0.contains("no connected host"), "{}", err.0);
        let schema = tool_input_schema("run_script");
        assert_eq!(
            schema["properties"]["serverId"]["type"],
            json!(["string", "null"])
        );
        let (rpc, params) = routed_params(
            "run_script",
            &json!({ "workspaceId": "w1", "script": "hello", "serverId": "dest" }),
        )
        .unwrap();
        assert_eq!(rpc, "workspace.script.run");
        assert_eq!(params, json!({ "workspaceId": "w1", "script": "hello" }));
        assert_eq!(
            agents_host_link::forwarded_rpc_permission(rpc),
            Some("workspace.write")
        );
    }

    #[tokio::test]
    async fn routed_notify_default_only_create_and_send() {
        // Agent-scoped MCP (--caller-agent): the caller default
        // for notifyAgentId must not leak into routed tools that
        // have no finish watch. Before the fix every such call
        // failed with "does not accept notifyAgentId" before it
        // ever reached the destination lookup.
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf()));
        let executor = CoreToolExecutor::new(core).with_caller_agent(Some("caller-1".to_string()));
        for (tool, args) in [
            ("list_agents", json!({ "serverId": "no-such-host" })),
            ("list_workspaces", json!({ "serverId": "no-such-host" })),
            (
                "cancel_agent",
                json!({ "agentId": "agt_1", "serverId": "no-such-host" }),
            ),
            ("schedule_list", json!({ "serverId": "no-such-host" })),
        ] {
            let err = executor.call(tool, args).await.unwrap_err();
            assert!(
                err.0.contains("no connected host"),
                "{tool} must reach destination lookup, got: {}",
                err.0
            );
        }
        // An explicit notifyAgentId on a non-create/send tool is
        // still refused, even when it names the caller.
        let err = executor
            .call(
                "list_agents",
                json!({ "serverId": "no-such-host", "notifyAgentId": "caller-1" }),
            )
            .await
            .unwrap_err();
        // Refused at schema validation (unknown argument for
        // this tool) before routing; either way it is not
        // silently ignored or forwarded.
        assert!(err.0.contains("notifyAgentId"), "{}", err.0);
        assert!(!err.0.contains("no connected host"), "{}", err.0);
        // create/send keep the caller default: the call proceeds
        // to the destination lookup (and fails there), it is not
        // refused for carrying the defaulted notifyAgentId.
        let err = executor
            .call(
                "send_agent_message",
                json!({ "agentId": "agt_1", "message": "hi", "serverId": "no-such-host" }),
            )
            .await
            .unwrap_err();
        assert!(err.0.contains("no connected host"), "{}", err.0);
    }

    #[test]
    fn workspace_status_and_run_script() {
        let dir = std::env::temp_dir().join(format!("mcp-ws-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("package.json"),
            r#"{"scripts":{"hello":"echo hello-from-script"}}"#,
        )
        .unwrap();
        let cwd = dir.to_string_lossy().into_owned();
        let status = workspace_status(&cwd).unwrap();
        assert_eq!(status["isGitRepository"], false);
        let result = run_workspace_script(&cwd, "hello").unwrap();
        assert_eq!(result["success"], true);
        assert!(result["stdout"]
            .as_str()
            .unwrap()
            .contains("hello-from-script"));
        assert!(run_workspace_script(&cwd, "nope; rm -rf /").is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }
    #[test]
    fn run_script_drains_large_utf8_output_and_null_stdin() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("package.json"),
            r#"{"scripts":{"big":"python3 -c \"print('é'*40000)\"","read":"read x; echo read-done"}}"#,
        )
        .unwrap();
        let cwd = dir.path().to_string_lossy().into_owned();
        // 80 KiB of multi-byte output: exceeds the pipe buffer and
        // puts byte 65536 inside a character.
        let result = run_workspace_script(&cwd, "big").unwrap();
        assert_eq!(result["success"], true);
        let stdout = result["stdout"].as_str().unwrap();
        assert!(stdout.ends_with("…[truncated]"), "capped output");
        assert!(stdout.len() <= 65536 + "…[truncated]".len());
        // stdin is null, so `read` returns immediately.
        let result = run_workspace_script(&cwd, "read").unwrap();
        assert!(result["stdout"].as_str().unwrap().contains("read-done"));
    }

    #[test]
    fn run_script_detached_grandchild_returns_bounded() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("package.json"),
            r#"{"scripts":{"bg":"echo started; sleep 30 &"}}"#,
        )
        .unwrap();
        let cwd = dir.path().to_string_lossy().into_owned();
        let started = std::time::Instant::now();
        let result = run_workspace_script(&cwd, "bg").unwrap();
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "grandchild pipe stretched run_script: {:?}",
            started.elapsed()
        );
        assert_eq!(result["success"], true);
        assert!(result["stdout"].as_str().unwrap().contains("started"));
    }

    #[tokio::test]
    async fn durable_finish_intent_observes_remote_child_and_dispatches() {
        // Fake destination: hello -> server_info, then a multiplexed
        // agent.list poll -> one settled child. Observation never
        // forwards agent.subscribe (not forwardable: a plain
        // subscription would pollute the shared physical session);
        // it polls agent.list on a virtual channel scoped to
        // owner ∩ link grants (the local MCP observer is
        // owner-trusted; the link principal bounds the scope to
        // workspace.read+write here). The caller daemon owns the intent on
        // disk; observation dispatches into the parent queue and
        // consumes the stored subscription.
        use futures_util::{SinkExt, StreamExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
                        return;
                    };
                    let _ = ws.next().await; // hello
                    let info = json!({
                        "type": "session",
                        "message": { "payload": {
                            "status": "server_info",
                            "serverId": "dest-server",
                            "features": { "dottedRpc": true, "hostMultiplexing": true },
                            "permissions": ["workspace.read", "workspace.write"],
                        }},
                    });
                    let _ = ws
                        .send(tokio_tungstenite::tungstenite::Message::Text(
                            info.to_string().into(),
                        ))
                        .await;
                    while let Some(Ok(frame)) = ws.next().await {
                        if let tokio_tungstenite::tungstenite::Message::Text(text) = frame {
                            let value: Value = serde_json::from_str(&text).unwrap();
                            // Only answer a channel envelope scoped to
                            // exactly the link grants; a plain frame (or
                            // a wider scope) gets no reply, so the
                            // dispatch assertion below fails.
                            if value["type"] == "session"
                                && value["sessionPermissions"]
                                    == json!(["workspace.read", "workspace.write"])
                                && value["message"]["type"] == "agent.list.request"
                            {
                                let response = json!({
                                    "type": "session",
                                    "channelId": value["channelId"],
                                    "message": {
                                        "type": "agent.list.response",
                                        "requestId": value["message"]["requestId"],
                                        "payload": { "agents": [
                                            { "id": "child-1", "status": "idle" }
                                        ]},
                                    },
                                });
                                let _ = ws
                                    .send(tokio_tungstenite::tungstenite::Message::Text(
                                        response.to_string().into(),
                                    ))
                                    .await;
                            }
                        }
                    }
                });
            }
        });

        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(agents_providers::MockClient::new()))
            .await;
        core.start().await.unwrap();
        let parent = core
            .agents()
            .create(AgentSessionConfig {
                provider: "mock".to_string(),
                cwd: home.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        let registry = agents_core::HostRegistry::new(home.path());
        let view = registry
            .add(
                "producer",
                "dest",
                None,
                agents_core::HostTarget {
                    kind: "direct".into(),
                    url,
                    credential: None,
                    auth_kind: None,
                    extra: Default::default(),
                },
                false,
            )
            .unwrap();
        registry
            .pin_server_id(&view.registration_id, "dest-server", false)
            .unwrap();

        // Intent stored by a previous run; a fresh executor resumes it.
        finish_subscriptions::register(home.path(), &parent.id, "child-1", "dest-server").unwrap();
        let executor = CoreToolExecutor::new(core.clone())
            .with_finish_poll_interval(std::time::Duration::from_millis(10));
        executor.resume_finish_subscriptions().await;

        // 30s: the dispatch includes a real turn append;
        // a 10s budget expired under parallel build load
        // with the intent already consumed.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            let remaining = finish_subscriptions::load(home.path()).unwrap();
            let timeline = format!("{:?}", core.fetch_timeline(&parent.id, 0, 100).await);
            if remaining.is_empty() && timeline.contains("Remote subagent child-1") {
                assert!(timeline.contains("dest-server"), "{timeline}");
                assert!(timeline.contains("finished with status idle"), "{timeline}");
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "finish notice not dispatched; remaining={remaining:?} timeline={timeline}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
    }

    #[test]
    fn finish_observer_spawn_failure_leaves_no_started_mark() {
        // Spawning outside a runtime fails; the watch must not
        // be marked started, or resume would skip it forever in
        // this process. A later spawn inside a runtime works,
        // and the started mark clears when the observer ends.
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf()));
        let executor = CoreToolExecutor::new(core)
            .with_finish_poll_interval(std::time::Duration::from_millis(10));
        let subscription = finish_subscriptions::FinishSubscription {
            id: "fin-spawn-test".to_string(),
            caller_agent_id: "parent".to_string(),
            child_agent_id: "child".to_string(),
            server_id: "dest-server".to_string(),
            accepted: true,
            extra: Default::default(),
        };
        executor.spawn_finish_observer(subscription.clone());
        assert!(
            executor.finish_observers.lock().unwrap().live.is_empty(),
            "failed spawn marked the watch started"
        );
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            executor.spawn_finish_observer(subscription);
            assert_eq!(executor.finish_observers.lock().unwrap().live.len(), 1);
            // Unknown host + missing caller: the observer
            // settles and its started mark is cleaned up.
            for _ in 0..100 {
                if executor.finish_observers.lock().unwrap().live.is_empty() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            assert!(executor.finish_observers.lock().unwrap().live.is_empty());
        });
    }

    #[test]
    fn finish_observer_admission_caps_live_and_promotes_fifo() {
        fn sub(id: &str) -> finish_subscriptions::FinishSubscription {
            finish_subscriptions::FinishSubscription {
                id: id.to_string(),
                caller_agent_id: "parent".into(),
                child_agent_id: format!("child-{id}"),
                server_id: "dest".into(),
                accepted: true,
                extra: Default::default(),
            }
        }
        let mut state = FinishObserverState::default();
        // Cap 2: first two live, the rest queue FIFO, and
        // re-admitting a live or queued id is a duplicate,
        // never a second observer or queue entry.
        assert!(matches!(state.admit(sub("a"), 2), FinishAdmission::Live(_)));
        assert!(matches!(state.admit(sub("b"), 2), FinishAdmission::Live(_)));
        assert!(matches!(
            state.admit(sub("c"), 2),
            FinishAdmission::Deferred
        ));
        assert!(matches!(
            state.admit(sub("d"), 2),
            FinishAdmission::Deferred
        ));
        assert!(matches!(
            state.admit(sub("a"), 2),
            FinishAdmission::Duplicate
        ));
        assert!(matches!(
            state.admit(sub("c"), 2),
            FinishAdmission::Duplicate
        ));
        assert_eq!(state.live.len(), 2);
        assert_eq!(state.deferred.len(), 2);
        assert!(state.is_saturated(2));
        // Finishing promotes the oldest deferred intent into
        // the freed slot; live count never exceeds the cap.
        assert_eq!(state.finish("a", 2).unwrap().id, "c");
        assert_eq!(state.live.len(), 2);
        assert_eq!(state.finish("b", 2).unwrap().id, "d");
        assert!(state.finish("c", 2).is_none());
        assert_eq!(state.live.len(), 1);
        assert!(state.deferred.is_empty());
    }

    #[tokio::test]
    async fn resume_over_cap_store_spawns_at_most_cap_and_keeps_excess() {
        // Legacy/hand-written store past the registration cap:
        // resume must not spawn an observer per stored intent,
        // and the excess must stay stored + queued, not dropped.
        let home = tempfile::tempdir().unwrap();
        let excess = 5;
        let stored: Vec<Value> = (0..finish_subscriptions::MAX_FINISH_SUBSCRIPTIONS + excess)
            .map(|i| {
                json!({
                    "id": format!("fin-legacy-{i}"),
                    "callerAgentId": "parent",
                    "childAgentId": format!("child-{i}"),
                    "serverId": "dest-server",
                    "accepted": true,
                })
            })
            .collect();
        std::fs::write(
            finish_subscriptions::store_path(home.path()),
            Value::Array(stored).to_string(),
        )
        .unwrap();
        let core = AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf()));
        // Long poll interval: admitted observers sleep before
        // their first poll, so live/deferred counts are stable.
        let executor = CoreToolExecutor::new(core)
            .with_finish_poll_interval(std::time::Duration::from_secs(60));
        executor.resume_finish_subscriptions().await;
        {
            let state = executor.finish_observers.lock().unwrap();
            assert_eq!(
                state.live.len(),
                finish_subscriptions::MAX_FINISH_SUBSCRIPTIONS
            );
            assert_eq!(state.deferred.len(), excess);
            // FIFO: the first stored intents run first.
            assert_eq!(
                state.deferred.front().unwrap().id,
                format!(
                    "fin-legacy-{}",
                    finish_subscriptions::MAX_FINISH_SUBSCRIPTIONS
                )
            );
        }
        // Nothing was dropped from the durable store, and a
        // load-modify-save (remove one) preserves the excess.
        assert_eq!(
            finish_subscriptions::load(home.path()).unwrap().len(),
            finish_subscriptions::MAX_FINISH_SUBSCRIPTIONS + excess
        );
        finish_subscriptions::remove(home.path(), "fin-legacy-0").unwrap();
        assert_eq!(
            finish_subscriptions::load(home.path()).unwrap().len(),
            finish_subscriptions::MAX_FINISH_SUBSCRIPTIONS + excess - 1
        );
        // A second resume scan while saturated neither spawns
        // nor queues duplicates.
        executor.resume_finish_subscriptions().await;
        let state = executor.finish_observers.lock().unwrap();
        assert_eq!(
            state.live.len(),
            finish_subscriptions::MAX_FINISH_SUBSCRIPTIONS
        );
        assert_eq!(state.deferred.len(), excess);
    }

    #[tokio::test]
    async fn caller_agent_stamps_parent_on_create_agent() {
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(agents_providers::MockClient::new()))
            .await;
        core.start().await.unwrap();
        let project = core
            .create_project(&home.path().to_string_lossy())
            .await
            .unwrap();
        let parent_ws = core
            .create_workspace(
                &project.project_id,
                home.path().to_string_lossy().into_owned(),
                WorkspaceKind::LocalCheckout,
            )
            .await
            .unwrap();
        let parent = core
            .agents()
            .create(AgentSessionConfig {
                provider: "mock".to_string(),
                cwd: home.path().to_string_lossy().into_owned(),
                workspace_id: Some(parent_ws.workspace_id.clone()),
                ..Default::default()
            })
            .await
            .unwrap();
        let executor =
            CoreToolExecutor::new(core.clone()).with_caller_agent(Some(parent.id.clone()));
        let out = executor
            .call(
                "create_agent",
                json!({
                    "provider": "mock",
                    "cwd": home.path().to_string_lossy(),
                }),
            )
            .await
            .unwrap();
        let child_id = out["agentId"].as_str().unwrap();
        let child = core.snapshot(child_id).unwrap().record;
        assert_eq!(child.parent_agent_id(), Some(parent.id.as_str()));
        assert_eq!(
            child.workspace_id.as_deref(),
            Some(parent_ws.workspace_id.as_str())
        );
        // notifyOnFinish:false stamps the opt-out label; the
        // parent finish notice is suppressed for that child.
        let out = executor
            .call(
                "create_agent",
                json!({
                    "provider": "mock",
                    "cwd": home.path().to_string_lossy(),
                    "notifyOnFinish": false,
                }),
            )
            .await
            .unwrap();
        let quiet_id = out["agentId"].as_str().unwrap().to_string();
        let quiet = core.snapshot(&quiet_id).unwrap().record;
        assert_eq!(
            quiet
                .labels
                .get("paseo.notify-on-finish")
                .map(String::as_str),
            Some("false")
        );
        let baseline = core.finish_notices_settled();
        core.run_agent(&quiet_id, "work").await.unwrap();
        // Wait until the opted-out child's finish notice has
        // actually settled (skipped), not a fixed delay: the
        // negative outcome leaves nothing else to poll.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while core.finish_notices_settled() <= baseline {
            assert!(
                std::time::Instant::now() < deadline,
                "finish notice never settled ({} <= baseline {baseline})",
                core.finish_notices_settled()
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!(
            core.queued_messages(&parent.id).await.is_empty(),
            "no finish notice queued for opted-out child"
        );
        // Explicit true on a follow-up re-enables it.
        let sent = executor
            .call(
                "send_agent_message",
                json!({ "agentId": quiet_id, "message": "again", "notifyOnFinish": true }),
            )
            .await
            .unwrap();
        // Local admission guidance rides the result.
        assert!(
            sent["guidance"]
                .as_str()
                .is_some_and(|g| g.contains("starts a turn now")),
            "{sent}"
        );
        assert!(!core
            .snapshot(&quiet_id)
            .unwrap()
            .record
            .labels
            .contains_key("paseo.notify-on-finish"));
    }

    #[tokio::test]
    async fn create_agent_blank_prompt_rejected_without_creating() {
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(agents_providers::MockClient::new()))
            .await;
        core.start().await.unwrap();
        let executor = CoreToolExecutor::new(core.clone());
        let err = executor
            .call(
                "create_agent",
                json!({
                    "provider": "mock",
                    "cwd": home.path().to_string_lossy(),
                    "prompt": "   ",
                }),
            )
            .await
            .unwrap_err();
        assert!(err.0.contains("must be non-empty"), "{}", err.0);
        assert!(core.list_snapshots(true, true).is_empty());
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn create_agent_detached_initial_turn_admitted_under_slot_and_parse_budget() {
        // The initial turn outlives the create request, so it
        // is admitted before creation under its own slot plus
        // a retained-prompt parse charge, both held by the
        // spawned run: past either bound the create refuses
        // `resource_limit` and creates no agent.
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(
            agents_providers::MockClient::new()
                .with_run_delay(std::time::Duration::from_millis(1500)),
        ))
        .await;
        core.start().await.unwrap();
        let mut executor = CoreToolExecutor::new(core.clone());
        executor.detached_initial_turns = Arc::new(tokio::sync::Semaphore::new(1));
        let budget = agents_core::parse_budget::ParseBudget::new(4096);
        executor.detached_parse_budget = budget.clone();
        let create_with_prompt = |prompt: &str| {
            json!({
                "provider": "mock",
                "cwd": home.path().to_string_lossy(),
                "prompt": prompt,
            })
        };

        // Retained prompt past the parse budget: refused
        // before creation, slot untouched.
        executor.detached_parse_budget = agents_core::parse_budget::ParseBudget::new(16);
        let err = executor
            .call("create_agent", create_with_prompt("hang please"))
            .await
            .unwrap_err();
        assert!(err.0.starts_with("resource_limit"), "{}", err.0);
        assert!(core.list_snapshots(true, true).is_empty());
        assert_eq!(executor.detached_initial_turns.available_permits(), 1);
        executor.detached_parse_budget = budget.clone();

        // First create+prompt admits and hangs in its turn,
        // holding the only slot and the prompt charge.
        let created = executor
            .call("create_agent", create_with_prompt("hang please"))
            .await
            .unwrap();
        assert!(created["agentId"].is_string(), "{created}");
        assert_eq!(executor.detached_initial_turns.available_permits(), 0);
        assert_eq!(budget.used_bytes(), "hang please".len() + 64);

        // Second create+prompt cannot admit its detached
        // turn: refused, and no second agent is created.
        let err = executor
            .call("create_agent", create_with_prompt("hang again"))
            .await
            .unwrap_err();
        assert!(err.0.starts_with("resource_limit"), "{}", err.0);
        assert_eq!(core.list_snapshots(true, true).len(), 1);

        // A create without a prompt needs no admission.
        let created = executor
            .call(
                "create_agent",
                json!({
                    "provider": "mock",
                    "cwd": home.path().to_string_lossy(),
                }),
            )
            .await
            .unwrap();
        assert!(created["agentId"].is_string(), "{created}");

        // The turn settles and releases slot + charge.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while executor.detached_initial_turns.available_permits() != 1 || budget.used_bytes() != 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "detached admission never released: permits={} used={}",
                executor.detached_initial_turns.available_permits(),
                budget.used_bytes()
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        core.stop().await.unwrap();
    }

    #[tokio::test]
    async fn switch_provider_tool_switches_and_rejects_steer() {
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(agents_providers::MockClient::with_provider(
            "mock",
        )))
        .await;
        core.register_provider(Arc::new(agents_providers::MockClient::with_provider(
            "mock2",
        )))
        .await;
        core.start().await.unwrap();
        let agent = core
            .agents()
            .create(AgentSessionConfig {
                provider: "mock".to_string(),
                cwd: home.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        let executor = CoreToolExecutor::new(core.clone());
        // Steer and an empty prompt fail before admission.
        for args in [
            json!({ "agentId": agent.id, "provider": "mock2", "prompt": "go", "activeTurnBehavior": "steer" }),
            json!({ "agentId": agent.id, "provider": "mock2", "prompt": "  " }),
        ] {
            let err = executor.call("switch_provider", args).await.unwrap_err();
            // Enum errors no longer echo the supplied value
            // (loop 68 echo caps), so the steer refusal names
            // the field and the allowed set instead.
            assert!(
                err.0.contains("activeTurnBehavior") || err.0.contains("non-empty"),
                "{}",
                err.0
            );
        }
        assert_eq!(core.snapshot(&agent.id).unwrap().record.provider, "mock");
        let out = executor
            .call(
                "switch_provider",
                json!({
                    "agentId": agent.id,
                    "provider": "mock2",
                    "prompt": "continue on mock2",
                    "activeTurnBehavior": "queue",
                }),
            )
            .await
            .unwrap();
        assert_eq!(out["agentId"], agent.id);
        assert_eq!(out["accepted"], true);
        assert_eq!(out["queued"], false);
        assert_eq!(out["provider"], "mock2");
        assert!(out["messageId"].as_str().unwrap().starts_with("switch-"));
        assert_eq!(core.snapshot(&agent.id).unwrap().record.provider, "mock2");
        // Schema pins the required fields and the behavior enum.
        let schema = tool_input_schema("switch_provider");
        assert_eq!(schema["required"], json!(["agentId", "provider"]));
        // oneOf over non-null presence: prompt:null with a
        // message (and vice versa) is exactly-one, not both.
        let present = |field: &str| {
            let mut properties = serde_json::Map::new();
            properties.insert(field.to_string(), json!({ "not": { "type": "null" } }));
            json!({ "properties": properties, "required": [field] })
        };
        assert_eq!(
            schema["oneOf"],
            json!([
                { "allOf": [present("prompt"), { "not": present("message") }] },
                { "allOf": [present("message"), { "not": present("prompt") }] }
            ])
        );
        assert_eq!(
            schema["properties"]["activeTurnBehavior"]["enum"],
            json!(["queue", "direct", "interrupt", null])
        );
        assert_eq!(
            schema["properties"]["serverId"]["type"],
            json!(["string", "null"])
        );
    }

    #[test]
    fn local_queue_list_oversize_becomes_invalidation() {
        // Grandfathered oversize queue, answered from the
        // descriptor alone (the executor returns this before
        // `queue_snapshot` clones any row): rows withheld,
        // cursor/held preserved, same key set as a whole
        // snapshot. The cached total is what counts — no
        // 48 MiB of row text is built here.
        let descriptor = agents_core::QueueSnapshotDescriptor {
            agent_id: "a1".into(),
            held: true,
            cursor: "e:1".into(),
            cached_bytes: MAX_QUEUE_SNAPSHOT_BYTES + 1,
        };
        assert!(queue_snapshot_oversize(&descriptor));
        assert_eq!(
            queue_invalidated_json(&descriptor.agent_id, descriptor.held, &descriptor.cursor),
            json!({
                "agentId": "a1",
                "held": true,
                "messages": [],
                "cursor": "e:1",
                "unchanged": false,
                "invalidated": true,
            })
        );
        assert!(!queue_snapshot_oversize(
            &agents_core::QueueSnapshotDescriptor {
                cached_bytes: 128,
                ..descriptor.clone()
            }
        ));

        // A snapshot built under the cap keeps its rows; one
        // that grew past it since the descriptor read
        // invalidates instead of sending whole.
        let row = agents_core::QueuedMessage {
            message_id: "m1".into(),
            text: "hi".into(),
            sender: agents_core::tasks::MessageSenderKind::Human,
            behavior: agents_core::tasks::ActiveTurnBehavior::Queue,
            seq: 1,
            provider_switch: None,
            dispatching: false,
            has_receipt: false,
        };
        let small = agents_core::QueueSnapshot {
            agent_id: "a1".into(),
            held: false,
            cached_bytes: serde_json::to_string(&row).unwrap().len(),
            messages: vec![row],
            cursor: "e:1".into(),
        };
        let payload = queue_snapshot_json_bounded(&small);
        assert_eq!(payload["messages"][0]["text"], "hi");
        assert_eq!(payload["invalidated"], false);
        assert_eq!(payload["unchanged"], false);
        // The estimate bounds the real payload from above.
        assert!(
            queue_payload_estimate(small.cached_bytes, &small.agent_id, &small.cursor)
                >= serde_json::to_string(&payload).unwrap().len()
        );
        let big = agents_core::QueueSnapshot {
            held: true,
            cached_bytes: MAX_QUEUE_SNAPSHOT_BYTES + 1,
            ..small
        };
        let payload = queue_snapshot_json_bounded(&big);
        assert_eq!(payload["invalidated"], true);
        assert_eq!(payload["messages"], json!([]));
        assert_eq!(payload["held"], true);
        assert_eq!(payload["cursor"], "e:1");
        assert_eq!(payload["unchanged"], false);
    }

    #[tokio::test]
    async fn queue_tools_list_withdraw_promote() {
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(agents_providers::MockClient::new()))
            .await;
        core.start().await.unwrap();
        let agent = core
            .agents()
            .create(AgentSessionConfig {
                provider: "mock".to_string(),
                cwd: home.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        // Seed a held queue: one dispatched prompt creates the
        // queue entry, Stop holds it, the next prompt stays queued.
        core.send_message(
            &agent.id,
            "seed",
            MessageSenderKind::Human,
            Some(agents_core::ActiveTurnBehavior::Queue),
            None,
        )
        .await
        .unwrap();
        core.interrupt_agent(&agent.id).await.unwrap();
        for message_id in ["q1", "q2"] {
            let receipt = core
                .send_message(
                    &agent.id,
                    &format!("queued {message_id}"),
                    MessageSenderKind::Human,
                    Some(agents_core::ActiveTurnBehavior::Queue),
                    Some(message_id),
                )
                .await
                .unwrap();
            assert_eq!(receipt.status, agents_core::SendMessageStatus::Queued);
        }
        let executor = CoreToolExecutor::new(core.clone());
        let out = executor
            .call("list_agent_queue", json!({ "agentId": agent.id }))
            .await
            .unwrap();
        assert_eq!(out["held"], true);
        assert_eq!(out["messages"][0]["messageId"], "q1");
        assert_eq!(out["messages"][1]["messageId"], "q2");
        let out = executor
            .call(
                "withdraw_queued_message",
                json!({ "agentId": agent.id, "messageId": "q1" }),
            )
            .await
            .unwrap();
        assert_eq!(out["withdrawn"], true);
        assert_eq!(out["message"]["text"], "queued q1");
        // A queue-behaviour promote is refused before dispatch.
        let err = executor
            .call(
                "promote_queued_message",
                json!({ "agentId": agent.id, "messageId": "q2", "activeTurnBehavior": "queue" }),
            )
            .await
            .unwrap_err();
        assert!(err.0.contains("steer"), "{}", err.0);
        let out = executor
            .call(
                "promote_queued_message",
                json!({ "agentId": agent.id, "messageId": "q2", "activeTurnBehavior": "interrupt" }),
            )
            .await
            .unwrap();
        assert_eq!(out["queued"], false);
        assert_eq!(out["status"], "dispatched");
        let out = executor
            .call("list_agent_queue", json!({ "agentId": agent.id }))
            .await
            .unwrap();
        assert_eq!(out["messages"], json!([]));
        let schema = tool_input_schema("promote_queued_message");
        assert_eq!(schema["required"], json!(["agentId", "messageId"]));
        assert_eq!(
            schema["properties"]["activeTurnBehavior"]["enum"],
            json!(["steer", "interrupt", null])
        );
        assert_eq!(
            schema["properties"]["serverId"]["type"],
            json!(["string", "null"])
        );
    }

    #[tokio::test]
    async fn rewind_agent_tool_retires_and_schema() {
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(agents_providers::MockClient::new()))
            .await;
        core.start().await.unwrap();
        let agent = core
            .agents()
            .create(AgentSessionConfig {
                provider: "mock".to_string(),
                cwd: home.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        core.run_agent(&agent.id, "first").await.unwrap();
        core.run_agent(&agent.id, "second").await.unwrap();
        let rows = core.fetch_timeline(&agent.id, 0, 200).await;
        let second_user = rows
            .iter()
            .filter_map(|r| match &r.kind {
                agents_core::TimelineKind::UserMessage { message_id, .. } => {
                    Some(message_id.clone())
                }
                _ => None,
            })
            .nth(1)
            .unwrap();
        let executor = CoreToolExecutor::new(core.clone());
        let err = executor
            .call(
                "rewind_agent",
                json!({ "agentId": agent.id, "messageId": "nope" }),
            )
            .await
            .unwrap_err();
        assert!(err.0.contains("not found"), "{}", err.0);
        let out = executor
            .call(
                "rewind_agent",
                json!({ "agentId": agent.id, "messageId": second_user }),
            )
            .await
            .unwrap();
        assert_eq!(out["agentId"], agent.id);
        assert_eq!(out["retired"], 2);
        assert_eq!(core.fetch_timeline(&agent.id, 0, 200).await.len(), 2);
        let schema = tool_input_schema("rewind_agent");
        assert_eq!(schema["required"], json!(["agentId", "messageId"]));
        assert_eq!(
            schema["properties"]["serverId"]["type"],
            json!(["string", "null"])
        );
    }

    #[test]
    fn unknown_tool_args_echo_is_truncated_and_count_capped() {
        let mut args = serde_json::Map::new();
        for i in 0..20 {
            args.insert(
                format!("unknown{i:02}-{}", "x".repeat(500)),
                serde_json::json!(1),
            );
        }
        let err = validate_tool_args("list_agents", &Value::Object(args))
            .unwrap_err()
            .0;
        assert!(err.contains("and 4 more"), "{err}");
        assert!(err.contains("[truncated, 510 bytes total]"), "{err}");
        assert!(err.len() < 3000, "echo bounded: {} bytes", err.len());
    }

    #[tokio::test]
    async fn no_browser_tools_and_unknown_args_rejected() {
        let server = mock_server();
        let names: Vec<String> = server
            .list_tools()
            .iter()
            .map(|t| t["name"].as_str().unwrap().to_string())
            .collect();
        assert!(
            !names.iter().any(|n| n.starts_with("browser_")),
            "{names:?}"
        );
        // Browser call is now an unknown tool, not a listed stub.
        let resp = server
            .handle_request(
                r#"{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"browser_new_tab","arguments":{"url":"https://example.com"}}}"#,
            )
            .await
            .unwrap();
        let v: Value = serde_json::from_str(&resp).unwrap();
        assert_eq!(v["error"]["code"], -32602);
        // Unknown argument key: invalid params, executor never runs.
        let resp = server
            .handle_request(
                r#"{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"list_agents","arguments":{"backgroud":true}}}"#,
            )
            .await
            .unwrap();
        let v: Value = serde_json::from_str(&resp).unwrap();
        assert_eq!(v["error"]["code"], -32602);
        assert!(v["error"]["message"]
            .as_str()
            .unwrap()
            .contains("backgroud"));
        // Wrong-typed known argument is rejected too.
        assert!(validate_tool_args(
            "create_workspace",
            &json!({ "cwd": "/tmp", "kind": "worktre" })
        )
        .is_err());
        assert!(validate_tool_args(
            "create_agent",
            &json!({ "provider": "mock", "cwd": "/tmp", "background": "yes" })
        )
        .is_err());
        // Enum values are the executor's domain error, not the
        // validator's (switch_provider steer guidance depends on it).
        assert_eq!(
            tool_input_schema("respond_to_permission")["properties"]["behavior"]["enum"],
            json!(["allow", "deny"])
        );
    }

    #[tokio::test]
    async fn permission_behavior_required_and_schedule_fields_round_trip() {
        let home = tempfile::tempdir().unwrap();
        let core = AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf()));
        let executor = CoreToolExecutor::new(core);
        // Omitted behavior is not consent.
        let err = executor
            .call(
                "respond_to_permission",
                json!({ "agentId": "a", "requestId": "r" }),
            )
            .await
            .unwrap_err();
        assert!(err.0.contains("behavior"), "{}", err.0);
        assert_eq!(
            tool_input_schema("respond_to_permission")["required"],
            json!(["agentId", "requestId", "behavior"])
        );
        // everyMs + name + maxRuns persist on create.
        let created = executor
            .call(
                "schedule_create",
                json!({
                    "prompt": "ping",
                    "everyMs": 60000,
                    "name": "nightly",
                    "maxRuns": 3,
                    "provider": "mock",
                    "cwd": home.path().to_string_lossy(),
                    "thinkingOptionId": "high",
                    "title": "Nightly run",
                    "featureValues": { "fast_mode": true },
                    "systemPrompt": "be terse",
                    "mcpServers": { "docs": { "type": "stdio", "command": "docs-mcp" } },
                }),
            )
            .await
            .unwrap();
        assert_eq!(created["schedule"]["name"], "nightly");
        // Full target config persists in the documented shape.
        let config = &created["schedule"]["target"]["config"];
        assert_eq!(config["thinkingOptionId"], "high");
        assert_eq!(config["title"], "Nightly run");
        assert_eq!(config["featureValues"]["fast_mode"], true);
        assert_eq!(config["systemPrompt"], "be terse");
        assert_eq!(config["mcpServers"]["docs"]["command"], "docs-mcp");
        // agentId + new-agent fields conflict explicitly, and a
        // missing target agent is refused at creation.
        assert!(executor
            .call(
                "schedule_create",
                json!({ "prompt": "x", "everyMs": 1000, "agentId": "a", "provider": "mock", "cwd": "/tmp" }),
            )
            .await
            .is_err());
        assert!(executor
            .call(
                "schedule_create",
                json!({ "prompt": "x", "everyMs": 1000, "agentId": "missing" }),
            )
            .await
            .is_err());
        assert_eq!(created["schedule"]["maxRuns"], 3);
        assert_eq!(created["schedule"]["cadence"]["everyMs"], 60000);
        let id = created["scheduleId"].as_str().unwrap().to_string();
        // cron + everyMs conflict is explicit.
        assert!(executor
            .call(
                "schedule_create",
                json!({ "prompt": "x", "cron": "0 9 * * *", "everyMs": 1000, "agentId": "a" }),
            )
            .await
            .is_err());
        // Update name/maxRuns, then clear both with null.
        let updated = executor
            .call(
                "schedule_update",
                json!({ "scheduleId": id, "name": "weekly", "maxRuns": 5 }),
            )
            .await
            .unwrap();
        assert_eq!(updated["schedule"]["name"], "weekly");
        assert_eq!(updated["schedule"]["maxRuns"], 5);
        let cleared = executor
            .call(
                "schedule_update",
                json!({ "scheduleId": id, "name": null, "maxRuns": null }),
            )
            .await
            .unwrap();
        assert!(cleared["schedule"]["name"].is_null());
        assert!(cleared["schedule"]["maxRuns"].is_null());
        // Attachments refuse recursively on schedule tools:
        // nested in a target field or top-level, create and
        // update alike, naming the path — never dropped by
        // the flat target builder or routed-param whitelist.
        for (name, args, needle) in [
            (
                "schedule_create",
                json!({ "prompt": "x", "everyMs": 1000, "provider": "mock",
                    "cwd": home.path().to_string_lossy(),
                    "providerOptions": { "images": [{ "data": "AA==" }] } }),
                "providerOptions.images",
            ),
            (
                "schedule_create",
                json!({ "prompt": "x", "everyMs": 1000, "provider": "mock",
                    "cwd": home.path().to_string_lossy(),
                    "attachments": [{ "id": "f1" }] }),
                "'attachments'",
            ),
            (
                "schedule_update",
                json!({ "scheduleId": id, "prompt": "must not apply",
                    "images": [{}] }),
                "'images'",
            ),
            // Routed alike: the refusal fires before routing,
            // so a serverId call carries the same prefix
            // without reaching the destination.
            (
                "schedule_create",
                json!({ "prompt": "x", "everyMs": 1000, "provider": "mock",
                    "cwd": home.path().to_string_lossy(), "serverId": "dest",
                    "attachments": [{ "id": "f1" }] }),
                "'attachments'",
            ),
        ] {
            let err = executor.call(name, args).await.unwrap_err();
            assert!(
                err.0.starts_with("attachments_unsupported: "),
                "{name}: {}",
                err.0
            );
            assert!(err.0.contains(needle), "{name}: {}", err.0);
            assert!(err.0.contains("not supported"), "{name}: {}", err.0);
        }
        // Agent-creation fields are not schedule_create args.
        for field in ["workspaceId", "background", "autoArchive", "notifyOnFinish"] {
            let mut args = json!({ "prompt": "x", "everyMs": 1000,
                "provider": "mock", "cwd": home.path().to_string_lossy() });
            args[field] = json!(true);
            let err = executor.call("schedule_create", args).await.unwrap_err();
            assert!(err.0.contains(field), "{field}: {}", err.0);
        }
        // Nothing above persisted or mutated. An update with
        // only empty images/attachments carries no field to
        // change: the core refuses the empty no-op here too
        // (CLI/daemon parity), it is not a silent success.
        let listed = executor.call("schedule_list", json!({})).await.unwrap();
        assert_eq!(listed["schedules"].as_array().unwrap().len(), 1, "{listed}");
        assert_eq!(listed["schedules"][0]["prompt"], "ping", "{listed}");
        let err = executor
            .call(
                "schedule_update",
                json!({ "scheduleId": id, "images": [], "attachments": [] }),
            )
            .await
            .unwrap_err();
        assert!(err.0.contains("at least one field"), "{}", err.0);
    }

    #[tokio::test]
    async fn local_list_tools_byte_budget_parity_and_resource_limit() {
        // Parity: visit-built rows keep the established
        // shapes. Budget: a small injected budget stops each
        // list tool with resource_limit instead of returning
        // a partial listing.
        let home = tempfile::tempdir().unwrap();
        let cwd = home.path().to_string_lossy().into_owned();
        let core = AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(agents_providers::MockClient::new()))
            .await;
        core.start().await.unwrap();
        let executor = CoreToolExecutor::new(core.clone());
        executor
            .call("create_agent", json!({ "provider": "mock", "cwd": cwd }))
            .await
            .unwrap();
        executor
            .call("create_workspace", json!({ "cwd": cwd }))
            .await
            .unwrap();
        executor
            .call(
                "schedule_create",
                json!({ "prompt": "ping", "everyMs": 60000,
                        "provider": "mock", "cwd": cwd }),
            )
            .await
            .unwrap();
        for (tool, key) in [
            ("list_agents", "agents"),
            ("list_workspaces", "workspaces"),
            ("schedule_list", "schedules"),
        ] {
            let listed = executor.call(tool, json!({})).await.unwrap();
            assert_eq!(listed[key].as_array().unwrap().len(), 1, "{tool}: {listed}");
        }
        let schedules = executor.call("schedule_list", json!({})).await.unwrap();
        assert_eq!(schedules["schedules"][0]["totalRuns"], 0);
        let workspaces = executor.call("list_workspaces", json!({})).await.unwrap();
        assert!(
            workspaces["workspaces"][0].get("forgeWeb").is_none(),
            "local list never derives forgeWeb: {workspaces}"
        );
        let small = CoreToolExecutor::new(core.clone()).with_list_byte_budget(64);
        for tool in ["list_agents", "list_workspaces", "schedule_list"] {
            let err = small.call(tool, json!({})).await.unwrap_err();
            assert!(err.0.starts_with("resource_limit: "), "{tool}: {}", err.0);
        }
        let hosts = executor.call("list_hosts", json!({})).await.unwrap();
        assert!(
            hosts["hosts"].is_array() && hosts["self"]["serverId"].is_string(),
            "{hosts}"
        );
        let listed = executor.call("list_agents", json!({})).await.unwrap();
        let agent_id = listed["agents"][0]["id"].as_str().unwrap().to_string();
        let err = small
            .call("agent_logs", json!({ "agentId": agent_id }))
            .await
            .unwrap_err();
        assert!(
            err.0.starts_with("resource_limit: "),
            "agent_logs: {}",
            err.0
        );
        // wholeTurns keeps the never-split exemption.
        small
            .call(
                "agent_logs",
                json!({ "agentId": agent_id, "wholeTurns": true }),
            )
            .await
            .unwrap();
        core.stop().await.unwrap();
    }

    #[test]
    fn enum_and_timezone_errors_do_not_echo_supplied_value() {
        let hostile = "x".repeat(100_000);
        let err = validate_tool_args(
            "schedule_create",
            &json!({ "prompt": "x", "cron": "0 9 * * *", "timezone": hostile,
                     "provider": "mock", "cwd": "/tmp" }),
        )
        .unwrap_err();
        assert!(err.0.len() < 300, "{}", err.0.len());
        assert!(err.0.contains("argument 'timezone' is not supported yet"));
        // Enum field (direction on agent_logs is tail|after|before).
        let err = validate_tool_args(
            "agent_logs",
            &json!({ "agentId": "a", "direction": "x".repeat(100_000) }),
        )
        .unwrap_err();
        assert!(err.0.len() < 300, "{}", err.0.len());
        assert!(err.0.contains("must be one of"), "{}", err.0);
    }

    #[tokio::test]
    async fn missing_required_arguments_are_invalid_params() {
        let server = mock_server();
        // Missing, blank, and one-of violations are uniform
        // -32602 invalid params; the executor never runs and no
        // isError result is produced.
        for (name, args) in [
            ("send_agent_message", json!({})),
            ("send_agent_message", json!({ "agentId": "a" })),
            (
                "send_agent_message",
                json!({ "agentId": "  ", "message": "hi" }),
            ),
            ("create_agent", json!({ "provider": "mock" })),
            ("create_agent", json!({ "provider": "", "cwd": "/tmp" })),
            ("cancel_agent", json!({})),
            ("schedule_pause", json!({ "scheduleId": "" })),
            (
                "respond_to_permission",
                json!({ "agentId": "a", "requestId": "r" }),
            ),
            // switch_provider prompt/message one-of.
            (
                "switch_provider",
                json!({ "agentId": "a", "provider": "mock2" }),
            ),
            (
                "switch_provider",
                json!({ "agentId": "a", "provider": "mock2", "prompt": "x", "message": "y" }),
            ),
            (
                "switch_provider",
                json!({ "agentId": "a", "provider": "mock2", "message": "  " }),
            ),
            // notifyAgentId without serverId is rejected, not ignored.
            (
                "create_agent",
                json!({ "provider": "mock", "cwd": "/tmp", "notifyAgentId": "parent" }),
            ),
            (
                "send_agent_message",
                json!({ "agentId": "a", "message": "hi", "notifyAgentId": "parent", "serverId": " " }),
            ),
            // Negative / zero unsigned fields via schema minimum.
            (
                "schedule_create",
                json!({ "prompt": "x", "everyMs": -5, "provider": "mock", "cwd": "/tmp" }),
            ),
            (
                "schedule_create",
                json!({ "prompt": "x", "everyMs": 0, "provider": "mock", "cwd": "/tmp" }),
            ),
            (
                "schedule_create",
                json!({ "prompt": "x", "everyMs": 1000, "maxRuns": -1, "provider": "mock", "cwd": "/tmp" }),
            ),
            (
                "schedule_update",
                json!({ "scheduleId": "s1", "maxRuns": -2 }),
            ),
            // Non-UTC schedule timezones (core is UTC-only).
            (
                "schedule_create",
                json!({ "prompt": "x", "cron": "0 9 * * *", "timezone": "Europe/Berlin", "provider": "mock", "cwd": "/tmp" }),
            ),
            (
                "schedule_update",
                json!({ "scheduleId": "s1", "timezone": "America/New_York" }),
            ),
            (
                "schedule_update",
                json!({ "scheduleId": "s1", "cron": "0 9 * * *", "timezone": "  " }),
            ),
            // Keyed create_agent omits prompt.
            (
                "create_agent",
                json!({ "provider": "mock", "cwd": "/tmp", "idempotencyKey": "k1", "prompt": "hi" }),
            ),
            // Blank optional strings are never values or
            // silently-dropped absences.
            (
                "create_agent",
                json!({ "provider": "mock", "cwd": "/tmp", "model": " " }),
            ),
            (
                "create_agent",
                json!({ "provider": "mock", "cwd": "/tmp", "thinkingOptionId": "" }),
            ),
            (
                "create_agent",
                json!({ "provider": "mock", "cwd": "/tmp", "workspaceId": "  " }),
            ),
            (
                "create_agent",
                json!({ "provider": "mock", "cwd": "/tmp", "title": " ", "modeId": "" }),
            ),
            (
                "create_agent",
                json!({ "provider": "mock", "cwd": "/tmp", "prompt": "  " }),
            ),
            (
                "switch_provider",
                json!({ "agentId": "a", "provider": "mock2", "prompt": "go", "model": " " }),
            ),
            (
                "switch_provider",
                json!({ "agentId": "a", "provider": "mock2", "prompt": "go", "thinkingOptionId": "" }),
            ),
            (
                "create_workspace",
                json!({ "cwd": "/tmp", "projectId": " " }),
            ),
            ("fork_agent", json!({ "agentId": "a", "title": " " })),
            (
                "schedule_create",
                json!({ "prompt": "x", "cron": "0 9 * * *", "provider": "mock", "cwd": "/tmp", "model": " ", "title": "" }),
            ),
            (
                "schedule_create",
                json!({ "prompt": "x", "everyMs": 1000, "provider": "mock", "cwd": "/tmp", "modeId": " " }),
            ),
            (
                "schedule_create",
                json!({ "prompt": "x", "everyMs": 1000, "provider": "mock", "cwd": "/tmp", "thinkingOptionId": "" }),
            ),
            (
                "schedule_create",
                json!({ "prompt": "x", "everyMs": 1000, "provider": "mock", "cwd": "/tmp", "systemPrompt": " " }),
            ),
            (
                "schedule_create",
                json!({ "prompt": "x", "everyMs": 1000, "provider": "mock", "cwd": "/tmp", "name": "" }),
            ),
            (
                "schedule_update",
                json!({ "scheduleId": "s1", "name": " " }),
            ),
            (
                "schedule_update",
                json!({ "scheduleId": "s1", "cron": " " }),
            ),
            (
                "schedule_update",
                json!({ "scheduleId": "s1", "prompt": "" }),
            ),
            (
                "list_agent_queue",
                json!({ "agentId": "a", "sinceCursor": " " }),
            ),
            (
                "respond_to_permission",
                json!({ "agentId": "a", "requestId": "r", "behavior": "allow", "selectedActionId": " " }),
            ),
        ] {
            let req = json!({
                "jsonrpc": "2.0", "id": 9, "method": "tools/call",
                "params": { "name": name, "arguments": args },
            });
            let resp = server.handle_request(&req.to_string()).await.unwrap();
            let v: Value = serde_json::from_str(&resp).unwrap();
            assert_eq!(v["error"]["code"], -32602, "{name} {args}: {v}");
            assert!(v["result"].is_null(), "{name} {args}: {v}");
        }
        // Blank/oversized idempotency keys are -32602 too,
        // optional (create/send) and required (withdraw)
        // alike; a 256-byte key still validates.
        let oversized = "k".repeat(257);
        for (name, args) in [
            (
                "create_agent",
                json!({ "provider": "mock", "cwd": "/tmp", "idempotencyKey": "  " }),
            ),
            (
                "create_agent",
                json!({ "provider": "mock", "cwd": "/tmp", "idempotencyKey": oversized }),
            ),
            (
                "create_workspace",
                json!({ "cwd": "/tmp", "idempotencyKey": "" }),
            ),
            (
                "send_agent_message",
                json!({ "agentId": "a", "message": "hi", "messageId": " " }),
            ),
            (
                "send_agent_message",
                json!({ "agentId": "a", "message": "hi", "messageId": oversized }),
            ),
            (
                "withdraw_queued_message",
                json!({ "agentId": "a", "messageId": oversized }),
            ),
        ] {
            let req = json!({
                "jsonrpc": "2.0", "id": 9, "method": "tools/call",
                "params": { "name": name, "arguments": args },
            });
            let resp = server.handle_request(&req.to_string()).await.unwrap();
            let v: Value = serde_json::from_str(&resp).unwrap();
            assert_eq!(v["error"]["code"], -32602, "{name} {args}: {v}");
        }
        assert!(validate_tool_args(
            "create_agent",
            &json!({ "provider": "mock", "cwd": "/tmp", "idempotencyKey": "k".repeat(256) })
        )
        .is_ok());
        // The bound is bytes, not chars: 128 two-byte chars fit,
        // 129 do not (schema carries no maxLength to say else).
        assert!(validate_tool_args(
            "create_agent",
            &json!({ "provider": "mock", "cwd": "/tmp", "idempotencyKey": "é".repeat(128) })
        )
        .is_ok());
        assert!(validate_tool_args(
            "create_agent",
            &json!({ "provider": "mock", "cwd": "/tmp", "idempotencyKey": "é".repeat(129) })
        )
        .is_err());
        // The message alias alone satisfies the one-of, and
        // notifyAgentId with a serverId passes validation.
        assert!(validate_tool_args(
            "switch_provider",
            &json!({ "agentId": "a", "provider": "mock2", "message": "go" })
        )
        .is_ok());
        assert!(validate_tool_args(
            "create_agent",
            &json!({ "provider": "mock", "cwd": "/tmp", "notifyAgentId": "p", "serverId": "dest" })
        )
        .is_ok());
        assert_eq!(
            tool_input_schema("schedule_create")["properties"]["everyMs"]["minimum"],
            1000
        );
        assert_eq!(
            tool_input_schema("schedule_create")["properties"]["maxRuns"]["minimum"],
            0
        );
    }

    #[test]
    fn custom_tool_schema_is_open_or_declared_never_closed_empty() {
        // No schema in the table: open object, no
        // additionalProperties:false claiming zero arguments.
        let schema = tool_input_schema("my_custom_tool");
        assert_eq!(schema, json!({ "type": "object" }));
        // A declared catalog schema is advertised as-is.
        let mut catalog = ToolCatalog::default();
        catalog.register(agents_core::tools::ToolDefinition {
            id: "my_custom_tool".to_string(),
            name: "my_custom_tool".to_string(),
            description: "custom".to_string(),
            input_schema: Some(json!({
                "type": "object",
                "properties": { "q": { "type": "string" } },
                "required": ["q"],
            })),
            group: None,
            read_only: false,
            destructive: false,
        });
        catalog.register(agents_core::tools::ToolDefinition {
            id: "bare_custom_tool".to_string(),
            name: "bare_custom_tool".to_string(),
            description: "bare".to_string(),
            input_schema: None,
            group: None,
            read_only: false,
            destructive: false,
        });
        let server = McpServer::with_catalog(
            catalog,
            Arc::new(MockExecutor {
                results: HashMap::new(),
            }),
        );
        let tools = server.list_tools();
        let custom = tools
            .iter()
            .find(|t| t["name"] == "my_custom_tool")
            .unwrap();
        assert_eq!(custom["inputSchema"]["required"], json!(["q"]));
        let bare = tools
            .iter()
            .find(|t| t["name"] == "bare_custom_tool")
            .unwrap();
        assert_eq!(bare["inputSchema"], json!({ "type": "object" }));
        // Annotations are always explicit: a custom tool
        // with no classification is neither hint, never
        // destructive-by-default.
        assert_eq!(
            bare["annotations"],
            json!({ "readOnlyHint": false, "destructiveHint": false })
        );
    }

    #[test]
    fn schedule_target_moves_large_fields_and_preserves_errors() {
        let system_prompt = "s".repeat(4096);
        let ptr = system_prompt.as_ptr();
        let mut args = json!({
            "provider": "mock", "cwd": "/tmp",
            "providerOptions": { "a": 1 }, "featureValues": { "b": 2 },
            "mcpServers": { "srv": { "type": "stdio", "command": "x" } },
        });
        args["systemPrompt"] = Value::String(system_prompt);
        let target = schedule_target_arg(&mut args).unwrap();
        match target {
            ScheduleTarget::NewAgent {
                system_prompt,
                provider_options,
                feature_values,
                mcp_servers,
                ..
            } => {
                let system_prompt = system_prompt.unwrap();
                assert_eq!(system_prompt.as_ptr(), ptr);
                assert_eq!(provider_options.unwrap()["a"], 1);
                assert_eq!(feature_values.unwrap()["b"], 2);
                assert!(mcp_servers.unwrap().contains_key("srv"));
            }
            other => panic!("expected new-agent target, got {other:?}"),
        }
        assert!(args.get("systemPrompt").is_none());
        assert!(args.get("providerOptions").is_none());
        // Exact errors, nothing consumed on refusal.
        let mut bad = json!({ "provider": "mock", "cwd": "/tmp", "providerOptions": [1] });
        assert_eq!(
            schedule_target_arg(&mut bad).unwrap_err().0,
            "'providerOptions' must be an object"
        );
        assert!(bad.get("providerOptions").is_some());
        let mut bad = json!({ "provider": "mock", "cwd": "/tmp", "mcpServers": { "srv": 1 } });
        assert_eq!(
            schedule_target_arg(&mut bad).unwrap_err().0,
            "'mcpServers' must be an object of MCP server configs"
        );
    }

    #[test]
    fn routed_params_moves_large_fields() {
        // Large string fields move out of args (same
        // allocation, field gone from args); small fields
        // stay for the finish/normalize bookkeeping.
        let prompt = "p".repeat(4096);
        let prompt_ptr = prompt.as_ptr();
        let mut args = json!({
            "provider": "mock", "cwd": "/tmp",
            "systemPrompt": "s".repeat(2048), "agentId": "a1",
        });
        args["prompt"] = Value::String(prompt);
        let (_, params) =
            routed_params_with_resolved_cadence("create_agent", &mut args, None).unwrap();
        assert_eq!(params["prompt"].as_str().unwrap().as_ptr(), prompt_ptr);
        assert!(args.get("prompt").is_none(), "prompt left in args");
        assert!(args.get("systemPrompt").is_none());
        assert_eq!(args["agentId"], "a1", "small fields stay");
        // A validator refusal consumes nothing.
        let mut bad = json!({ "message": "m".repeat(1024) });
        assert!(routed_params_with_resolved_cadence("send_agent_message", &mut bad, None).is_err());
        assert!(bad.get("message").is_some(), "refusal consumed message");
    }

    #[test]
    fn routed_create_agent_forwards_workspace_and_background() {
        let (rpc, params) = routed_params(
            "create_agent",
            &json!({
                "provider": "mock",
                "cwd": "/tmp",
                "workspaceId": "ws-remote-1",
                "background": true,
                "notifyOnFinish": false,
                "serverId": "dest",
            }),
        )
        .unwrap();
        assert_eq!(rpc, "agent.create");
        assert_eq!(params["workspaceId"], "ws-remote-1");
        assert_eq!(params["background"], true);
        // The finish-notification opt-out reaches the
        // destination creation payload (local parity); an
        // absent flag stays absent, never defaulted.
        assert_eq!(params["notifyOnFinish"], false);
        let (_, params) = routed_params(
            "create_agent",
            &json!({ "provider": "mock", "cwd": "/tmp", "notifyOnFinish": true }),
        )
        .unwrap();
        assert_eq!(params["notifyOnFinish"], true);
        let (_, params) = routed_params(
            "create_agent",
            &json!({ "provider": "mock", "cwd": "/tmp" }),
        )
        .unwrap();
        assert!(params.get("notifyOnFinish").is_none(), "{params}");
        let (rpc, params) = routed_params(
            "create_workspace",
            &json!({ "cwd": "/tmp", "background": true }),
        )
        .unwrap();
        assert_eq!(rpc, "workspace.create");
        assert_eq!(params["background"], true);
    }
    #[test]
    fn routed_send_agent_message_forwards_notify_on_finish() {
        // Persistent opt-out parity with local send: false and
        // true both reach the destination agent.prompt, absent
        // stays absent (never defaulted, so a later prompt
        // omitting it keeps the stored setting).
        for notify in [false, true] {
            let (rpc, params) = routed_params(
                "send_agent_message",
                &json!({
                    "agentId": "child-1",
                    "message": "again",
                    "notifyOnFinish": notify,
                    "serverId": "dest",
                }),
            )
            .unwrap();
            assert_eq!(rpc, "agent.prompt");
            assert_eq!(params["notifyOnFinish"], notify);
        }
        let (_, params) = routed_params(
            "send_agent_message",
            &json!({ "agentId": "child-1", "message": "again", "serverId": "dest" }),
        )
        .unwrap();
        assert!(params.get("notifyOnFinish").is_none(), "{params}");
        // Routed result relays the destination guidance; an
        // older daemon without it answers null (key parity).
        let out = normalize_routed_result(
            RoutedTool::SendAgentMessage,
            json!({ "agentId": "child-1", "messageId": "m1", "status": "queued",
                    "behavior": "queue", "guidance": "Queued, not delivered yet." }),
            "dest",
            None,
            &json!({ "agentId": "child-1", "message": "again" }),
            MAX_LIST_RESPONSE_BYTES,
        )
        .unwrap();
        assert_eq!(out["guidance"], "Queued, not delivered yet.", "{out}");
        let out = normalize_routed_result(
            RoutedTool::SendAgentMessage,
            json!({ "agentId": "child-1", "messageId": "m1", "status": "queued",
                    "behavior": "queue" }),
            "dest",
            None,
            &json!({ "agentId": "child-1", "message": "again" }),
            MAX_LIST_RESPONSE_BYTES,
        )
        .unwrap();
        assert!(out["guidance"].is_null(), "{out}");
    }
    #[test]
    fn routed_schedule_tools_forward_schedule_rpcs() {
        let (rpc, params) = routed_params(
            "schedule_create",
            &json!({
                "prompt": "ping",
                "cron": "0 9 * * *",
                "name": "nightly",
                "maxRuns": 3,
                "provider": "mock",
                "cwd": "/tmp",
                "thinkingOptionId": "high",
                "serverId": "dest",
            }),
        )
        .unwrap();
        assert_eq!(rpc, "schedule.create");
        assert_eq!(params["cadence"]["expression"], "0 9 * * *");
        assert_eq!(params["target"]["config"]["thinkingOptionId"], "high");
        assert_eq!(params["name"], "nightly");
        assert_eq!(params["maxRuns"], 3);
        for (tool, rpc) in [
            ("schedule_list", "schedule.list"),
            ("schedule_pause", "schedule.pause"),
            ("schedule_resume", "schedule.resume"),
            ("schedule_delete", "schedule.delete"),
            ("schedule_update", "schedule.update"),
        ] {
            let (got, params) =
                routed_params(tool, &json!({ "scheduleId": "s1", "serverId": "dest" })).unwrap();
            assert_eq!(got, rpc, "{tool}");
            if tool != "schedule_list" {
                assert_eq!(params["scheduleId"], "s1", "{tool}");
            }
            assert_eq!(
                tool_input_schema(tool)["properties"]["serverId"]["type"],
                json!(["string", "null"]),
                "{tool}"
            );
        }
        // Timezone alone retimes a remote cron schedule with
        // local parity: routed_call reads the destination's
        // schedule list and resolves the existing expression
        // into a cadence before mapping. The pure mapping
        // without a resolved cadence still refuses rather than
        // dropping the timezone.
        assert!(routed_params(
            "schedule_update",
            &json!({ "scheduleId": "s1", "timezone": "UTC" }),
        )
        .is_err());
        assert_eq!(
            schedule_update_timezone_retime(&json!({ "scheduleId": "s1", "timezone": "Etc/UTC" })),
            Some("Etc/UTC")
        );
        for args in [
            json!({ "scheduleId": "s1", "timezone": "UTC", "cron": "0 9 * * *" }),
            json!({ "scheduleId": "s1", "timezone": "UTC", "everyMs": 60000 }),
            json!({ "scheduleId": "s1", "name": "x" }),
        ] {
            assert_eq!(schedule_update_timezone_retime(&args), None, "{args}");
        }
        let list = json!({ "schedules": [
            { "id": "s1", "cadence": { "type": "cron", "expression": "0 9 * * *", "timezone": "GMT" } },
            { "id": "s2", "cadence": { "type": "every", "everyMs": 60000 } },
            { "id": "s3", "cadence": { "type": "bogus" } },
        ]});
        let cadence = retimed_cadence(&list, "s1", "Etc/UTC").unwrap();
        assert_eq!(
            cadence,
            json!({ "type": "cron", "expression": "0 9 * * *", "timezone": "Etc/UTC" })
        );
        // The resolved cadence rides the update alongside the
        // other fields, exactly one forwarded RPC.
        let (rpc, params) = routed_params_with_resolved_cadence(
            "schedule_update",
            &mut json!({ "scheduleId": "s1", "timezone": "Etc/UTC", "name": "weekly", "maxRuns": 5 }),
            Some(cadence),
        )
        .unwrap();
        assert_eq!(rpc, "schedule.update");
        assert_eq!(params["scheduleId"], "s1");
        assert_eq!(params["name"], "weekly");
        assert_eq!(params["maxRuns"], 5);
        assert_eq!(params["cadence"]["expression"], "0 9 * * *");
        assert_eq!(params["cadence"]["timezone"], "Etc/UTC");
        // Local-parity refusals: interval schedule, unknown id,
        // malformed destination cadence.
        let err = retimed_cadence(&list, "s2", "UTC").unwrap_err();
        assert!(
            err.0.contains("only applies to a cron schedule"),
            "{}",
            err.0
        );
        let err = retimed_cadence(&list, "missing", "UTC").unwrap_err();
        assert!(err.0.starts_with("schedule_not_found:"), "{}", err.0);
        let err = retimed_cadence(&list, "s3", "UTC").unwrap_err();
        assert!(err.0.contains("malformed cadence"), "{}", err.0);
        // Blank optional strings refuse before any frame is
        // sent, matching core admission at the destination.
        for args in [
            json!({ "prompt": "x", "everyMs": 1000, "provider": "mock", "cwd": "/tmp", "model": " " }),
            json!({ "prompt": "x", "everyMs": 1000, "provider": "mock", "cwd": "/tmp", "modeId": "" }),
            json!({ "prompt": "x", "everyMs": 1000, "provider": "mock", "cwd": "/tmp", "thinkingOptionId": " " }),
            json!({ "prompt": "x", "everyMs": 1000, "provider": "mock", "cwd": "/tmp", "title": "" }),
            json!({ "prompt": "x", "everyMs": 1000, "provider": "mock", "cwd": "/tmp", "systemPrompt": " " }),
            json!({ "prompt": "x", "everyMs": 1000, "provider": "mock", "cwd": "/tmp", "name": " " }),
            json!({ "prompt": "x", "cron": " ", "provider": "mock", "cwd": "/tmp" }),
            json!({ "prompt": "x", "cron": "0 9 * * *", "timezone": " ", "provider": "mock", "cwd": "/tmp" }),
        ] {
            assert!(
                routed_params("schedule_create", &args).is_err(),
                "routed schedule_create admitted {args}"
            );
        }
        for args in [
            json!({ "scheduleId": "s1", "name": " " }),
            json!({ "scheduleId": "s1", "cron": "" }),
            json!({ "scheduleId": "s1", "cron": "0 9 * * *", "timezone": " " }),
        ] {
            assert!(
                routed_params("schedule_update", &args).is_err(),
                "routed schedule_update admitted {args}"
            );
        }
        // Clearing the name with null still routes.
        let (_, params) = routed_params(
            "schedule_update",
            &json!({ "scheduleId": "s1", "name": null }),
        )
        .unwrap();
        assert!(params["name"].is_null(), "{params}");
    }

    #[tokio::test]
    async fn agent_logs_local_validator_routed_and_enriched_list_rows() {
        // Schema: limit/direction/cursor matching CLI/RPC.
        let schema = tool_input_schema("agent_logs");
        assert_eq!(schema["required"], json!(["agentId"]));
        assert_eq!(schema["properties"]["limit"]["minimum"], 1);
        assert_eq!(schema["properties"]["limit"]["maximum"], 1000);
        assert_eq!(
            schema["properties"]["direction"]["enum"],
            json!(["tail", "after", "before", null])
        );
        assert_eq!(schema["properties"]["cursor"]["required"], json!(["seq"]));
        assert_eq!(
            schema["properties"]["serverId"]["type"],
            json!(["string", "null"])
        );
        // Validator (-32602 surface): every malformed fetch
        // shape refuses before the executor.
        for bad in [
            json!({}),
            json!({ "agentId": "a", "limit": 0 }),
            json!({ "agentId": "a", "limit": 1001 }),
            json!({ "agentId": "a", "limit": 1.5 }),
            json!({ "agentId": "a", "direction": "sideways" }),
            json!({ "agentId": "a", "direction": "after" }),
            json!({ "agentId": "a", "direction": "before", "cursor": null }),
            json!({ "agentId": "a", "direction": "tail", "cursor": { "seq": 1 } }),
            json!({ "agentId": "a", "cursor": { "epoch": "e" } }),
            json!({ "agentId": "a", "cursor": { "seq": -1 } }),
            json!({ "agentId": "a", "cursor": { "seq": 1.5 } }),
            json!({ "agentId": "a", "cursor": { "seq": 1, "epoch": " " } }),
            json!({ "agentId": "a", "cursor": { "seq": 1, "retirementCount": -1 } }),
            json!({ "agentId": "a", "cursor": { "seq": 1, "bogus": 1 } }),
            json!({ "agentId": "a", "cursor": "1" }),
            json!({ "agentId": "x".repeat(257) }),
            json!({ "agentId": "a", "afterSeq": 1 }),
        ] {
            assert!(validate_tool_args("agent_logs", &bad).is_err(), "{bad}");
        }
        for good in [
            json!({ "agentId": "a" }),
            json!({ "agentId": "a", "limit": null, "direction": null, "cursor": null, "wholeTurns": null, "serverId": null }),
            json!({ "agentId": "a", "limit": 1000, "direction": "tail" }),
            json!({ "agentId": "a", "cursor": { "seq": 0 } }),
            json!({ "agentId": "a", "direction": "before", "cursor": { "seq": 9, "epoch": null, "retirementCount": null } }),
        ] {
            assert!(validate_tool_args("agent_logs", &good).is_ok(), "{good}");
        }
        // Routed mapping: agent.logs with normalized params —
        // cursor alone defaults to after, null cursor
        // subfields are stripped, limit defaults to 200.
        let (rpc, params) = routed_params(
            "agent_logs",
            &json!({ "agentId": "a1", "cursor": { "seq": 3, "epoch": null }, "serverId": "dest" }),
        )
        .unwrap();
        assert_eq!(rpc, "agent.logs");
        assert_eq!(params["direction"], "after");
        assert_eq!(params["limit"], 200);
        assert_eq!(params["wholeTurns"], false);
        assert_eq!(params["cursor"], json!({ "seq": 3 }));
        assert!(params.get("serverId").is_none(), "{params}");
        let (_, params) = routed_params("agent_logs", &json!({ "agentId": "a1" })).unwrap();
        assert_eq!(params["direction"], "tail");
        assert!(params.get("cursor").is_none(), "{params}");
        // Annotations: agent_logs read-only, promote
        // destructive (it can interrupt the running turn).
        let tools = mock_server().list_tools();
        let annotations = |name: &str| {
            tools
                .iter()
                .find(|t| t["name"] == name)
                .unwrap_or_else(|| panic!("{name} in catalog"))["annotations"]
                .clone()
        };
        assert_eq!(
            annotations("agent_logs"),
            json!({ "readOnlyHint": true, "destructiveHint": false })
        );
        assert_eq!(
            annotations("promote_queued_message"),
            json!({ "readOnlyHint": false, "destructiveHint": true })
        );

        // Local execution over a real mock turn.
        let home = tempfile::tempdir().unwrap();
        let cwd = home.path().to_string_lossy().into_owned();
        let core = AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(agents_providers::MockClient::new()))
            .await;
        core.start().await.unwrap();
        let executor = CoreToolExecutor::new(core.clone());
        let created = executor
            .call("create_agent", json!({ "provider": "mock", "cwd": cwd }))
            .await
            .unwrap();
        let agent_id = created["agentId"].as_str().unwrap().to_string();
        core.run_agent(&agent_id, "hello logs").await.unwrap();

        let page = executor
            .call("agent_logs", json!({ "agentId": agent_id }))
            .await
            .unwrap();
        let mut log_keys: Vec<&str> = AGENT_LOGS_KEYS.to_vec();
        log_keys.sort_unstable();
        let mut page_keys: Vec<&str> = page
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        page_keys.sort_unstable();
        assert_eq!(page_keys, log_keys, "{page}");
        assert_eq!(page["agentId"], agent_id);
        assert_eq!(page["direction"], "tail");
        assert!(
            !page["items"].as_array().unwrap().is_empty(),
            "tail page carries the turn: {page}"
        );
        assert_eq!(
            page["items"].as_array().unwrap().len(),
            page["rows"].as_array().unwrap().len()
        );
        // Paging: after seq 0 with limit 1, before a far seq.
        let after = executor
            .call(
                "agent_logs",
                json!({ "agentId": agent_id, "direction": "after",
                        "cursor": { "seq": 0 }, "limit": 1 }),
            )
            .await
            .unwrap();
        assert_eq!(after["direction"], "after");
        assert_eq!(after["items"].as_array().unwrap().len(), 1, "{after}");
        let before = executor
            .call(
                "agent_logs",
                json!({ "agentId": agent_id, "cursor": { "seq": 0 }, "limit": 1,
                        "wholeTurns": true }),
            )
            .await
            .unwrap();
        assert_eq!(before["direction"], "after", "cursor alone: {before}");
        // Unknown agent: agent_not_found, never an empty page.
        let err = executor
            .call("agent_logs", json!({ "agentId": "no-such-agent" }))
            .await
            .unwrap_err();
        assert!(err.0.starts_with("agent_not_found:"), "{}", err.0);
        // Unknown host routes (no local fallback).
        let err = executor
            .call(
                "agent_logs",
                json!({ "agentId": agent_id, "serverId": "no-such-host" }),
            )
            .await
            .unwrap_err();
        assert!(err.0.contains("no connected host"), "{}", err.0);

        // Enriched local list rows carry the routed key sets.
        let hosts = executor.call("list_hosts", json!({})).await.unwrap();
        assert!(
            hosts["hosts"].is_array() && hosts["self"]["serverId"].is_string(),
            "{hosts}"
        );
        let listed = executor.call("list_agents", json!({})).await.unwrap();
        let row = &listed["agents"][0];
        let mut row_keys: Vec<&str> = row
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        row_keys.sort_unstable();
        let mut agent_keys: Vec<&str> = AGENT_ROW_KEYS.to_vec();
        agent_keys.sort_unstable();
        assert_eq!(row_keys, agent_keys, "{row}");
        assert_eq!(row["id"], agent_id);
        assert_eq!(row["background"], false);
        assert!(row["createdAt"].is_string(), "{row}");

        executor
            .call("create_workspace", json!({ "cwd": cwd }))
            .await
            .unwrap();
        let listed = executor.call("list_workspaces", json!({})).await.unwrap();
        let row = &listed["workspaces"][0];
        let mut row_keys: Vec<&str> = row
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        row_keys.sort_unstable();
        let mut workspace_keys: Vec<&str> = WORKSPACE_ROW_KEYS.to_vec();
        workspace_keys.sort_unstable();
        assert_eq!(row_keys, workspace_keys, "{row}");
        assert_eq!(row["id"], row["workspaceId"]);
        assert!(row["kind"].is_string(), "{row}");
        assert!(row["displayName"].is_string(), "{row}");
        assert!(row.get("forgeWeb").is_none(), "{row}");

        executor
            .call(
                "schedule_create",
                json!({ "prompt": "ping", "everyMs": 60000, "name": "nightly",
                        "maxRuns": 3, "agentId": agent_id }),
            )
            .await
            .unwrap();
        let listed = executor.call("schedule_list", json!({})).await.unwrap();
        let row = &listed["schedules"][0];
        let mut row_keys: Vec<&str> = row
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        row_keys.sort_unstable();
        let mut schedule_keys: Vec<&str> = SCHEDULE_ROW_KEYS.to_vec();
        schedule_keys.sort_unstable();
        assert_eq!(row_keys, schedule_keys, "{row}");
        assert_eq!(row["name"], "nightly");
        assert_eq!(row["cadence"]["everyMs"], 60000);
        assert_eq!(row["maxRuns"], 3);
        assert_eq!(row["totalRuns"], 0);
        assert!(row["nextRunAt"].is_string(), "{row}");
        assert!(row.get("runs").is_none(), "{row}");
        core.stop().await.unwrap();
    }

    /// Routed result key sets are the local key sets plus
    /// `serverId` for every routed tool: destination payloads
    /// below carry `requestId` and daemon-only extras, none of
    /// which may leak, and local keys the destination omits
    /// (create provider/cwd, fork agent, scheduleId, workspace
    /// background/parent) must be filled. The table covers
    /// `RoutedTool::ALL` exactly, and every entry also routes
    /// through `routed_params`, so a tool added to one side
    /// without the other fails here.
    #[test]
    fn routed_normalize_key_sets_match_local_plus_server_id() {
        fn keys(value: &Value) -> Vec<String> {
            let mut keys: Vec<String> = value
                .as_object()
                .expect("result is an object")
                .keys()
                .cloned()
                .collect();
            keys.sort();
            keys
        }
        // (tool, args, destination payload, expected keys)
        let table: Vec<(RoutedTool, Value, Value, &[&str])> = vec![
            (
                RoutedTool::ListAgents,
                json!({}),
                json!({ "requestId": "r", "agents": [{
                    "id": "a1", "provider": "mock", "cwd": "/tmp",
                    "title": "t", "status": "idle", "labels": {},
                }]}),
                &["agents", "serverId"],
            ),
            (
                // inspect_agent routes over agent.list; the
                // payload is that list, the result the one
                // requested row.
                RoutedTool::InspectAgent,
                json!({ "agentId": "a1" }),
                json!({ "requestId": "r", "agents": [
                    { "id": "a2", "provider": "mock", "cwd": "/tmp", "status": "idle" },
                    { "id": "a1", "provider": "mock", "cwd": "/tmp", "status": "running" },
                ]}),
                &["agent", "serverId"],
            ),
            (
                RoutedTool::ListProviders,
                json!({}),
                json!({ "requestId": "r", "providers": [{
                    "provider": "mock", "available": true,
                    "models": [], "modes": [],
                }]}),
                &["providers", "serverId"],
            ),
            (
                RoutedTool::AgentLogs,
                json!({ "agentId": "a1", "limit": 5 }),
                json!({
                    "requestId": "r", "agentId": "a1", "items": [], "rows": [],
                    "retirements": [], "epoch": "e1", "direction": "tail",
                    "reset": false, "staleCursor": false, "gap": false,
                    "window": { "minSeq": 0, "maxSeq": 0, "nextSeq": 1 },
                    "hasOlder": false, "hasNewer": false,
                    "startSeq": null, "endSeq": null, "retirementCount": 0,
                    "activeSegmentStartSeq": 0,
                }),
                &[
                    "agentId",
                    "direction",
                    "endSeq",
                    "epoch",
                    "gap",
                    "hasNewer",
                    "hasOlder",
                    "items",
                    "reset",
                    "retirementCount",
                    "retirements",
                    "rows",
                    "serverId",
                    "staleCursor",
                    "startSeq",
                    // Additive with the projected child fetch
                    // (loop 59 unit 7); null on root pages.
                    "subagentId",
                    "window",
                ],
            ),
            (
                RoutedTool::CreateAgent,
                json!({ "provider": "mock", "cwd": "/tmp" }),
                json!({ "requestId": "r", "agent": {
                    "id": "a1", "provider": "mock", "cwd": "/tmp", "status": "idle",
                }}),
                &["agentId", "cwd", "provider", "serverId"],
            ),
            (
                RoutedTool::CancelAgent,
                json!({ "agentId": "a1" }),
                json!({ "requestId": "r", "agentId": "a1", "interrupted": true }),
                &["agentId", "interrupted", "serverId"],
            ),
            (
                RoutedTool::ArchiveAgent,
                json!({ "agentId": "a1" }),
                json!({ "requestId": "r", "agent": { "id": "a1", "status": "closed" } }),
                &["agentId", "archived", "serverId"],
            ),
            (
                RoutedTool::SendAgentMessage,
                json!({ "agentId": "a1", "message": "hi" }),
                json!({
                    "requestId": "r", "agentId": "a1", "accepted": true,
                    "messageId": "m1", "status": "dispatched",
                    "behavior": "queue", "guidance": null,
                }),
                &[
                    "agentId",
                    "behavior",
                    "guidance",
                    "messageId",
                    "sent",
                    "serverId",
                    "status",
                ],
            ),
            (
                RoutedTool::SwitchProvider,
                json!({ "agentId": "a1", "provider": "mock", "prompt": "hi" }),
                json!({
                    "requestId": "r", "agentId": "a1", "accepted": true,
                    "queued": false, "messageId": "m1", "provider": "mock",
                    "finalText": "done", "error": null, "code": null,
                    "canceled": false,
                }),
                &[
                    "accepted",
                    "agentId",
                    "canceled",
                    "code",
                    "error",
                    "finalText",
                    "messageId",
                    "provider",
                    "queued",
                    "serverId",
                ],
            ),
            (
                RoutedTool::ListAgentQueue,
                json!({ "agentId": "a1" }),
                json!({
                    "requestId": "r", "agentId": "a1", "held": true,
                    "messages": [], "cursor": "1:2", "unchanged": false,
                    "invalidated": true,
                }),
                &[
                    "agentId",
                    "cursor",
                    "held",
                    "invalidated",
                    "messages",
                    "serverId",
                    "unchanged",
                ],
            ),
            (
                RoutedTool::WithdrawQueuedMessage,
                json!({ "agentId": "a1", "messageId": "m1" }),
                json!({
                    "requestId": "r", "agentId": "a1", "messageId": "m1",
                    "withdrawn": true, "message": { "messageId": "m1" },
                }),
                &["agentId", "message", "messageId", "serverId", "withdrawn"],
            ),
            (
                RoutedTool::PromoteQueuedMessage,
                json!({ "agentId": "a1", "messageId": "m1" }),
                json!({
                    "requestId": "r", "agentId": "a1", "accepted": true,
                    "messageId": "m1", "behavior": "interrupt", "queued": false,
                    "status": "dispatched", "finalText": null,
                    "error": "boom", "code": "turn_failed", "canceled": false,
                }),
                &[
                    "accepted",
                    "agentId",
                    "behavior",
                    "canceled",
                    "code",
                    "error",
                    "finalText",
                    "messageId",
                    "queued",
                    "serverId",
                    "status",
                ],
            ),
            (
                RoutedTool::RewindAgent,
                json!({ "agentId": "a1", "messageId": "m1" }),
                json!({ "requestId": "r", "agentId": "a1", "retired": 2 }),
                &["agentId", "retired", "serverId"],
            ),
            (
                RoutedTool::ForkAgent,
                json!({ "agentId": "a1" }),
                json!({
                    "requestId": "r", "agentId": "a2", "sourceAgentId": "a1",
                    "agent": { "id": "a2" },
                }),
                &["agent", "agentId", "serverId", "sourceAgentId"],
            ),
            (
                RoutedTool::ListWorkspaces,
                json!({}),
                json!({ "requestId": "r", "workspaces": [{
                    "workspaceId": "w1", "projectId": "p1", "cwd": "/tmp",
                    "background": null, "parentWorkspaceId": null,
                    "kind": "directory", "forgeWeb": null,
                }]}),
                &["serverId", "workspaces"],
            ),
            (
                RoutedTool::WorkspaceStatus,
                json!({ "cwd": "/tmp" }),
                json!({
                    "requestId": "r",
                    "status": { "isGitRepository": true, "branch": "main" },
                }),
                &["branch", "isGitRepository", "serverId"],
            ),
            (
                RoutedTool::CreateWorkspace,
                json!({ "cwd": "/tmp" }),
                json!({
                    "requestId": "r", "worktree": null,
                    "workspace": {
                        "workspaceId": "w1", "cwd": "/tmp",
                        "background": true, "parentWorkspaceId": "w0",
                    },
                }),
                &["background", "parentWorkspaceId", "serverId", "workspaceId"],
            ),
            (
                RoutedTool::RunScript,
                json!({ "workspaceId": "w1", "script": "hello" }),
                json!({
                    "requestId": "r", "workspaceId": "w1", "script": "hello",
                    "command": "echo hi", "exitCode": 0, "success": true,
                    "stdout": "hi\n", "stderr": "",
                }),
                &[
                    "command", "exitCode", "script", "serverId", "stderr", "stdout", "success",
                ],
            ),
            (
                RoutedTool::ScheduleList,
                json!({}),
                json!({ "requestId": "r", "schedules": [{
                    "id": "s1", "prompt": "hi", "status": "active",
                    "cadence": { "type": "every", "everyMs": 60000 },
                }]}),
                &["schedules", "serverId"],
            ),
            (
                RoutedTool::ScheduleCreate,
                json!({ "prompt": "hi", "cron": "0 9 * * *", "provider": "mock", "cwd": "/tmp" }),
                json!({
                    "requestId": "r",
                    "schedule": { "id": "s1", "prompt": "hi", "status": "active" },
                }),
                &["schedule", "scheduleId", "serverId"],
            ),
            (
                RoutedTool::SchedulePause,
                json!({ "scheduleId": "s1" }),
                json!({ "requestId": "r", "schedule": { "id": "s1", "status": "paused" } }),
                &["schedule", "serverId"],
            ),
            (
                RoutedTool::ScheduleResume,
                json!({ "scheduleId": "s1" }),
                json!({ "requestId": "r", "schedule": { "id": "s1", "status": "active" } }),
                &["schedule", "serverId"],
            ),
            (
                RoutedTool::ScheduleDelete,
                json!({ "scheduleId": "s1" }),
                json!({ "requestId": "r", "scheduleId": "s1" }),
                &["scheduleId", "serverId"],
            ),
            (
                RoutedTool::ScheduleUpdate,
                json!({ "scheduleId": "s1", "prompt": "yo" }),
                json!({ "requestId": "r", "schedule": { "id": "s1", "prompt": "yo" } }),
                &["schedule", "serverId"],
            ),
            (
                RoutedTool::RespondToPermission,
                json!({ "agentId": "a1", "requestId": "perm-1", "behavior": "deny", "message": "no" }),
                // Destination payload: permissionRequestId +
                // responded are daemon spellings, requestId is
                // transport correlation — none may leak as-is.
                json!({
                    "requestId": "r", "agentId": "a1",
                    "permissionRequestId": "perm-1", "responded": true,
                    "followUp": "try again",
                }),
                &["agentId", "followUp", "requestId", "serverId"],
            ),
        ];
        assert_eq!(
            table.len(),
            RoutedTool::ALL.len(),
            "table covers every routed tool"
        );
        for (tool, args, payload, expected) in &table {
            assert!(RoutedTool::ALL.contains(tool), "{}", tool.name());
            assert_eq!(RoutedTool::from_name(tool.name()), Some(*tool));
            routed_params(tool.name(), args)
                .unwrap_or_else(|e| panic!("{} must route: {e}", tool.name()));
            let out = normalize_routed_result(
                *tool,
                payload.clone(),
                "dest",
                None,
                args,
                MAX_LIST_RESPONSE_BYTES,
            )
            .unwrap();
            assert_eq!(keys(&out), *expected, "{}", tool.name());
            assert_eq!(out["serverId"], "dest", "{}", tool.name());
            if *tool == RoutedTool::RespondToPermission {
                // The one local `requestId`: the permission id
                // from `permissionRequestId`, never the
                // transport `requestId` ("r") in the payload.
                assert_eq!(out["requestId"], "perm-1");
                assert_eq!(out["followUp"], "try again");
                assert!(out.get("permissionRequestId").is_none());
                assert!(out.get("responded").is_none());
            } else {
                assert!(out.get("requestId").is_none(), "{}", tool.name());
            }
        }
        // The one non-routed catalog tool stays non-routed.
        assert_eq!(RoutedTool::from_name("list_hosts"), None);
        assert!(routed_params("list_hosts", &json!({})).is_err());
        // respond_to_permission mapping: agent.permission.respond
        // (host-link forwardable on workspace.write), requestId
        // renamed to permissionRequestId, response folded.
        assert_eq!(
            agents_host_link::forwarded_rpc_permission("agent.permission.respond"),
            Some("workspace.write")
        );
        let (rpc, params) = routed_params(
            "respond_to_permission",
            &json!({
                "agentId": "a1", "requestId": "perm-1", "behavior": "deny",
                "selectedActionId": "reject", "message": "no",
                "serverId": "dest",
            }),
        )
        .unwrap();
        assert_eq!(rpc, "agent.permission.respond");
        assert_eq!(
            params,
            json!({
                "agentId": "a1",
                "permissionRequestId": "perm-1",
                "response": {
                    "behavior": "deny",
                    "selectedActionId": "reject",
                    "message": "no",
                },
            })
        );
        let (_, params) = routed_params(
            "respond_to_permission",
            &json!({
                "agentId": "a1", "requestId": "perm-1", "behavior": "allow",
                "selectedActionId": "once", "message": null, "serverId": "dest",
            }),
        )
        .unwrap();
        assert_eq!(
            params["response"],
            json!({ "behavior": "allow", "selectedActionId": "once" })
        );
        // Invalid responses refuse in the mapping, before any
        // frame: unknown behavior, allow+message, no behavior.
        for args in [
            json!({ "agentId": "a1", "requestId": "p", "behavior": "maybe" }),
            json!({ "agentId": "a1", "requestId": "p", "behavior": "allow", "message": "no" }),
            json!({ "agentId": "a1", "requestId": "p" }),
        ] {
            assert!(
                routed_params("respond_to_permission", &args).is_err(),
                "{args}"
            );
        }
        // An older destination omitting followUp fills null
        // (local Option<String> parity), ids from the args.
        let out = normalize_routed_result(
            RoutedTool::RespondToPermission,
            json!({ "requestId": "r", "responded": true }),
            "dest",
            None,
            &json!({ "agentId": "a1", "requestId": "perm-1", "behavior": "allow" }),
            MAX_LIST_RESPONSE_BYTES,
        )
        .unwrap();
        assert_eq!(
            out,
            json!({
                "agentId": "a1", "requestId": "perm-1",
                "followUp": null, "serverId": "dest",
            })
        );
        // Values, not just keys, for the filled/stripped fields.
        let cancel = normalize_routed_result(
            RoutedTool::CancelAgent,
            json!({ "requestId": "r", "agentId": "a1", "interrupted": false }),
            "dest",
            None,
            &json!({ "agentId": "a1" }),
            MAX_LIST_RESPONSE_BYTES,
        )
        .unwrap();
        assert_eq!(
            cancel,
            json!({ "agentId": "a1", "interrupted": false, "serverId": "dest" })
        );
        let create = normalize_routed_result(
            RoutedTool::CreateAgent,
            json!({ "requestId": "r", "agent": { "id": "a1" } }),
            "dest",
            Some("sub-1"),
            &json!({ "provider": "mock", "cwd": "/tmp" }),
            MAX_LIST_RESPONSE_BYTES,
        )
        .unwrap();
        assert_eq!(create["provider"], "mock");
        assert_eq!(create["cwd"], "/tmp");
        assert_eq!(create["finishSubscriptionId"], "sub-1");
        let agents = normalize_routed_result(
            RoutedTool::ListAgents,
            json!({ "agents": [{
                "id": "a1", "provider": "mock", "cwd": "/tmp", "title": null,
                "status": "idle", "labels": {}, "providerOptions": {},
                "workspaceId": "w1", "model": "m1", "modeId": "plan",
                "background": true, "parentAgentId": "p1",
                "pendingPermissions": 2, "children": 3,
                "createdAt": "2026-01-01T00:00:00Z", "daemonOnly": true,
            }]}),
            "dest",
            None,
            &json!({}),
            MAX_LIST_RESPONSE_BYTES,
        )
        .unwrap();
        // Enriched row: the full agent wire projection, same
        // keys as the local list_agents row; daemon-only
        // extras dropped, omitted fields filled.
        let mut agent_keys: Vec<&str> = AGENT_ROW_KEYS.to_vec();
        agent_keys.sort_unstable();
        assert_eq!(keys(&agents["agents"][0]), agent_keys);
        assert_eq!(agents["agents"][0]["workspaceId"], "w1");
        assert_eq!(agents["agents"][0]["model"], "m1");
        assert_eq!(agents["agents"][0]["background"], true);
        assert_eq!(agents["agents"][0]["pendingPermissions"], 2);
        assert_eq!(agents["agents"][0]["children"], 3);
        assert!(agents["agents"][0]["updatedAt"].is_null());
        assert!(agents["agents"][0].get("daemonOnly").is_none());
        let workspaces = normalize_routed_result(
            RoutedTool::ListWorkspaces,
            json!({ "workspaces": [{
                "workspaceId": "w1", "projectId": "p1", "cwd": "/tmp",
                "kind": "worktree", "displayName": "tmp", "title": "T",
                "branch": "feat", "labels": ["x"], "metadata": {},
                "createdAt": "2026-01-01T00:00:00Z",
                "forgeWeb": { "url": "https://example.invalid" },
            }]}),
            "dest",
            None,
            &json!({}),
            MAX_LIST_RESPONSE_BYTES,
        )
        .unwrap();
        let mut workspace_keys: Vec<&str> = WORKSPACE_ROW_KEYS.to_vec();
        workspace_keys.sort_unstable();
        assert_eq!(keys(&workspaces["workspaces"][0]), workspace_keys);
        assert_eq!(workspaces["workspaces"][0]["id"], "w1");
        assert_eq!(workspaces["workspaces"][0]["workspaceId"], "w1");
        assert_eq!(workspaces["workspaces"][0]["kind"], "worktree");
        assert_eq!(workspaces["workspaces"][0]["branch"], "feat");
        // forgeWeb is a daemon descriptor derivation, not an
        // MCP row field on either path.
        assert!(workspaces["workspaces"][0].get("forgeWeb").is_none());
        let schedules = normalize_routed_result(
            RoutedTool::ScheduleList,
            json!({ "schedules": [{
                "id": "s1", "name": "nightly", "prompt": "hi", "status": "active",
                "cadence": { "type": "every", "everyMs": 60000 },
                "target": { "type": "agent", "agentId": "a1" },
                "nextRunAt": "2026-01-01T01:00:00Z", "maxRuns": 3,
                "totalRuns": 1, "runs": [{ "id": "r1" }],
            }] }),
            "dest",
            None,
            &json!({}),
            MAX_LIST_RESPONSE_BYTES,
        )
        .unwrap();
        let mut schedule_keys: Vec<&str> = SCHEDULE_ROW_KEYS.to_vec();
        schedule_keys.sort_unstable();
        assert_eq!(keys(&schedules["schedules"][0]), schedule_keys);
        assert_eq!(schedules["schedules"][0]["name"], "nightly");
        assert_eq!(schedules["schedules"][0]["cadence"]["everyMs"], 60000);
        assert_eq!(schedules["schedules"][0]["totalRuns"], 1);
        // Run history is not list data.
        assert!(schedules["schedules"][0].get("runs").is_none());
    }

    #[test]
    fn routed_sparse_lists_refuse_over_budget_before_projection() {
        // Sparse rows are tiny on the wire but expand to the
        // full row key set when projected; the routed list
        // budget charges the projected size, like local.
        for (tool, key) in [
            (RoutedTool::ListAgents, "agents"),
            (RoutedTool::ListProviders, "providers"),
            (RoutedTool::ListWorkspaces, "workspaces"),
            (RoutedTool::ScheduleList, "schedules"),
        ] {
            let payload = json!({ key: vec![json!({}); 100] });
            let err =
                normalize_routed_result(tool, payload, "dest", None, &json!({}), 4096).unwrap_err();
            assert!(
                err.0.contains("resource_limit"),
                "{}: {}",
                tool.name(),
                err.0
            );
            // One sparse row fits a generous budget.
            let out = normalize_routed_result(
                tool,
                json!({ key: [{}] }),
                "dest",
                None,
                &json!({}),
                MAX_LIST_RESPONSE_BYTES,
            )
            .unwrap();
            assert_eq!(out[key].as_array().unwrap().len(), 1);
            assert_eq!(out["serverId"], "dest");
        }
    }

    #[test]
    fn routed_normalize_moves_allocations() {
        let big = "x".repeat(8192);
        let payload = json!({ "agents": [{ "id": "a1", "title": big }] });
        let ptr = payload["agents"][0]["title"].as_str().unwrap().as_ptr();
        let out = normalize_routed_result(
            RoutedTool::ListAgents,
            payload,
            "srv",
            None,
            &json!({}),
            1 << 20,
        )
        .unwrap();
        assert_eq!(out["agents"][0]["title"].as_str().unwrap().as_ptr(), ptr);
        let payload = json!({ "finalText": big, "accepted": true });
        let ptr = payload["finalText"].as_str().unwrap().as_ptr();
        let out = normalize_routed_result(
            RoutedTool::SwitchProvider,
            payload,
            "srv",
            None,
            &json!({}),
            1 << 20,
        )
        .unwrap();
        assert_eq!(out["finalText"].as_str().unwrap().as_ptr(), ptr);
    }

    #[test]
    fn routed_scalar_fields_coerce_and_cap() {
        let out = normalize_routed_result(
            RoutedTool::SendAgentMessage,
            json!({ "messageId": {"x": [1,2,3]}, "status": [1], "behavior": 3 }),
            "srv",
            None,
            &json!({}),
            1 << 20,
        )
        .unwrap();
        assert!(out["messageId"].is_null() && out["status"].is_null() && out["behavior"].is_null());
        let big = "x".repeat(8192);
        let err = normalize_routed_result(
            RoutedTool::WithdrawQueuedMessage,
            json!({ "message": { "text": big } }),
            "srv",
            None,
            &json!({}),
            1024,
        )
        .unwrap_err();
        assert!(err.0.contains("resource_limit"), "{}", err.0);
    }

    #[test]
    fn routed_logs_queue_and_single_object_caps() {
        let big = "x".repeat(8192);
        // Non-wholeTurns logs over budget refuse; wholeTurns exempt.
        let payload = json!({ "agentId": "a1", "items": [{ "text": big }] });
        let err = normalize_routed_result(
            RoutedTool::AgentLogs,
            payload.clone(),
            "dest",
            None,
            &json!({ "agentId": "a1" }),
            4096,
        )
        .unwrap_err();
        assert!(err.0.contains("resource_limit"), "{}", err.0);
        assert!(normalize_routed_result(
            RoutedTool::AgentLogs,
            payload,
            "dest",
            None,
            &json!({ "agentId": "a1", "wholeTurns": true }),
            4096,
        )
        .is_ok());
        // Oversize queue invalidates even when the destination
        // claims it did not.
        let out = normalize_routed_result(
            RoutedTool::ListAgentQueue,
            json!({
                "agentId": "a1", "held": true, "cursor": "c1",
                "invalidated": false,
                "messages": [{ "text": "x".repeat(8192) }],
            }),
            "dest",
            None,
            &json!({ "agentId": "a1" }),
            4096,
        )
        .unwrap();
        assert_eq!(out["invalidated"], true);
        assert_eq!(out["messages"], json!([]));
        assert_eq!(out["cursor"], "c1");
        // Single-object subtree over budget refuses.
        let err = normalize_routed_result(
            RoutedTool::SchedulePause,
            json!({ "schedule": { "id": "s1", "prompt": "x".repeat(8192) } }),
            "dest",
            None,
            &json!({ "scheduleId": "s1" }),
            4096,
        )
        .unwrap_err();
        assert!(err.0.contains("resource_limit"), "{}", err.0);
    }

    #[tokio::test]
    async fn live_catalog_change_announces_list_changed_once() {
        // Live config: initialize declares listChanged, and
        // each catalog change (policy patch, entering
        // refusal, recovering) announces
        // notifications/tools/list_changed exactly once,
        // ahead of the response that observed it. Unchanged
        // catalogs and repeated refusals announce nothing.
        let home = tempfile::tempdir().unwrap();
        let write_config = |text: &str| {
            std::fs::write(home.path().join("config.json"), text).unwrap();
        };
        write_config(r#"{"version":1}"#);
        let (_core, _executor, server) = live_config_server(home.path(), "mock").await;
        async fn lines(server: &McpServer, method: &str) -> Vec<Value> {
            let line = json!({
                "jsonrpc": "2.0", "id": 1, "method": method, "params": {},
            })
            .to_string();
            server
                .handle_request_lines(&line)
                .await
                .iter()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect()
        }
        let is_notification = |value: &Value| {
            value["method"] == "notifications/tools/list_changed" && value.get("id").is_none()
        };

        let init = lines(&server, "initialize").await;
        assert_eq!(init.len(), 1, "{init:?}");
        assert_eq!(
            init[0]["result"]["capabilities"]["tools"]["listChanged"], true,
            "{init:?}"
        );
        // First list: catalog as advertised, no announcement.
        let listed = lines(&server, "tools/list").await;
        assert_eq!(listed.len(), 1, "{listed:?}");
        assert!(
            listed[0]["result"]["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|t| t["name"] == "list_agents"),
            "{listed:?}"
        );

        // Policy patch disables list_agents: announcement
        // first, then the shrunken list; a second list is
        // silent (claimed once).
        write_config(
            r#"{"version":1,"agents":{"providers":{
                "mock":{"agentsTools":{"disabledTools":["list_agents"]}}
            }}}"#,
        );
        let listed = lines(&server, "tools/list").await;
        assert_eq!(listed.len(), 2, "{listed:?}");
        assert!(is_notification(&listed[0]), "{listed:?}");
        assert!(
            !listed[1]["result"]["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|t| t["name"] == "list_agents"),
            "{listed:?}"
        );
        let listed = lines(&server, "tools/list").await;
        assert_eq!(listed.len(), 1, "change announced twice: {listed:?}");

        // Broken config: entering refusal announces once
        // (the cached list is stale), repeated refusal is
        // silent, recovery announces again.
        write_config("{not json");
        let listed = lines(&server, "tools/list").await;
        assert_eq!(listed.len(), 2, "{listed:?}");
        assert!(is_notification(&listed[0]), "{listed:?}");
        assert_eq!(listed[1]["error"]["code"], -32603, "{listed:?}");
        let listed = lines(&server, "tools/list").await;
        assert_eq!(listed.len(), 1, "refusal announced twice: {listed:?}");
        assert_eq!(listed[0]["error"]["code"], -32603, "{listed:?}");
        write_config(r#"{"version":1}"#);
        let listed = lines(&server, "tools/list").await;
        assert_eq!(listed.len(), 2, "{listed:?}");
        assert!(is_notification(&listed[0]), "{listed:?}");
        assert!(
            listed[1]["result"]["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|t| t["name"] == "list_agents"),
            "{listed:?}"
        );
    }

    #[tokio::test]
    async fn stdio_watcher_announces_list_changed_without_a_request() {
        // A client that cached tools/list at initialize sends
        // nothing until it calls a tool: the stdio watcher
        // must announce a catalog change on its own, exactly
        // once, and likewise for entering/recovering from
        // refusal.
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        struct LiveCatalogExecutor {
            state: Arc<std::sync::Mutex<Result<Option<ToolCatalog>, String>>>,
        }
        #[async_trait]
        impl ToolExecutor for LiveCatalogExecutor {
            async fn call(&self, _name: &str, _args: Value) -> Result<Value, ToolCallError> {
                Err(ToolCallError("unused".to_string()))
            }
            async fn refresh_catalog(&self) -> Result<Option<ToolCatalog>, ToolCallError> {
                self.state.lock().unwrap().clone().map_err(ToolCallError)
            }
            fn catalog_can_change(&self) -> bool {
                true
            }
        }

        let state = Arc::new(std::sync::Mutex::new(Ok(Some(builtin_tool_catalog()))));
        let server = McpServer::new(Arc::new(LiveCatalogExecutor {
            state: state.clone(),
        }));
        let (mut client_in, server_in) = tokio::io::duplex(64 * 1024);
        let (server_out, client_out) = tokio::io::duplex(64 * 1024);
        let serve = tokio::spawn(async move {
            server
                .serve_stdio_bounded(
                    BufReader::new(server_in),
                    server_out,
                    StdioBounds {
                        catalog_poll_interval: std::time::Duration::from_millis(10),
                        ..StdioBounds::production()
                    },
                )
                .await
        });
        let mut lines = BufReader::new(client_out).lines();
        async fn next_line(
            lines: &mut tokio::io::Lines<BufReader<tokio::io::DuplexStream>>,
        ) -> Value {
            let line = tokio::time::timeout(std::time::Duration::from_secs(5), lines.next_line())
                .await
                .expect("line within timeout")
                .unwrap()
                .expect("stream open");
            serde_json::from_str(&line).unwrap()
        }
        client_in
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{}}\n")
            .await
            .unwrap();
        let init = next_line(&mut lines).await;
        assert_eq!(
            init["result"]["capabilities"]["tools"]["listChanged"], true,
            "{init}"
        );
        client_in
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/list\",\"params\":{}}\n")
            .await
            .unwrap();
        let listed = next_line(&mut lines).await;
        assert_eq!(listed["id"], 2, "{listed}");

        // Catalog shrinks with no request in flight: the
        // watcher announces it; the next list is the
        // shrunken one with no duplicate announcement.
        let mut policy = agents_core::tools::ToolPolicy::allow_all();
        policy.disabled_tools = Some(["list_agents".to_string()].into_iter().collect());
        let shrunk = builtin_tool_catalog().filtered_catalog(&policy);
        *state.lock().unwrap() = Ok(Some(shrunk.clone()));
        let notification = next_line(&mut lines).await;
        assert_eq!(
            notification["method"], "notifications/tools/list_changed",
            "{notification}"
        );
        assert!(notification.get("id").is_none(), "{notification}");
        client_in
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/list\",\"params\":{}}\n")
            .await
            .unwrap();
        let listed = next_line(&mut lines).await;
        assert_eq!(listed["id"], 3, "duplicate announcement: {listed}");
        assert!(
            !listed["result"]["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|t| t["name"] == "list_agents"),
            "{listed}"
        );

        // Refusal and recovery each announce once, again
        // with no request in flight.
        *state.lock().unwrap() = Err("config load failed".to_string());
        let notification = next_line(&mut lines).await;
        assert_eq!(
            notification["method"], "notifications/tools/list_changed",
            "{notification}"
        );
        *state.lock().unwrap() = Ok(Some(shrunk));
        let notification = next_line(&mut lines).await;
        assert_eq!(
            notification["method"], "notifications/tools/list_changed",
            "{notification}"
        );

        client_in.shutdown().await.unwrap();
        serve.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn inspect_agent_list_providers_and_workspace_status_subjects() {
        let home = tempfile::tempdir().unwrap();
        let cwd = home.path().to_string_lossy().into_owned();
        let core = AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf()));
        core.register_provider(Arc::new(agents_providers::MockClient::new()))
            .await;
        core.start().await.unwrap();
        let agent = core
            .agents()
            .create(AgentSessionConfig {
                provider: "mock".to_string(),
                cwd: cwd.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
        let executor = CoreToolExecutor::new(core.clone());

        // inspect_agent: the list_agents row for one agent;
        // unknown is agent_not_found.
        let inspected = executor
            .call("inspect_agent", json!({ "agentId": agent.id }))
            .await
            .unwrap();
        assert_eq!(inspected["agent"]["id"], agent.id, "{inspected}");
        assert_eq!(inspected["agent"]["provider"], "mock", "{inspected}");
        let mut row_keys: Vec<&str> = inspected["agent"]
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        row_keys.sort_unstable();
        let mut expected_keys: Vec<&str> = AGENT_ROW_KEYS.to_vec();
        expected_keys.sort_unstable();
        assert_eq!(row_keys, expected_keys);
        let err = executor
            .call("inspect_agent", json!({ "agentId": "no-such" }))
            .await
            .unwrap_err();
        assert!(err.0.starts_with("agent_not_found: "), "{}", err.0);

        // list_providers: catalog rows with the routed key
        // set; providerId narrows, unknown refuses.
        let listed = executor.call("list_providers", json!({})).await.unwrap();
        let mock = listed["providers"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["provider"] == "mock")
            .unwrap_or_else(|| panic!("mock provider listed: {listed}"));
        let mut provider_keys: Vec<&str> = mock
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        provider_keys.sort_unstable();
        let mut expected_provider_keys: Vec<&str> = PROVIDER_ROW_KEYS.to_vec();
        expected_provider_keys.sort_unstable();
        assert_eq!(provider_keys, expected_provider_keys);
        assert!(mock["models"].is_array(), "{mock}");
        assert!(mock["modes"].is_array(), "{mock}");
        let narrowed = executor
            .call("list_providers", json!({ "providerId": "mock" }))
            .await
            .unwrap();
        assert_eq!(narrowed["providers"].as_array().unwrap().len(), 1);
        let err = executor
            .call("list_providers", json!({ "providerId": "no-such" }))
            .await
            .unwrap_err();
        assert!(err.0.starts_with("provider_unavailable: "), "{}", err.0);

        // Policy fit: both are orchestration read tools —
        // disabled by name or by group, like list_agents.
        let catalog = builtin_tool_catalog();
        let mut policy = agents_core::tools::ToolPolicy::allow_all();
        policy.disabled_tools = Some(
            ["inspect_agent".to_string(), "list_providers".to_string()]
                .into_iter()
                .collect(),
        );
        let filtered = catalog.filtered_catalog(&policy);
        assert!(filtered.get("inspect_agent").is_none());
        assert!(filtered.get("list_providers").is_none());
        assert!(filtered.get("list_agents").is_some());
        let mut policy = agents_core::tools::ToolPolicy::allow_all();
        policy.disabled_groups = Some(["orchestration".to_string()].into_iter().collect());
        let filtered = catalog.filtered_catalog(&policy);
        assert!(filtered.get("inspect_agent").is_none());
        assert!(filtered.get("list_providers").is_none());

        // Routed mapping: inspect over agent.list
        // (archived/background included), providers over
        // provider.list on the daemon.read grant.
        let (rpc, params) = routed_params("inspect_agent", &json!({ "agentId": "a1" })).unwrap();
        assert_eq!(rpc, "agent.list");
        assert_eq!(
            params,
            json!({ "includeArchived": true, "includeBackground": true })
        );
        let (rpc, params) = routed_params("list_providers", &json!({})).unwrap();
        assert_eq!(rpc, "provider.list");
        assert_eq!(params, json!({}));
        let (rpc, params) =
            routed_params("list_providers", &json!({ "providerId": "mock" })).unwrap();
        assert_eq!(rpc, "provider.list");
        assert_eq!(params, json!({ "providerId": "mock" }));
        assert_eq!(
            agents_host_link::forwarded_rpc_permission(rpc),
            Some("daemon.read")
        );

        // workspace_status subjects: workspaceId resolves
        // the record, cwd snapshots directly, exactly one.
        let created = executor
            .call("create_workspace", json!({ "cwd": cwd }))
            .await
            .unwrap();
        let workspace_id = created["workspaceId"].as_str().unwrap().to_string();
        let by_id = executor
            .call("workspace_status", json!({ "workspaceId": workspace_id }))
            .await
            .unwrap();
        assert_eq!(by_id["workspaceId"], workspace_id, "{by_id}");
        assert_eq!(by_id["cwd"], cwd, "{by_id}");
        let by_cwd = executor
            .call("workspace_status", json!({ "cwd": cwd }))
            .await
            .unwrap();
        assert!(by_cwd.get("workspaceId").is_none(), "{by_cwd}");
        assert_eq!(by_cwd["cwd"], cwd, "{by_cwd}");
        let err = executor
            .call("workspace_status", json!({ "workspaceId": "no-such" }))
            .await
            .unwrap_err();
        assert!(err.0.starts_with("workspace_not_found: "), "{}", err.0);
        for args in [
            json!({}),
            json!({ "workspaceId": "w", "cwd": "/tmp" }),
            json!({ "workspaceId": "  " }),
            json!({ "cwd": "" }),
            json!({ "workspaceId": null, "cwd": null }),
        ] {
            assert!(
                validate_tool_args("workspace_status", &args).is_err(),
                "{args} accepted"
            );
        }
        // Schema: one-of over non-null presence, neither
        // subject in `required` alone.
        let schema = tool_input_schema("workspace_status");
        assert_eq!(schema["required"], json!([]));
        let present = |field: &str| {
            let mut properties = serde_json::Map::new();
            properties.insert(field.to_string(), json!({ "not": { "type": "null" } }));
            json!({ "properties": properties, "required": [field] })
        };
        assert_eq!(
            schema["oneOf"],
            json!([
                { "allOf": [present("workspaceId"), { "not": present("cwd") }] },
                { "allOf": [present("cwd"), { "not": present("workspaceId") }] }
            ])
        );
        // Routed: the chosen subject forwards as-is; both
        // refuses in the mapping, before any frame.
        let (rpc, params) =
            routed_params("workspace_status", &json!({ "workspaceId": "w1" })).unwrap();
        assert_eq!(rpc, "workspace.git.status");
        assert_eq!(params, json!({ "workspaceId": "w1" }));
        let (rpc, params) = routed_params("workspace_status", &json!({ "cwd": "/tmp" })).unwrap();
        assert_eq!(rpc, "workspace.git.status");
        assert_eq!(params, json!({ "cwd": "/tmp" }));
        assert!(routed_params(
            "workspace_status",
            &json!({ "workspaceId": "w1", "cwd": "/tmp" })
        )
        .is_err());
        assert!(routed_params("workspace_status", &json!({})).is_err());
        core.stop().await.unwrap();
    }

    /// Drift test for docs/mcp.md: the marker table must list
    /// exactly the builtin catalog (via `list_tools`), with each
    /// tool's required arguments, `serverId` mark, and
    /// annotation hint matching its input schema / annotations.
    #[test]
    fn mcp_doc_table_matches_catalog_and_schemas() {
        let doc = include_str!("../../../docs/mcp.md");
        let begin = doc
            .find("<!-- mcp-tools:begin -->")
            .expect("mcp-tools:begin marker");
        let end = doc
            .find("<!-- mcp-tools:end -->")
            .expect("mcp-tools:end marker");
        assert!(begin < end, "mcp-tools markers out of order");
        let rows: Vec<(String, String, String, String)> = doc[begin..end]
            .lines()
            .filter(|line| line.starts_with("| `"))
            .map(|line| {
                // `\|` inside a cell is an escaped pipe, not a
                // column separator.
                let unescaped = line.replace("\\|", "\u{1}");
                let cells: Vec<&str> = unescaped.split('|').map(str::trim).collect();
                assert_eq!(cells.len(), 6, "malformed mcp doc row: {line}");
                (
                    cells[1].trim_matches('`').to_string(),
                    cells[2].replace('\u{1}', "\\|"),
                    cells[3].to_string(),
                    cells[4].to_string(),
                )
            })
            .collect();

        let tools = mock_server().list_tools();
        let mut expected: Vec<(String, String, String, String)> = tools
            .iter()
            .map(|tool| {
                let name = tool["name"].as_str().unwrap().to_string();
                let schema = &tool["inputSchema"];
                let mut required: Vec<String> = schema["required"]
                    .as_array()
                    .map(|items| {
                        items
                            .iter()
                            .map(|item| format!("`{}`", item.as_str().unwrap()))
                            .collect()
                    })
                    .unwrap_or_default();
                // One-of groups (switch_provider prompt|message)
                // render as a single `a|b` entry, escaped for the
                // Markdown table. Each branch is
                // allOf[present(field), not present(other)]
                // (non-null presence; explicit null is absent),
                // so the name rides the first allOf entry.
                if let Some(groups) = schema["oneOf"].as_array() {
                    let names: Vec<&str> = groups
                        .iter()
                        .flat_map(|group| {
                            group["allOf"][0]["required"]
                                .as_array()
                                .unwrap()
                                .iter()
                                .map(|item| item.as_str().unwrap())
                        })
                        .collect();
                    if !names.is_empty() {
                        required.push(format!("`{}`", names.join("\\|")));
                    }
                }
                let required = if required.is_empty() {
                    "—".to_string()
                } else {
                    required.join(", ")
                };
                let server_id = if schema["properties"].get("serverId").is_some() {
                    "yes"
                } else {
                    "no"
                };
                // Annotations are always explicit booleans and
                // never both hints at once.
                let annotations = &tool["annotations"];
                let read_only = annotations["readOnlyHint"].as_bool().unwrap_or_else(|| {
                    panic!("{name}: readOnlyHint must be an explicit boolean: {tool}")
                });
                let destructive = annotations["destructiveHint"].as_bool().unwrap_or_else(|| {
                    panic!("{name}: destructiveHint must be an explicit boolean: {tool}")
                });
                assert!(
                    !(read_only && destructive),
                    "{name}: both annotation hints set"
                );
                let hint = if read_only {
                    "read-only"
                } else if destructive {
                    "destructive"
                } else {
                    "—"
                };
                (name, required, server_id.to_string(), hint.to_string())
            })
            .collect();
        expected.sort();
        assert_eq!(
            rows, expected,
            "docs/mcp.md table drifted from list_tools/schemas"
        );
    }
}
