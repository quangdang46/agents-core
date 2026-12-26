//! Mock provider: an in-process fake agent for tests and demos.
//!
//! Port of `packages/server/src/server/agent/providers/mock-load-test-agent.ts`
//! (the TS in-process fake). The mock session echoes the prompt back as
//! assistant text, then completes the turn. It implements the full
//! `AgentSession` contract — interrupt, steer, permissions, close — so the
//! core's lifecycle, queue, and event-ordering tests run against a real
//! provider implementation instead of a stub.

use agents_core::provider::{
    AgentCapabilityFlags, AgentClient, AgentEventSink, AgentModelDefinition,
    AgentPermissionRequest, AgentPermissionResponse, AgentRunResult, AgentSession,
    AgentSessionConfig, AgentStreamEvent, ProviderCatalog, RewindTarget,
};
use agents_core::{AgentMode, AgentsError, PersistenceHandle, Result, RuntimeInfo};
use async_trait::async_trait;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// What a mock client/session family observed, shared across the
/// sessions one client creates so tests can assert which provider
/// received which prompt, with what config, and which sessions
/// were closed (provider-switch tests register two parameterized
/// mocks and read both recorders).
#[derive(Debug, Default)]
pub struct MockRecorder {
    /// Session configs passed to `create_session`, in order.
    pub created_configs: Mutex<Vec<AgentSessionConfig>>,
    /// Session ids created, in order.
    pub created_sessions: Mutex<Vec<String>>,
    /// Prompts passed to `run`, in order.
    pub prompts: Mutex<Vec<String>>,
    /// Session ids passed to `close`, in order.
    pub closed_sessions: Mutex<Vec<String>>,
    /// `(session_id, mode_id)` from `set_mode`, in order.
    pub modes_set: Mutex<Vec<(String, String)>>,
    /// `(session_id, model_id)` from `set_model`, in order.
    pub models_set: Mutex<Vec<(String, Option<String>)>>,
    /// `(session_id, thinking_option_id)` from
    /// `set_thinking_option`, in order.
    pub thinking_set: Mutex<Vec<(String, Option<String>)>>,
    /// Targets passed to `rewind_conversation`, in order.
    pub rewinds: Mutex<Vec<RewindTarget>>,
}

impl MockRecorder {
    pub fn prompts(&self) -> Vec<String> {
        self.prompts.lock().unwrap().clone()
    }

    pub fn created_configs(&self) -> Vec<AgentSessionConfig> {
        self.created_configs.lock().unwrap().clone()
    }

    pub fn closed_sessions(&self) -> Vec<String> {
        self.closed_sessions.lock().unwrap().clone()
    }

    pub fn rewinds(&self) -> Vec<RewindTarget> {
        self.rewinds.lock().unwrap().clone()
    }
}

/// A one-way gate holding mock turns open until released.
///
/// `with_run_delay` only keeps a turn running for a fixed
/// wall-clock window, so a test that must admit prompts
/// mid-turn races that window under load (the turn settles
/// first and a queued prompt dispatches instead). A gate
/// holds every turn until [`MockRunGate::release`], after
/// which it stays open for later turns.
#[derive(Debug, Default)]
pub struct MockRunGate {
    released: AtomicBool,
    entered: AtomicBool,
    notify: tokio::sync::Notify,
}

impl MockRunGate {
    pub fn new() -> Self {
        Self::default()
    }

    /// Open the gate permanently; held and future turns proceed.
    pub fn release(&self) {
        self.released.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    /// Wait until a turn reaches the gate (provider turn
    /// claimed and held), so a test can admit mid-turn prompts
    /// knowing the agent reads as running.
    pub async fn wait_entered(&self) {
        loop {
            if self.entered.load(Ordering::SeqCst) {
                return;
            }
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.entered.load(Ordering::SeqCst) {
                return;
            }
            notified.await;
        }
    }

    async fn wait(&self) {
        self.entered.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
        loop {
            if self.released.load(Ordering::SeqCst) {
                return;
            }
            let notified = self.notify.notified();
            tokio::pin!(notified);
            // Register before re-checking so a release racing
            // this wait cannot be missed.
            notified.as_mut().enable();
            if self.released.load(Ordering::SeqCst) {
                return;
            }
            notified.await;
        }
    }
}

/// The mock provider client (`provider = "mock"` by default;
/// [`MockClient::with_provider`] registers it under another id so a
/// test can run two distinguishable mock providers side by side).
pub struct MockClient {
    provider: String,
    capabilities: AgentCapabilityFlags,
    available: bool,
    fail_create: bool,
    run_delay: std::time::Duration,
    run_gate: Option<Arc<MockRunGate>>,
    recorder: Arc<MockRecorder>,
}

impl Default for MockClient {
    fn default() -> Self {
        MockClient::new()
    }
}

/// Single capability constructor: client and session advertise
/// the same flags.
fn mock_capabilities() -> AgentCapabilityFlags {
    AgentCapabilityFlags {
        supports_dynamic_modes: true,
        // The mock delivers no prompt anywhere: reject like
        // any driver without a prompt surface, so tests and
        // demos cannot pass on a silently dropped prompt.
        supports_system_prompt: Some(false),
        // The mock's thinking selection is recorded session
        // state (like mode/model) and reported in runtime
        // info, so switch tests observe it applied. The
        // catalog declares the accepted ids
        // (`mock_thinking_options`); anything else rejects
        // at create/resume/`set_thinking_option` instead of
        // being recorded as if applied.
        supports_thinking_option: Some(true),
        // The mock delivers no provider options anywhere:
        // reject like any driver without an options surface,
        // so tests and demos cannot pass on a silently
        // dropped record. (`null`-only still passes.)
        supports_provider_options: Some(false),
        // The mock holds no provider history, so a rewind
        // is trivially applied (recorded for assertions).
        supports_rewind_conversation: Some(true),
        supports_fork_current: Some(true),
        // No file-restore rewind, session listing, or
        // native core-tools delivery is wired for any
        // built-in driver (rewind cuts conversation only;
        // core tools ride MCP injection): provable `false`,
        // not unknown (docs/providers.md).
        supports_rewind_files: Some(false),
        supports_rewind_both: Some(false),
        supports_session_listing: Some(false),
        supports_native_agents_tools: Some(false),
        ..Default::default()
    }
}

impl MockClient {
    pub fn new() -> Self {
        MockClient::with_provider(agents_core::provider::PROVIDER_MOCK)
    }

    pub fn with_provider(provider: impl Into<String>) -> Self {
        MockClient {
            provider: provider.into(),
            capabilities: mock_capabilities(),
            available: true,
            fail_create: false,
            run_delay: std::time::Duration::ZERO,
            run_gate: None,
            recorder: Arc::new(MockRecorder::default()),
        }
    }

    /// Report unavailable from `is_available` (switch preflight
    /// must refuse before touching the current provider).
    pub fn unavailable(mut self) -> Self {
        self.available = false;
        self
    }

    /// Fail `create_session` (switch create-failure path).
    pub fn failing_create(mut self) -> Self {
        self.fail_create = true;
        self
    }

    /// Delay each `run` before replying, so tests can admit
    /// queued messages / switches mid-turn deterministically.
    pub fn with_run_delay(mut self, delay: std::time::Duration) -> Self {
        self.run_delay = delay;
        self
    }

    /// Hold each `run` at `gate` before replying, so tests can
    /// admit queued/steered prompts mid-turn without racing a
    /// fixed delay window. Release the gate to let turns settle.
    pub fn with_run_gate(mut self, gate: Arc<MockRunGate>) -> Self {
        self.run_gate = Some(gate);
        self
    }

    pub fn recorder(&self) -> Arc<MockRecorder> {
        self.recorder.clone()
    }
}

/// The mock's catalog modes: the single source catalog
/// publication and mode validation both read.
fn mock_modes() -> Vec<AgentMode> {
    vec![
        AgentMode {
            id: "default".into(),
            label: "Default".into(),
            description: None,
            icon: None,
            color_tier: None,
            is_unattended: Some(false),
        },
        AgentMode {
            id: "plan".into(),
            label: "Plan".into(),
            description: Some("Read-only planning mode".into()),
            icon: None,
            color_tier: None,
            is_unattended: Some(false),
        },
    ]
}

/// The mock catalog's declared thinking options: the single
/// source catalog publication and thinking validation both
/// read. No default: a session with no selection reports
/// none, matching the catalog.
fn mock_thinking_options() -> Vec<agents_core::agent::AgentSelectOption> {
    ["low", "medium", "high"]
        .into_iter()
        .map(|id| agents_core::agent::AgentSelectOption {
            id: id.to_string(),
            label: format!("{}{}", id[..1].to_uppercase(), &id[1..]),
            description: None,
            is_default: false,
        })
        .collect()
}

/// The mock's catalog models: the single source catalog
/// publication and thinking validation both read.
fn mock_models(provider: &str) -> Vec<AgentModelDefinition> {
    vec![AgentModelDefinition {
        provider: provider.to_string(),
        id: "mock-1".into(),
        aliases: None,
        is_selectable: Some(true),
        label: "Mock 1".into(),
        description: Some("In-process fake model for tests".into()),
        is_default: Some(true),
        context_window_max_tokens: Some(200_000),
        thinking_options: Some(mock_thinking_options()),
        default_thinking_option_id: None,
        legacy: None,
    }]
}

/// Reject a model the mock catalog does not declare. The
/// catalog is complete (`mock-1` only, the default), so an
/// undeclared or blank id recorded as the session model
/// claimed a selection nothing applied — the same rule
/// `validate_mock_thinking` applies to thinking options.
fn validate_mock_model(provider: &str, model: Option<&str>) -> Result<()> {
    crate::common::validate_model_not_blank(provider, model)?;
    match model {
        None | Some("mock-1") => Ok(()),
        Some(model) => Err(AgentsError::InvalidConfig(format!(
            "unknown model '{}' for provider '{provider}' (known: mock-1)",
            agents_core::provider::bound_echo_key(model)
        ))),
    }
}

/// Reject a thinking selection the mock catalog does not
/// declare. Blank/absent selects nothing and passes.
fn validate_mock_thinking(provider: &str, thinking_option_id: Option<&str>) -> Result<()> {
    agents_core::provider::validate_thinking_option_catalog(
        provider,
        &crate::common::models_catalog(&mock_models(provider)),
        None,
        thinking_option_id,
    )
}

#[async_trait]
impl AgentClient for MockClient {
    fn provider(&self) -> &str {
        &self.provider
    }

    fn capabilities(&self) -> &AgentCapabilityFlags {
        &self.capabilities
    }

    fn validate_thinking_option(
        &self,
        thinking_option_id: Option<&str>,
        model: Option<&str>,
        catalog: Option<&ProviderCatalog>,
    ) -> Result<()> {
        agents_core::provider::validate_thinking_option(
            &self.provider,
            &self.capabilities,
            thinking_option_id,
        )?;
        if let Some(catalog) = catalog {
            agents_core::provider::validate_thinking_option_catalog(
                &self.provider,
                catalog,
                model,
                thinking_option_id,
            )?;
        }
        // The declared set bounds the selection even when
        // the caller supplied no catalog (or a model the
        // catalog does not describe): the mock catalog is
        // complete, so an undeclared id is unknown, never
        // recorded as applied.
        validate_mock_thinking(&self.provider, thinking_option_id)
    }

    async fn create_session(&self, config: &AgentSessionConfig) -> Result<Arc<dyn AgentSession>> {
        self.validate_provider_options(config.provider_options.as_ref())?;
        self.validate_system_prompt(config.system_prompt.as_deref())?;
        self.validate_mcp_servers(config.mcp_servers.as_ref())?;
        self.validate_thinking_option(
            config.thinking_option_id.as_deref(),
            config.model.as_deref(),
            Some(&crate::common::models_catalog(&mock_models(&self.provider))),
        )?;
        crate::common::validate_mode(&self.provider, &mock_modes(), config.mode_id.as_deref())?;
        validate_mock_model(&self.provider, config.model.as_deref())?;
        self.recorder
            .created_configs
            .lock()
            .unwrap()
            .push(config.clone());
        if self.fail_create {
            return Err(AgentsError::provider(
                self.provider.clone(),
                "mock create_session failure",
            ));
        }
        let mut session = MockSession::with_recorder(config, self.recorder.clone());
        session.run_delay = self.run_delay;
        session.run_gate = self.run_gate.clone();
        if let Some(id) = &session.id {
            self.recorder
                .created_sessions
                .lock()
                .unwrap()
                .push(id.clone());
        }
        Ok(Arc::new(session))
    }

    async fn resume_session(
        &self,
        handle: &PersistenceHandle,
        overrides: &AgentSessionConfig,
    ) -> Result<Arc<dyn AgentSession>> {
        self.validate_provider_options(overrides.provider_options.as_ref())?;
        self.validate_system_prompt(overrides.system_prompt.as_deref())?;
        self.validate_mcp_servers(overrides.mcp_servers.as_ref())?;
        self.validate_thinking_option(
            overrides.thinking_option_id.as_deref(),
            overrides.model.as_deref(),
            Some(&crate::common::models_catalog(&mock_models(&self.provider))),
        )?;
        crate::common::validate_mode(&self.provider, &mock_modes(), overrides.mode_id.as_deref())?;
        validate_mock_model(&self.provider, overrides.model.as_deref())?;
        crate::common::resume_handle_id(&self.provider, Some("mock"), "Mock", handle, false)?;
        let mut config = overrides.clone();
        config.cwd = handle
            .metadata
            .as_ref()
            .and_then(|m| m.get("cwd"))
            .and_then(|v| v.as_str())
            .unwrap_or(&overrides.cwd)
            .to_string();
        Ok(Arc::new(MockSession::resumed(
            config,
            handle,
            self.recorder.clone(),
        )))
    }

    async fn fetch_catalog(&self) -> Result<ProviderCatalog> {
        Ok(ProviderCatalog {
            models: mock_models(&self.provider),
            modes: mock_modes(),
            default_mode_id: Some("default".into()),
            // The mock catalog is fixed and fully known
            // in-process: complete, not unknown (`None`).
            incomplete: Some(false),
        })
    }

    async fn is_available(&self) -> bool {
        self.available
    }
}

struct MockState {
    turn_counter: AtomicU64,
    cancelled: AtomicBool,
    closed: AtomicBool,
    /// A `run` turn is executing (steer only lands then).
    active: AtomicBool,
    /// Prompts accepted by `steer_active_turn`, in order.
    steered: Mutex<Vec<String>>,
    mode: Mutex<String>,
    model: Mutex<Option<String>>,
    thinking_option_id: Mutex<Option<String>>,
    pending_permissions: Mutex<Vec<AgentPermissionRequest>>,
    /// Scripted replies: if set, the session returns these instead of
    /// echoing the prompt (one per turn, in order).
    scripted: Mutex<Vec<String>>,
}

/// A mock session. `run` emits `turn_started`, the reply as one or more
/// assistant timeline chunks, then `turn_completed`.
pub struct MockSession {
    provider: String,
    id: Option<String>,
    cwd: String,
    capabilities: AgentCapabilityFlags,
    state: MockState,
    recorder: Arc<MockRecorder>,
    run_delay: std::time::Duration,
    run_gate: Option<Arc<MockRunGate>>,
}

impl MockSession {
    pub fn new(config: &AgentSessionConfig) -> Self {
        MockSession::with_recorder(config, Arc::new(MockRecorder::default()))
    }

    fn with_recorder(config: &AgentSessionConfig, recorder: Arc<MockRecorder>) -> Self {
        MockSession {
            provider: config.provider.clone(),
            id: Some(format!("mock-session-{}", uuid::Uuid::new_v4())),
            cwd: config.cwd.clone(),
            capabilities: mock_capabilities(),
            state: MockState {
                turn_counter: AtomicU64::new(0),
                cancelled: AtomicBool::new(false),
                closed: AtomicBool::new(false),
                active: AtomicBool::new(false),
                steered: Mutex::new(Vec::new()),
                mode: Mutex::new(
                    config
                        .mode_id
                        .clone()
                        .unwrap_or_else(|| "default".to_string()),
                ),
                // No model is the catalog default (`mock-1`),
                // like the real drivers; a live clear returns
                // to it instead of stamping `None`.
                model: Mutex::new(config.model.clone().or_else(|| Some("mock-1".to_string()))),
                thinking_option_id: Mutex::new(config.thinking_option_id.clone()),
                pending_permissions: Mutex::new(Vec::new()),
                scripted: Mutex::new(Vec::new()),
            },
            recorder,
            run_delay: std::time::Duration::ZERO,
            run_gate: None,
        }
    }

    fn resumed(
        config: AgentSessionConfig,
        handle: &PersistenceHandle,
        recorder: Arc<MockRecorder>,
    ) -> Self {
        let mut session = MockSession::with_recorder(&config, recorder);
        session.id = Some(handle.session_id.clone());
        session
    }

    /// Script the next turns' replies (consumed in order).
    pub fn script_replies(&self, replies: Vec<String>) {
        *self.state.scripted.lock().unwrap() = replies;
    }

    fn next_reply(&self, prompt: &str) -> String {
        let mut scripted = self.state.scripted.lock().unwrap();
        if !scripted.is_empty() {
            return scripted.remove(0);
        }
        format!("Mock reply to: {prompt}")
    }
}

#[async_trait]
impl AgentSession for MockSession {
    fn provider(&self) -> &str {
        &self.provider
    }

    fn id(&self) -> Option<String> {
        self.id.clone()
    }

    fn capabilities(&self) -> &AgentCapabilityFlags {
        &self.capabilities
    }

    async fn run(&self, prompt: &str, events: &AgentEventSink) -> Result<AgentRunResult> {
        if self.state.closed.load(Ordering::SeqCst) {
            return Err(AgentsError::provider(
                self.provider.clone(),
                "session is closed",
            ));
        }
        // Claim the turn slot before recording/resetting: a
        // concurrent run errors instead of clearing
        // `cancelled` under the turn in flight. Active for
        // the whole turn (incl. run_delay) so steer lands
        // mid-turn and is refused idle.
        let _turn_claim = crate::common::claim_turn(&self.state.active, &self.provider, "Mock")?;
        self.recorder
            .prompts
            .lock()
            .unwrap()
            .push(prompt.to_string());
        self.state.cancelled.store(false, Ordering::SeqCst);
        if let Some(gate) = &self.run_gate {
            gate.wait().await;
        }
        if !self.run_delay.is_zero() {
            tokio::time::sleep(self.run_delay).await;
        }
        let turn_no = self.state.turn_counter.fetch_add(1, Ordering::SeqCst) + 1;
        let turn_id = crate::unique_turn_id("mock", turn_no);
        let session_id = self.id.clone().unwrap_or_default();
        let _ = events.send(AgentStreamEvent::TurnStarted {
            provider: self.provider.clone(),
            turn_id: Some(turn_id.clone()),
        });
        let reply = self.next_reply(prompt);
        // Emit the reply in two chunks so stream coalescing has something
        // to fold (mirrors a real provider's chunked stream).
        let (first, second) = reply.split_at(reply.len() / 2);
        for chunk in [first, second] {
            if self.state.cancelled.load(Ordering::SeqCst) {
                let _ = events.send(AgentStreamEvent::TurnCanceled {
                    provider: self.provider.clone(),
                    reason: "interrupted".into(),
                    turn_id: Some(turn_id.clone()),
                });
                return Ok(AgentRunResult {
                    session_id,
                    final_text: String::new(),
                    usage: None,
                    timeline_count: 0,
                    canceled: true,
                    error: None,
                    code: None,
                });
            }
            let _ = events.send(AgentStreamEvent::Timeline {
                item: agents_core::TimelineItem::new(
                    Some(turn_id.clone()),
                    agents_core::TimelineKind::AssistantMessage {
                        message_id: format!("{turn_id}-msg"),
                        text: chunk.to_string(),
                    },
                ),
                provider: self.provider.clone(),
                turn_id: Some(turn_id.clone()),
                timestamp: None,
                turn_metrics: None,
            });
            // Let an interrupt land between chunks.
            tokio::task::yield_now().await;
        }
        if self.state.cancelled.load(Ordering::SeqCst) {
            let _ = events.send(AgentStreamEvent::TurnCanceled {
                provider: self.provider.clone(),
                reason: "interrupted".into(),
                turn_id: Some(turn_id.clone()),
            });
            return Ok(AgentRunResult {
                session_id,
                final_text: String::new(),
                usage: None,
                timeline_count: 0,
                canceled: true,
                error: None,
                code: None,
            });
        }
        let _ = events.send(AgentStreamEvent::TurnCompleted {
            provider: self.provider.clone(),
            usage: Some(agents_core::AgentUsage {
                input_tokens: Some(prompt.len() as u64),
                output_tokens: Some(reply.len() as u64),
                ..Default::default()
            }),
            turn_id: Some(turn_id.clone()),
            metrics: None,
        });
        Ok(AgentRunResult {
            session_id,
            final_text: agents_core::bounded_final_text(reply),
            usage: None,
            timeline_count: 0,
            canceled: false,
            error: None,
            code: None,
        })
    }

    async fn steer_active_turn(&self, prompt: &str, _expected_turn_id: &str) -> Result<bool> {
        // Idle guard (same contract as the real providers): a
        // steer with no running turn is not accepted and not
        // recorded — the caller queues instead of the message
        // vanishing into a turn that does not exist.
        if !self.state.active.load(Ordering::SeqCst) {
            return Ok(false);
        }
        self.state.steered.lock().unwrap().push(prompt.to_string());
        Ok(true)
    }

    fn is_turn_active(&self) -> bool {
        self.state.active.load(Ordering::SeqCst)
    }

    async fn interrupt(&self) -> Result<()> {
        self.state.cancelled.store(true, Ordering::SeqCst);
        Ok(())
    }

    async fn close(&self) -> Result<()> {
        self.state.closed.store(true, Ordering::SeqCst);
        if let Some(id) = &self.id {
            self.recorder
                .closed_sessions
                .lock()
                .unwrap()
                .push(id.clone());
        }
        Ok(())
    }

    async fn get_runtime_info(&self) -> Result<RuntimeInfo> {
        Ok(crate::common::runtime_info(
            self.provider.clone(),
            self.id.clone(),
            self.state.model.lock().unwrap().clone(),
            self.state.thinking_option_id.lock().unwrap().clone(),
            Some(self.state.mode.lock().unwrap().clone()),
        ))
    }

    async fn get_available_modes(&self) -> Result<Vec<AgentMode>> {
        Ok(self
            .fetch_catalog_for_modes()
            .await
            .map(|c| c.modes)
            .unwrap_or_default())
    }

    async fn get_current_mode(&self) -> Result<Option<String>> {
        Ok(Some(self.state.mode.lock().unwrap().clone()))
    }

    async fn set_mode(&self, mode_id: &str) -> Result<()> {
        crate::common::validate_mode(&self.provider, &mock_modes(), Some(mode_id))?;
        *self.state.mode.lock().unwrap() = mode_id.to_string();
        self.recorder
            .modes_set
            .lock()
            .unwrap()
            .push((self.id.clone().unwrap_or_default(), mode_id.to_string()));
        Ok(())
    }

    async fn set_model(&self, model_id: Option<&str>) -> Result<()> {
        validate_mock_model(&self.provider, model_id)?;
        *self.state.model.lock().unwrap() = model_id
            .map(str::to_string)
            .or_else(|| Some("mock-1".to_string()));
        self.recorder.models_set.lock().unwrap().push((
            self.id.clone().unwrap_or_default(),
            model_id.map(str::to_string),
        ));
        Ok(())
    }

    async fn set_thinking_option(&self, thinking_option_id: Option<&str>) -> Result<()> {
        validate_mock_thinking(&self.provider, thinking_option_id)?;
        // Blank clears, like `None` (trait contract).
        let thinking_option_id = thinking_option_id.filter(|id| !id.trim().is_empty());
        *self.state.thinking_option_id.lock().unwrap() = thinking_option_id.map(str::to_string);
        self.recorder.thinking_set.lock().unwrap().push((
            self.id.clone().unwrap_or_default(),
            thinking_option_id.map(str::to_string),
        ));
        Ok(())
    }

    fn get_pending_permissions(&self) -> Vec<AgentPermissionRequest> {
        self.state.pending_permissions.lock().unwrap().clone()
    }

    async fn respond_to_permission(
        &self,
        request_id: &str,
        _response: AgentPermissionResponse,
    ) -> Result<Option<String>> {
        self.state
            .pending_permissions
            .lock()
            .unwrap()
            .retain(|r| r.id != request_id);
        Ok(None)
    }

    fn describe_persistence(&self) -> Option<PersistenceHandle> {
        Some(PersistenceHandle {
            provider: self.provider.clone(),
            session_id: self.id.clone().unwrap_or_default(),
            native_handle: None,
            metadata: {
                let mut m = std::collections::HashMap::new();
                m.insert(
                    "cwd".to_string(),
                    serde_json::Value::String(self.cwd.clone()),
                );
                Some(m)
            },
        })
    }

    async fn can_stop_runtime(&self) -> Result<bool> {
        Ok(!self.is_turn_active())
    }

    async fn rewind_conversation(
        &self,
        target: &RewindTarget,
    ) -> Result<Option<PersistenceHandle>> {
        if self.state.closed.load(Ordering::SeqCst) {
            return Err(AgentsError::provider(
                self.provider.clone(),
                "session is closed",
            ));
        }
        self.recorder.rewinds.lock().unwrap().push(target.clone());
        Ok(self.describe_persistence())
    }

    async fn fork_current(&self) -> Result<PersistenceHandle> {
        Ok(PersistenceHandle {
            provider: self.provider.clone(),
            session_id: format!("{}-fork", self.id.clone().unwrap_or_default()),
            native_handle: None,
            metadata: None,
        })
    }
}

impl MockSession {
    async fn fetch_catalog_for_modes(&self) -> Result<ProviderCatalog> {
        MockClient::new().fetch_catalog().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn mock_run_emits_ordered_events() {
        let client = MockClient::new();
        let config = AgentSessionConfig {
            provider: "mock".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        let (tx, mut rx) = agents_core::agent_event_channel();
        let result = session.run("hello", &tx).await.unwrap();
        assert!(!result.canceled);
        assert!(result.final_text.contains("hello"));
        // Drain the channel: turn_started, 2 timeline chunks, turn_completed.
        let mut kinds = Vec::new();
        while let Ok(ev) = rx.try_recv() {
            kinds.push(match ev {
                AgentStreamEvent::TurnStarted { .. } => "turn_started",
                AgentStreamEvent::Timeline { .. } => "timeline",
                AgentStreamEvent::TurnCompleted { .. } => "turn_completed",
                _ => "?",
            });
        }
        assert_eq!(
            kinds,
            vec!["turn_started", "timeline", "timeline", "turn_completed"]
        );
    }

    /// Regression (dogfood 2026-12-13, real Pi): each CLI process
    /// resumes the session with a fresh turn counter, so turn 1
    /// reused `pi-turn-1` / `pi-turn-1-msg` and the timeline fold
    /// concatenated the new reply onto the stored row. Two session
    /// instances of the same provider (the resumed-process shape)
    /// must mint distinct turn and message ids even though both
    /// counters start at 1.
    #[tokio::test]
    async fn resumed_session_instances_mint_distinct_turn_and_message_ids() {
        let config = AgentSessionConfig {
            provider: "mock".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let mut seen = Vec::new();
        for prompt in ["stored-a", "alpha"] {
            // Fresh instance per turn = counter reset, as on resume.
            let session = MockSession::new(&config);
            let (tx, mut rx) = agents_core::agent_event_channel();
            session.run(prompt, &tx).await.unwrap();
            drop(tx);
            let mut turn_id = None;
            let mut message_id = None;
            while let Ok(ev) = rx.try_recv() {
                match ev {
                    AgentStreamEvent::TurnStarted { turn_id: id, .. } => turn_id = id,
                    AgentStreamEvent::Timeline { item, .. } => {
                        if let agents_core::TimelineKind::AssistantMessage {
                            message_id: id, ..
                        } = item.kind
                        {
                            message_id = Some(id);
                        }
                    }
                    _ => {}
                }
            }
            seen.push((turn_id.unwrap(), message_id.unwrap()));
            // No background-turn surface is wired: start_turn
            // refuses typed instead of minting an id for a
            // prompt it dropped.
            let err = session.start_turn(prompt).await.unwrap_err();
            assert!(
                matches!(err, AgentsError::StartTurnUnsupported { .. }),
                "{err:?}"
            );
        }
        assert!(seen[0].0.starts_with("mock-turn-1-"), "{seen:?}");
        assert!(seen[1].0.starts_with("mock-turn-1-"), "{seen:?}");
        assert_ne!(seen[0].0, seen[1].0, "turn ids reused across resume");
        assert_ne!(seen[0].1, seen[1].1, "message ids reused across resume");
        assert_eq!(seen[0].1, format!("{}-msg", seen[0].0));
        assert_eq!(seen[1].1, format!("{}-msg", seen[1].0));
    }

    #[tokio::test]
    async fn mock_steer_idle_refused_active_accepted() {
        let config = AgentSessionConfig {
            provider: "mock".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let mut session = MockSession::new(&config);
        session.run_delay = std::time::Duration::from_millis(200);
        let session = Arc::new(session);
        // Idle: refused, nothing recorded.
        assert!(!session.steer_active_turn("too soon", "t").await.unwrap());
        assert!(session.state.steered.lock().unwrap().is_empty());
        assert!(!session.is_turn_active());
        // Active (inside run_delay): accepted and recorded.
        let (tx, _rx) = agents_core::agent_event_channel();
        let run_session = session.clone();
        let run = tokio::spawn(async move { run_session.run("hi", &tx).await });
        for _ in 0..100 {
            if session.is_turn_active() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!(session.is_turn_active());
        assert!(!session.can_stop_runtime().await.unwrap());
        // Concurrent run is refused by the turn claim and does
        // not reset `cancelled` under the active turn.
        session.state.cancelled.store(true, Ordering::SeqCst);
        let (tx2, _rx2) = agents_core::agent_event_channel();
        assert!(session.run("second", &tx2).await.is_err());
        assert!(session.state.cancelled.load(Ordering::SeqCst));
        session.state.cancelled.store(false, Ordering::SeqCst);
        assert!(session.steer_active_turn("more", "t").await.unwrap());
        assert_eq!(
            session.state.steered.lock().unwrap().clone(),
            vec!["more".to_string()]
        );
        run.await.unwrap().unwrap();
        // Settled: idle again, steer refused, runtime stoppable.
        assert!(!session.is_turn_active());
        assert!(session.can_stop_runtime().await.unwrap());
        assert!(!session.steer_active_turn("late", "t").await.unwrap());
        assert_eq!(session.state.steered.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn mock_run_gate_holds_turn_until_released() {
        let gate = Arc::new(MockRunGate::new());
        let client = MockClient::new().with_run_gate(gate.clone());
        let config = AgentSessionConfig {
            provider: "mock".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        let (tx, _rx) = agents_core::agent_event_channel();
        let run_session = session.clone();
        let run = tokio::spawn(async move { run_session.run("hi", &tx).await });
        gate.wait_entered().await;
        assert!(session.is_turn_active());
        // Held: steer lands, the turn does not settle on its own.
        assert!(session.steer_active_turn("more", "t").await.unwrap());
        assert!(!run.is_finished());
        gate.release();
        run.await.unwrap().unwrap();
        // Gate stays open: the next turn runs straight through.
        let (tx, _rx) = agents_core::agent_event_channel();
        session.run("again", &tx).await.unwrap();
    }

    #[tokio::test]
    async fn mock_catalog() {
        let client = MockClient::new();
        // Client and session caps come from one constructor.
        let config = AgentSessionConfig {
            provider: "mock".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        assert_eq!(client.capabilities(), session.capabilities());
        assert!(client.is_available().await);
        let catalog = client.fetch_catalog().await.unwrap();
        assert_eq!(catalog.models.len(), 1);
        assert_eq!(catalog.default_mode_id.as_deref(), Some("default"));
        // Fixed in-process catalog: complete, with declared
        // thinking options validation bounds selections to.
        assert_eq!(catalog.incomplete, Some(false));
        let thinking: Vec<&str> = catalog.models[0]
            .thinking_options
            .as_ref()
            .unwrap()
            .iter()
            .map(|o| o.id.as_str())
            .collect();
        assert_eq!(thinking, ["low", "medium", "high"]);
        // Unknown thinkingOptionId rejects at create/resume/
        // set and in the client validator (no catalog
        // supplied); a declared id applies and clears.
        let bad_thinking = AgentSessionConfig {
            thinking_option_id: Some("turbo".into()),
            ..config.clone()
        };
        for err in [
            client.create_session(&bad_thinking).await.err().unwrap(),
            client
                .resume_session(
                    &PersistenceHandle {
                        provider: "mock".into(),
                        session_id: "sess-1".into(),
                        native_handle: None,
                        metadata: None,
                    },
                    &bad_thinking,
                )
                .await
                .err()
                .unwrap(),
            session
                .set_thinking_option(Some("turbo"))
                .await
                .unwrap_err(),
            client
                .validate_thinking_option(Some("turbo"), None, None)
                .unwrap_err(),
        ] {
            assert!(
                matches!(err, AgentsError::InvalidConfig(_))
                    && err.to_string().contains("unknown thinkingOptionId 'turbo'")
                    && err.to_string().contains("low, medium, high"),
                "{err:?}"
            );
        }
        session.set_thinking_option(Some("high")).await.unwrap();
        assert_eq!(
            session
                .get_runtime_info()
                .await
                .unwrap()
                .thinking_option_id
                .as_deref(),
            Some("high")
        );
        session.set_thinking_option(None).await.unwrap();
        assert_eq!(
            session.get_runtime_info().await.unwrap().thinking_option_id,
            None
        );
        // Undeclared/blank model rejects at create/resume
        // against the complete mock catalog (`mock-1`/None
        // only); foreign/blank resume handles are stale.
        let handle = PersistenceHandle {
            provider: "mock".into(),
            session_id: "sess-1".into(),
            native_handle: None,
            metadata: None,
        };
        for model in ["mock-9", "", "  "] {
            let bad_model = AgentSessionConfig {
                model: Some(model.into()),
                ..config.clone()
            };
            for err in [
                client.create_session(&bad_model).await.err().unwrap(),
                client
                    .resume_session(&handle, &bad_model)
                    .await
                    .err()
                    .unwrap(),
            ] {
                assert!(
                    matches!(err, AgentsError::InvalidConfig(_)),
                    "{model:?}: {err:?}"
                );
            }
        }
        for bad_handle in [
            PersistenceHandle {
                provider: "claude".into(),
                ..handle.clone()
            },
            PersistenceHandle {
                session_id: " ".into(),
                ..handle.clone()
            },
        ] {
            let err = client
                .resume_session(&bad_handle, &config)
                .await
                .err()
                .unwrap();
            assert!(err.is_stale_session_handle(), "{bad_handle:?}: {err:?}");
        }
        // Unknown mode rejects at create/resume/set_mode
        // against the mock's own catalog modes.
        let bad = AgentSessionConfig {
            mode_id: Some("paln".into()),
            ..config.clone()
        };
        let err = client.create_session(&bad).await.err().unwrap();
        assert!(
            matches!(err, AgentsError::InvalidConfig(_))
                && err
                    .to_string()
                    .contains("unknown mode 'paln' for provider 'mock'"),
            "{err:?}"
        );
        let handle = PersistenceHandle {
            provider: "mock".into(),
            session_id: "sess-1".into(),
            native_handle: None,
            metadata: None,
        };
        let err = client.resume_session(&handle, &bad).await.err().unwrap();
        assert!(matches!(err, AgentsError::InvalidConfig(_)), "{err:?}");
        let err = session.set_mode("paln").await.unwrap_err();
        assert!(matches!(err, AgentsError::InvalidConfig(_)), "{err:?}");
        assert_eq!(
            session.get_current_mode().await.unwrap().as_deref(),
            Some("default")
        );
        // No model is the catalog default; a live clear
        // returns to it instead of stamping None.
        assert_eq!(
            session.get_runtime_info().await.unwrap().model.as_deref(),
            Some("mock-1")
        );
        // The mock catalog is complete (`mock-1` only): an
        // undeclared or blank model refuses instead of being
        // stamped as applied, stamp untouched.
        for bad in [Some("mock-9"), Some(""), Some("  ")] {
            let err = session.set_model(bad).await.unwrap_err();
            assert!(
                matches!(err, AgentsError::InvalidConfig(_)),
                "{bad:?}: {err:?}"
            );
            assert_eq!(
                session.get_runtime_info().await.unwrap().model.as_deref(),
                Some("mock-1")
            );
        }
        session.set_model(Some("mock-1")).await.unwrap();
        session.set_model(None).await.unwrap();
        assert_eq!(
            session.get_runtime_info().await.unwrap().model.as_deref(),
            Some("mock-1")
        );
    }
}
