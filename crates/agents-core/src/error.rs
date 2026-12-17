//! Typed errors for the agents-core orchestration engine.
//!
//! Mirrors the TS daemon's fail-explicitly rule (see
//! `packages/server/AGENTS.md`): domain failures are typed, carry the
//! operation that failed, and never surface as bare strings.

use thiserror::Error;

#[derive(Debug, Error)]
pub enum AgentsError {
    #[error("core is not started")]
    NotStarted,

    #[error("core is already started")]
    AlreadyStarted,

    /// A mutation was attempted on a core started read-only
    /// (`StartMode::ReadOnly`): reads load state without repair or
    /// recovery, and every write path refuses with this error
    /// instead of touching the home a primary daemon owns.
    #[error("core is read-only: {0} is not allowed")]
    ReadOnly(String),

    #[error("agent not found: {0}")]
    AgentNotFound(String),

    /// The agent exists but is archived (soft-deleted): prompts,
    /// turns, provider switches, and schedule targets refuse
    /// instead of resurrecting it. Wire code `agent_archived`.
    #[error("agent {0} is archived")]
    AgentArchived(String),

    #[error("agent already exists: {0}")]
    AgentAlreadyExists(String),

    /// The agent's record file exists but cannot be parsed (or
    /// exceeds the state-file cap). Distinct from
    /// [`AgentsError::AgentNotFound`]: the record is present and
    /// possibly recoverable by hand, so saves refuse instead of
    /// treating it as deleted and overwriting or tombstoning it.
    #[error("agent record corrupt: {id} at {path}: {reason}")]
    AgentRecordCorrupt {
        id: String,
        path: String,
        reason: String,
    },

    #[error("workspace not found: {0}")]
    WorkspaceNotFound(String),

    #[error("project not found: {0}")]
    ProjectNotFound(String),

    /// No catalog label with this (normalized, case-insensitive)
    /// name. Wire code `workspace_label_not_found`.
    #[error("workspace label not found: {0}")]
    WorkspaceLabelNotFound(String),

    /// A catalog label already owns this case-insensitive name;
    /// rename onto an existing name is refused, never merged.
    /// Wire code `workspace_label_already_exists`.
    #[error("workspace label already exists: {0}")]
    WorkspaceLabelAlreadyExists(String),

    /// Empty label name or a colour outside the ten identity
    /// colours. Wire code `workspace_label_invalid`.
    #[error("invalid workspace label: {0}")]
    WorkspaceLabelInvalid(String),

    /// A compound label commit could not be determined or rolled
    /// back; the workspace registry is frozen for writes until a
    /// restart performs recovery (docs/data-model.md). Wire code
    /// `workspace_label_storage_uncertain`.
    #[error("workspace label storage uncertain; registry writes are frozen until restart")]
    WorkspaceLabelStorageUncertain,

    #[error("schedule not found: {0}")]
    ScheduleNotFound(String),

    /// No connected-host registration with this id. Wire code
    /// `host_not_found` (CLI exit 3, local and daemon-routed).
    #[error("no host registration '{0}'")]
    HostNotFound(String),

    /// No plugin with this id is configured/registered. Wire
    /// code `plugin_not_found` (CLI exit 3, local and
    /// daemon-routed, like every other not-found).
    #[error("plugin '{0}' not found")]
    PluginNotFound(String),

    #[error("invalid lifecycle transition: {from} -> {to}")]
    InvalidTransition { from: String, to: String },

    #[error("invalid agent config: {0}")]
    InvalidConfig(String),

    #[error("provider error ({provider}): {message}")]
    Provider {
        provider: String,
        message: String,
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },

    #[error("provider unavailable: {0}")]
    ProviderUnavailable(String),

    /// The persisted session handle definitively no longer
    /// resumes (gone/empty/wrong-provider handle, or the
    /// provider does not support loading it). This is the ONLY
    /// resume failure `ensure_session` may fall back from to a
    /// fresh session: auth/config/transport errors propagate,
    /// so a broken credential or config is never masked by
    /// silently starting over with no history.
    #[error("stale session handle ({provider}): {message}")]
    StaleSessionHandle { provider: String, message: String },

    #[error("permission denied: {0}")]
    PermissionDenied(String),

    #[error("permission request not found: {0}")]
    PermissionRequestNotFound(String),

    #[error("message queue is full (max {max} messages) for agent {agent_id}")]
    QueueFull { agent_id: String, max: usize },

    #[error("duplicate message id: {0}")]
    DuplicateMessage(String),

    /// Aggregate serialized queue bytes would pass the admission
    /// cap (see `tasks::MAX_QUEUE_BYTES`). Wire code
    /// `resource_limit`.
    #[error("message queue byte limit reached (max {max_bytes} serialized bytes)")]
    QueueBytesExceeded { max_bytes: usize },

    /// No queued message with this id for the agent (already
    /// dispatched, withdrawn, or never admitted). Wire code
    /// `queue_message_not_found`.
    #[error("no queued message '{message_id}' for agent {agent_id}")]
    QueuedMessageNotFound {
        agent_id: String,
        message_id: String,
    },

    /// The queued message is being dispatched to the provider, so
    /// withdraw/promote refuse it (docs/agent-lifecycle.md: a
    /// dispatching row takes no command). Wire code
    /// `queue_message_dispatching`.
    #[error("queued message '{message_id}' for agent {agent_id} is dispatching")]
    QueuedMessageDispatching {
        agent_id: String,
        message_id: String,
    },

    /// A client `messageId` was reused with a different request
    /// (the stored receipt hash does not match). Wire code
    /// `message_id_conflict`.
    #[error("messageId '{message_id}' was already used with a different request")]
    MessageIdConflict { message_id: String },

    /// A previous process claimed this `messageId` and died while
    /// dispatching, so the prompt may or may not have reached the
    /// provider. Wire code `agent_request_outcome_unknown`; the
    /// caller must inspect the agent and choose a new id rather
    /// than resubmitting blindly.
    #[error("outcome of messageId '{message_id}' is unknown (dispatch interrupted by restart)")]
    RequestOutcomeUnknown { message_id: String },

    #[error("operation timed out: {operation} after {waited_ms}ms")]
    Timeout { operation: String, waited_ms: u64 },

    #[error("turn was canceled before starting")]
    TurnStartCanceled,

    /// A workspace archive aborted at a checkpoint because an
    /// undo arrived in its lane (docs/agent-lifecycle.md).
    /// Wire code `canceled`.
    #[error("workspace archive canceled by undo")]
    WorkspaceArchiveCanceled,

    #[error("rewind was not applied: conversation unchanged")]
    RewindNotApplied,

    /// The agent's provider cannot rewind its conversation
    /// (`supportsRewindConversation` is not `true`): the core
    /// refuses rather than retiring rows the provider still holds.
    #[error("provider '{provider}' does not support conversation rewind")]
    RewindUnsupported { provider: String },

    /// The agent's provider has no native current-context fork;
    /// handoff-seed fork is an owner design decision, so the core
    /// refuses rather than faking continuity. Wire code
    /// `fork_unsupported`.
    #[error("provider '{provider}' does not support native fork")]
    ForkUnsupported { provider: String },

    /// No active timeline row carries the rewind target id.
    #[error("rewind target message not found: {message_id}")]
    RewindMessageNotFound { message_id: String },

    /// The target text matches several provider user messages and
    /// the ordinal does not disambiguate them; forking any one
    /// could cut the conversation at the wrong point.
    #[error("rewind target is ambiguous: {matches} provider user messages match")]
    RewindAmbiguous { matches: usize },

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("serialization error: {0}")]
    Serde(#[from] serde_json::Error),

    #[error("storage error: {0}")]
    Storage(String),

    #[error("{0}")]
    Other(String),
}

pub type Result<T> = std::result::Result<T, AgentsError>;

impl AgentsError {
    pub fn provider(provider: impl Into<String>, message: impl Into<String>) -> Self {
        AgentsError::Provider {
            provider: provider.into(),
            message: message.into(),
            source: None,
        }
    }

    pub fn stale_session_handle(provider: impl Into<String>, message: impl Into<String>) -> Self {
        AgentsError::StaleSessionHandle {
            provider: provider.into(),
            message: message.into(),
        }
    }

    pub fn is_stale_session_handle(&self) -> bool {
        matches!(self, AgentsError::StaleSessionHandle { .. })
    }

    pub fn storage(message: impl Into<String>) -> Self {
        AgentsError::Storage(message.into())
    }
}
