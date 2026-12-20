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

    /// Native worktree creation named a base/existing branch
    /// (or ref) the repository does not have. Wire code
    /// `unknown_branch`; a not-found outcome, so CLI exit 3
    /// like every other `*_not_found`, on local, daemon-RPC,
    /// and MCP surfaces alike. Previously a pseudo-code
    /// prefix inside `Other`, which each surface flattened
    /// differently (generic `error`/fallback code, exit 1).
    #[error("unknown branch '{0}'")]
    UnknownBranch(String),

    /// Native worktree creation tried to check out a branch
    /// another worktree already has checked out (or that
    /// already exists, per git's refusal in `message`). Wire
    /// code `branch_already_checked_out`; a conflict, so CLI
    /// exit 1 like `agent_already_exists` /
    /// `message_id_conflict`, not a usage error.
    #[error("branch '{branch}' is already checked out: {message}")]
    BranchAlreadyCheckedOut { branch: String, message: String },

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

    /// A command naming a plugin while `pluginsEnabled` is
    /// false (or that plugin's entry is disabled). Wire code
    /// `plugins_disabled` (CLI exit 2, local and daemon-routed
    /// alike); listing plugins is not an error — it is empty.
    #[error("plugins are disabled: set pluginsEnabled=true in config.json")]
    PluginsDisabled,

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

    /// An admission cap refused a creation (agent count,
    /// per-parent children, spawn depth, schedule count).
    /// The message names the limit and the remedy. Wire code
    /// `resource_limit`, like [`AgentsError::QueueBytesExceeded`].
    #[error("{0}")]
    ResourceLimit(String),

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

    /// The provider session has no background-turn surface:
    /// `start_turn` would drop the prompt, so the trait
    /// default refuses instead of minting a turn id for a
    /// turn that never runs. Turns run through `run`.
    /// Wire code `start_turn_unsupported`.
    #[error("provider '{provider}' does not support start_turn; run the turn through run")]
    StartTurnUnsupported { provider: String },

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

/// CLI alias for the canonical wire code `invalid_request`
/// ([`AgentsError::InvalidConfig`]): daemon RPC and MCP report
/// `invalid_request`, the CLI `--json` surface has always
/// reported `invalid_config` (docs/cli.md exit `2`), local and
/// daemon-routed alike. One alias, defined here; no other
/// surface invents its own spelling.
pub const INVALID_CONFIG_CLI_ALIAS: &str = "invalid_config";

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
    /// Canonical machine code for this error on every wire
    /// surface (daemon `rpc_error.code`, MCP `isError` text
    /// prefix, CLI `--json` `code` modulo the one documented
    /// alias [`INVALID_CONFIG_CLI_ALIAS`]). Exhaustive on
    /// purpose: a new variant does not compile until it picks
    /// a code here, instead of each surface flattening it into
    /// its own fallback. Codes already on the wire keep their
    /// spelling (`resource_limit`, `message_not_found`,
    /// `agent_request_outcome_unknown`, `canceled`, ...).
    pub fn wire_code(&self) -> &'static str {
        match self {
            AgentsError::NotStarted => "core_not_started",
            AgentsError::AlreadyStarted => "core_already_started",
            AgentsError::ReadOnly(_) => "read_only",
            AgentsError::AgentNotFound(_) => "agent_not_found",
            AgentsError::AgentArchived(_) => "agent_archived",
            AgentsError::AgentAlreadyExists(_) => "agent_already_exists",
            AgentsError::AgentRecordCorrupt { .. } => "agent_record_corrupt",
            AgentsError::WorkspaceNotFound(_) => "workspace_not_found",
            AgentsError::ProjectNotFound(_) => "project_not_found",
            AgentsError::UnknownBranch(_) => "unknown_branch",
            AgentsError::BranchAlreadyCheckedOut { .. } => "branch_already_checked_out",
            AgentsError::WorkspaceLabelNotFound(_) => "workspace_label_not_found",
            AgentsError::WorkspaceLabelAlreadyExists(_) => "workspace_label_already_exists",
            AgentsError::WorkspaceLabelInvalid(_) => "workspace_label_invalid",
            AgentsError::WorkspaceLabelStorageUncertain => "workspace_label_storage_uncertain",
            AgentsError::ScheduleNotFound(_) => "schedule_not_found",
            AgentsError::HostNotFound(_) => "host_not_found",
            AgentsError::PluginNotFound(_) => "plugin_not_found",
            AgentsError::PluginsDisabled => "plugins_disabled",
            AgentsError::InvalidTransition { .. } => "invalid_transition",
            // Canonical wire spelling; CLI presents the
            // documented `invalid_config` alias (cli_code).
            AgentsError::InvalidConfig(_) => "invalid_request",
            AgentsError::Provider { .. } => "provider_error",
            AgentsError::ProviderUnavailable(_) => "provider_unavailable",
            AgentsError::StaleSessionHandle { .. } => "stale_session_handle",
            AgentsError::PermissionDenied(_) => "permission_denied",
            AgentsError::PermissionRequestNotFound(_) => "permission_request_not_found",
            AgentsError::QueueFull { .. } => "queue_full",
            AgentsError::DuplicateMessage(_) => "duplicate_message",
            AgentsError::QueueBytesExceeded { .. } => "resource_limit",
            AgentsError::ResourceLimit(_) => "resource_limit",
            AgentsError::QueuedMessageNotFound { .. } => "queue_message_not_found",
            AgentsError::QueuedMessageDispatching { .. } => "queue_message_dispatching",
            AgentsError::MessageIdConflict { .. } => "message_id_conflict",
            AgentsError::RequestOutcomeUnknown { .. } => "agent_request_outcome_unknown",
            AgentsError::Timeout { .. } => "timeout",
            AgentsError::TurnStartCanceled => "canceled",
            AgentsError::WorkspaceArchiveCanceled => "canceled",
            AgentsError::RewindNotApplied => "rewind_not_applied",
            AgentsError::RewindUnsupported { .. } => "rewind_unsupported",
            AgentsError::ForkUnsupported { .. } => "fork_unsupported",
            AgentsError::StartTurnUnsupported { .. } => "start_turn_unsupported",
            AgentsError::RewindMessageNotFound { .. } => "message_not_found",
            AgentsError::RewindAmbiguous { .. } => "rewind_ambiguous",
            AgentsError::Io(_) => "io_error",
            AgentsError::Serde(_) => "serialization_error",
            AgentsError::Storage(_) => "storage_error",
            AgentsError::Other(_) => "error",
        }
    }

    /// Wire code for a daemon RPC reply: typed domain errors
    /// keep [`AgentsError::wire_code`]; the generic bucket
    /// (`Other`/`Io`/`Serde`/`Storage`) keeps the caller's
    /// per-operation `fallback` (`agent_create_failed`, ...)
    /// that existing RPC clients already branch on.
    pub fn wire_code_or(&self, fallback: &'static str) -> &'static str {
        match self {
            AgentsError::Io(_)
            | AgentsError::Serde(_)
            | AgentsError::Storage(_)
            | AgentsError::Other(_) => fallback,
            _ => self.wire_code(),
        }
    }

    /// Code the CLI prints in `--json` errors: the wire code,
    /// except `InvalidConfig` keeps its documented
    /// [`INVALID_CONFIG_CLI_ALIAS`] spelling.
    pub fn cli_code(&self) -> &'static str {
        match self {
            AgentsError::InvalidConfig(_) => INVALID_CONFIG_CLI_ALIAS,
            _ => self.wire_code(),
        }
    }

    /// CLI process exit for this error (docs/cli.md matrix):
    /// `2` usage/invalid, `3` not found, `124` timeout (GNU
    /// `timeout`), `130` canceled (128+SIGINT), `1` otherwise.
    /// Exhaustive alongside `wire_code`.
    pub fn cli_exit_code(&self) -> i32 {
        match self {
            AgentsError::AgentNotFound(_)
            | AgentsError::WorkspaceNotFound(_)
            | AgentsError::ProjectNotFound(_)
            | AgentsError::UnknownBranch(_)
            | AgentsError::WorkspaceLabelNotFound(_)
            | AgentsError::ScheduleNotFound(_)
            | AgentsError::HostNotFound(_)
            | AgentsError::PluginNotFound(_)
            | AgentsError::PermissionRequestNotFound(_)
            | AgentsError::QueuedMessageNotFound { .. }
            | AgentsError::RewindMessageNotFound { .. } => 3,
            AgentsError::WorkspaceLabelInvalid(_)
            | AgentsError::InvalidConfig(_)
            | AgentsError::PluginsDisabled => 2,
            AgentsError::Timeout { .. } => 124,
            AgentsError::TurnStartCanceled | AgentsError::WorkspaceArchiveCanceled => 130,
            AgentsError::NotStarted
            | AgentsError::AlreadyStarted
            | AgentsError::ReadOnly(_)
            | AgentsError::AgentArchived(_)
            | AgentsError::BranchAlreadyCheckedOut { .. }
            | AgentsError::AgentAlreadyExists(_)
            | AgentsError::AgentRecordCorrupt { .. }
            | AgentsError::WorkspaceLabelAlreadyExists(_)
            | AgentsError::WorkspaceLabelStorageUncertain
            | AgentsError::InvalidTransition { .. }
            | AgentsError::Provider { .. }
            | AgentsError::ProviderUnavailable(_)
            | AgentsError::StaleSessionHandle { .. }
            | AgentsError::PermissionDenied(_)
            | AgentsError::QueueFull { .. }
            | AgentsError::DuplicateMessage(_)
            | AgentsError::QueueBytesExceeded { .. }
            | AgentsError::ResourceLimit(_)
            | AgentsError::QueuedMessageDispatching { .. }
            | AgentsError::MessageIdConflict { .. }
            | AgentsError::RequestOutcomeUnknown { .. }
            | AgentsError::RewindNotApplied
            | AgentsError::RewindUnsupported { .. }
            | AgentsError::ForkUnsupported { .. }
            | AgentsError::StartTurnUnsupported { .. }
            | AgentsError::RewindAmbiguous { .. }
            | AgentsError::Io(_)
            | AgentsError::Serde(_)
            | AgentsError::Storage(_)
            | AgentsError::Other(_) => 1,
        }
    }

    /// Reverse lookup for a routed error flattened to
    /// `code: message`: the canonical `(&'static str, exit)`
    /// for a known wire code, accepting the CLI alias
    /// `invalid_config` as `invalid_request`. `None` for
    /// anything else (per-operation `*_failed` fallbacks and
    /// prose are not typed codes). Kept in sync with
    /// `wire_code`/`cli_exit_code` by the table test below.
    pub fn from_wire_code(code: &str) -> Option<(&'static str, i32)> {
        let found = match code {
            "core_not_started" => ("core_not_started", 1),
            "core_already_started" => ("core_already_started", 1),
            "read_only" => ("read_only", 1),
            "agent_not_found" => ("agent_not_found", 3),
            "agent_archived" => ("agent_archived", 1),
            "agent_already_exists" => ("agent_already_exists", 1),
            "agent_record_corrupt" => ("agent_record_corrupt", 1),
            "workspace_not_found" => ("workspace_not_found", 3),
            "project_not_found" => ("project_not_found", 3),
            "unknown_branch" => ("unknown_branch", 3),
            "branch_already_checked_out" => ("branch_already_checked_out", 1),
            "workspace_label_not_found" => ("workspace_label_not_found", 3),
            "workspace_label_already_exists" => ("workspace_label_already_exists", 1),
            "workspace_label_invalid" => ("workspace_label_invalid", 2),
            "workspace_label_storage_uncertain" => ("workspace_label_storage_uncertain", 1),
            "schedule_not_found" => ("schedule_not_found", 3),
            "host_not_found" => ("host_not_found", 3),
            "plugin_not_found" => ("plugin_not_found", 3),
            "plugins_disabled" => ("plugins_disabled", 2),
            "invalid_transition" => ("invalid_transition", 1),
            "invalid_request" | INVALID_CONFIG_CLI_ALIAS => ("invalid_request", 2),
            "provider_error" => ("provider_error", 1),
            "provider_unavailable" => ("provider_unavailable", 1),
            "stale_session_handle" => ("stale_session_handle", 1),
            "permission_denied" => ("permission_denied", 1),
            "permission_request_not_found" => ("permission_request_not_found", 3),
            "queue_full" => ("queue_full", 1),
            "duplicate_message" => ("duplicate_message", 1),
            "resource_limit" => ("resource_limit", 1),
            "queue_message_not_found" => ("queue_message_not_found", 3),
            "queue_message_dispatching" => ("queue_message_dispatching", 1),
            "message_id_conflict" => ("message_id_conflict", 1),
            "agent_request_outcome_unknown" => ("agent_request_outcome_unknown", 1),
            "timeout" => ("timeout", 124),
            "canceled" => ("canceled", 130),
            "rewind_not_applied" => ("rewind_not_applied", 1),
            "rewind_unsupported" => ("rewind_unsupported", 1),
            "fork_unsupported" => ("fork_unsupported", 1),
            "start_turn_unsupported" => ("start_turn_unsupported", 1),
            "message_not_found" => ("message_not_found", 3),
            "rewind_ambiguous" => ("rewind_ambiguous", 1),
            "io_error" => ("io_error", 1),
            "serialization_error" => ("serialization_error", 1),
            "storage_error" => ("storage_error", 1),
            "error" => ("error", 1),
            _ => return None,
        };
        Some(found)
    }
}

#[cfg(test)]
mod wire_code_tests {
    use super::AgentsError as E;
    use super::*;

    /// One instance of every variant: the exit/wire table
    /// test below fails if a variant is added here without a
    /// `from_wire_code` row (and `wire_code`/`cli_exit_code`
    /// will not compile at all until it is mapped there).
    fn every_variant() -> Vec<AgentsError> {
        vec![
            E::NotStarted,
            E::AlreadyStarted,
            E::ReadOnly("op".into()),
            E::AgentNotFound("a".into()),
            E::AgentArchived("a".into()),
            E::AgentAlreadyExists("a".into()),
            E::AgentRecordCorrupt {
                id: "a".into(),
                path: "p".into(),
                reason: "r".into(),
            },
            E::WorkspaceNotFound("w".into()),
            E::ProjectNotFound("p".into()),
            E::UnknownBranch("feat".into()),
            E::BranchAlreadyCheckedOut {
                branch: "main".into(),
                message: "already checked out".into(),
            },
            E::WorkspaceLabelNotFound("l".into()),
            E::WorkspaceLabelAlreadyExists("l".into()),
            E::WorkspaceLabelInvalid("l".into()),
            E::WorkspaceLabelStorageUncertain,
            E::ScheduleNotFound("s".into()),
            E::HostNotFound("h".into()),
            E::PluginNotFound("p".into()),
            E::PluginsDisabled,
            E::InvalidTransition {
                from: "a".into(),
                to: "b".into(),
            },
            E::InvalidConfig("x".into()),
            E::provider("mock", "boom"),
            E::ProviderUnavailable("mock".into()),
            E::stale_session_handle("mock", "gone"),
            E::PermissionDenied("no".into()),
            E::PermissionRequestNotFound("r".into()),
            E::QueueFull {
                agent_id: "a".into(),
                max: 1,
            },
            E::DuplicateMessage("m".into()),
            E::QueueBytesExceeded { max_bytes: 1 },
            E::ResourceLimit("agent limit (1) reached".into()),
            E::QueuedMessageNotFound {
                agent_id: "a".into(),
                message_id: "m".into(),
            },
            E::QueuedMessageDispatching {
                agent_id: "a".into(),
                message_id: "m".into(),
            },
            E::MessageIdConflict {
                message_id: "m".into(),
            },
            E::RequestOutcomeUnknown {
                message_id: "m".into(),
            },
            E::Timeout {
                operation: "op".into(),
                waited_ms: 1,
            },
            E::TurnStartCanceled,
            E::WorkspaceArchiveCanceled,
            E::RewindNotApplied,
            E::RewindUnsupported {
                provider: "mock".into(),
            },
            E::ForkUnsupported {
                provider: "mock".into(),
            },
            E::StartTurnUnsupported {
                provider: "mock".into(),
            },
            E::RewindMessageNotFound {
                message_id: "m".into(),
            },
            E::RewindAmbiguous { matches: 2 },
            E::Io(std::io::Error::other("io")),
            E::Serde(serde_json::from_str::<serde_json::Value>("x").unwrap_err()),
            E::Storage("db".into()),
            E::Other("boom".into()),
        ]
    }

    #[test]
    fn wire_code_exit_table_round_trips_every_variant() {
        for error in every_variant() {
            assert_eq!(
                AgentsError::from_wire_code(error.wire_code()),
                Some((error.wire_code(), error.cli_exit_code())),
                "{error:?}"
            );
            // CLI code is the wire code except the one alias.
            if error.wire_code() == "invalid_request" {
                assert_eq!(error.cli_code(), INVALID_CONFIG_CLI_ALIAS);
            } else {
                assert_eq!(error.cli_code(), error.wire_code(), "{error:?}");
            }
        }
        // The alias resolves back to the canonical wire code.
        assert_eq!(
            AgentsError::from_wire_code(INVALID_CONFIG_CLI_ALIAS),
            Some(("invalid_request", 2))
        );
        // Per-operation fallbacks / prose are not typed codes.
        assert_eq!(AgentsError::from_wire_code("agent_create_failed"), None);
        assert_eq!(AgentsError::from_wire_code(""), None);
    }

    #[test]
    fn generic_bucket_keeps_operation_fallback() {
        for error in [
            E::Other("boom".into()),
            E::Storage("db".into()),
            E::Io(std::io::Error::other("io")),
        ] {
            assert_eq!(
                error.wire_code_or("agent_create_failed"),
                "agent_create_failed"
            );
        }
        assert_eq!(
            E::AgentNotFound("a".into()).wire_code_or("agent_create_failed"),
            "agent_not_found"
        );
        assert_eq!(
            E::InvalidConfig("x".into()).wire_code_or("workspace_create_failed"),
            "invalid_request"
        );
        assert_eq!(
            E::WorkspaceLabelInvalid("l".into()).wire_code_or("workspace_create_failed"),
            "workspace_label_invalid"
        );
        // Native-worktree branch failures are typed, never
        // the per-operation fallback: not-found exit for an
        // unknown branch, conflict exit for a checked-out one.
        let unknown = E::UnknownBranch("feat".into());
        assert_eq!(
            unknown.wire_code_or("workspace_create_failed"),
            "unknown_branch"
        );
        assert_eq!(unknown.cli_code(), "unknown_branch");
        assert_eq!(unknown.cli_exit_code(), 3);
        let checked_out = E::BranchAlreadyCheckedOut {
            branch: "main".into(),
            message: "already checked out".into(),
        };
        assert_eq!(
            checked_out.wire_code_or("workspace_create_failed"),
            "branch_already_checked_out"
        );
        assert_eq!(checked_out.cli_code(), "branch_already_checked_out");
        assert_eq!(checked_out.cli_exit_code(), 1);
    }
}
