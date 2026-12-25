//! Typed errors for the agents-core orchestration engine.
//!
//! Mirrors the TS daemon's fail-explicitly rule (see
//! `packages/server/AGENTS.md`): domain failures are typed, carry the
//! operation that failed, and never surface as bare strings.
//!
//! Display is hand-written (no derive) so every interpolated
//! payload is capped at render time: the variants are public
//! and constructed directly all over the workspace, so a
//! construction-site cap alone would be bypassable, while
//! every surface (daemon RPC, MCP, CLI, logs) renders the
//! error through `Display`. Free-form message payloads cap
//! at [`MAX_AGENTS_ERROR_MESSAGE_BYTES`] (the daemon
//! `rpc_error` / MCP error cap); echoed ids, names, paths,
//! and provider names cap at [`MAX_AGENTS_ERROR_ECHO_BYTES`]
//! (the plugin / host-link error cap). The constructors
//! ([`AgentsError::provider`], [`AgentsError::stale_session_handle`],
//! [`AgentsError::storage`]) additionally truncate what they
//! retain, so a hostile payload is not pinned whole in the
//! error value. Codes and message shape are unchanged below
//! the caps; over-cap payloads keep their prefix plus `…`.

/// Cap on a free-form message payload rendered by
/// [`AgentsError`]'s `Display`: the same 8192 bytes the
/// daemon `rpc_error` frame and MCP error responses allow,
/// so no surface loses diagnostic text it shows today, and
/// the surfaces without a frame cap (CLI, logs) gain one.
pub const MAX_AGENTS_ERROR_MESSAGE_BYTES: usize = 8192;

/// Cap on an echoed identifier/name/path/provider rendered
/// by [`AgentsError`]'s `Display`: the same 2048 bytes the
/// plugin and host-link error paths retain. Caller-supplied
/// ids reaching a not-found/conflict echo are otherwise
/// unbounded on several paths.
pub const MAX_AGENTS_ERROR_ECHO_BYTES: usize = 2048;

const TRUNCATION_MARKER: &str = "…";

/// Borrowed prefix of `value` at most `cap` bytes, cut on a
/// char boundary. No allocation.
fn capped_prefix(value: &str, cap: usize) -> &str {
    if value.len() <= cap {
        return value;
    }
    let mut end = cap;
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    &value[..end]
}

/// A payload rendered capped at `cap` bytes plus
/// [`TRUNCATION_MARKER`] when truncated.
struct Capped<'a>(&'a str, usize);

impl std::fmt::Display for Capped<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(capped_prefix(self.0, self.1))?;
        if self.0.len() > self.1 {
            f.write_str(TRUNCATION_MARKER)?;
        }
        Ok(())
    }
}

/// Echoed id/name/path/provider field, capped at
/// [`MAX_AGENTS_ERROR_ECHO_BYTES`].
fn echo(value: &str) -> Capped<'_> {
    Capped(value, MAX_AGENTS_ERROR_ECHO_BYTES)
}

/// Free-form message field, capped at
/// [`MAX_AGENTS_ERROR_MESSAGE_BYTES`].
fn message(value: &str) -> Capped<'_> {
    Capped(value, MAX_AGENTS_ERROR_MESSAGE_BYTES)
}

/// Truncate an owned payload a constructor retains to `cap`
/// bytes plus the marker, in a fresh allocation so the
/// hostile original's capacity is not pinned either.
fn capped_owned(value: String, cap: usize) -> String {
    if value.len() <= cap {
        return value;
    }
    let mut out = capped_prefix(&value, cap).to_string();
    out.push_str(TRUNCATION_MARKER);
    out
}

/// Render an inner error (`Io`/`Serde`) capped at
/// [`MAX_AGENTS_ERROR_MESSAGE_BYTES`] without first
/// formatting it whole into a `String`: writes past the cap
/// are dropped as they arrive.
fn write_inner_capped(
    f: &mut std::fmt::Formatter<'_>,
    prefix: &str,
    inner: &dyn std::fmt::Display,
) -> std::fmt::Result {
    struct CappedWriter {
        buf: String,
        overflow: bool,
    }
    impl std::fmt::Write for CappedWriter {
        fn write_str(&mut self, s: &str) -> std::fmt::Result {
            if self.overflow {
                return Ok(());
            }
            let room = MAX_AGENTS_ERROR_MESSAGE_BYTES.saturating_sub(self.buf.len());
            if s.len() <= room {
                self.buf.push_str(s);
            } else {
                self.buf.push_str(capped_prefix(s, room));
                self.overflow = true;
            }
            Ok(())
        }
    }
    use std::fmt::Write as _;
    let mut writer = CappedWriter {
        buf: String::new(),
        overflow: false,
    };
    // CappedWriter never errors.
    let _ = write!(writer, "{inner}");
    write!(f, "{prefix}{}", writer.buf)?;
    if writer.overflow {
        f.write_str(TRUNCATION_MARKER)?;
    }
    Ok(())
}

#[derive(Debug)]
pub enum AgentsError {
    NotStarted,

    AlreadyStarted,

    /// A mutation was attempted on a core started read-only
    /// (`StartMode::ReadOnly`): reads load state without repair or
    /// recovery, and every write path refuses with this error
    /// instead of touching the home a primary daemon owns.
    ReadOnly(String),

    AgentNotFound(String),

    /// The agent exists but is archived (soft-deleted): prompts,
    /// turns, provider switches, and schedule targets refuse
    /// instead of resurrecting it. Wire code `agent_archived`.
    AgentArchived(String),

    AgentAlreadyExists(String),

    /// The agent's record file exists but cannot be parsed (or
    /// exceeds the state-file cap). Distinct from
    /// [`AgentsError::AgentNotFound`]: the record is present and
    /// possibly recoverable by hand, so saves refuse instead of
    /// treating it as deleted and overwriting or tombstoning it.
    AgentRecordCorrupt {
        id: String,
        path: String,
        reason: String,
    },

    WorkspaceNotFound(String),

    ProjectNotFound(String),

    /// Native worktree creation named a base/existing branch
    /// (or ref) the repository does not have. Wire code
    /// `unknown_branch`; a not-found outcome, so CLI exit 3
    /// like every other `*_not_found`, on local, daemon-RPC,
    /// and MCP surfaces alike. Previously a pseudo-code
    /// prefix inside `Other`, which each surface flattened
    /// differently (generic `error`/fallback code, exit 1).
    UnknownBranch(String),

    /// Native worktree creation tried to check out a branch
    /// another worktree already has checked out (or that
    /// already exists, per git's refusal in `message`). Wire
    /// code `branch_already_checked_out`; a conflict, so CLI
    /// exit 1 like `agent_already_exists` /
    /// `message_id_conflict`, not a usage error.
    BranchAlreadyCheckedOut {
        branch: String,
        message: String,
    },

    /// No catalog label with this (normalized, case-insensitive)
    /// name. Wire code `workspace_label_not_found`.
    WorkspaceLabelNotFound(String),

    /// A catalog label already owns this case-insensitive name;
    /// rename onto an existing name is refused, never merged.
    /// Wire code `workspace_label_already_exists`.
    WorkspaceLabelAlreadyExists(String),

    /// Empty label name or a colour outside the ten identity
    /// colours. Wire code `workspace_label_invalid`.
    WorkspaceLabelInvalid(String),

    /// A compound label commit could not be determined or rolled
    /// back; the workspace registry is frozen for writes until a
    /// restart performs recovery (docs/data-model.md). Wire code
    /// `workspace_label_storage_uncertain`.
    WorkspaceLabelStorageUncertain,

    ScheduleNotFound(String),

    /// No connected-host registration with this id. Wire code
    /// `host_not_found` (CLI exit 3, local and daemon-routed).
    HostNotFound(String),

    /// No plugin with this id is configured/registered. Wire
    /// code `plugin_not_found` (CLI exit 3, local and
    /// daemon-routed, like every other not-found).
    PluginNotFound(String),

    /// A command naming a plugin while `pluginsEnabled` is
    /// false (or that plugin's entry is disabled). Wire code
    /// `plugins_disabled` (CLI exit 2, local and daemon-routed
    /// alike); listing plugins is not an error — it is empty.
    PluginsDisabled,

    InvalidTransition {
        from: String,
        to: String,
    },

    InvalidConfig(String),

    Provider {
        provider: String,
        message: String,
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },

    ProviderUnavailable(String),

    /// The persisted session handle definitively no longer
    /// resumes (gone/empty/wrong-provider handle, or the
    /// provider does not support loading it). This is the ONLY
    /// resume failure `ensure_session` may fall back from to a
    /// fresh session: auth/config/transport errors propagate,
    /// so a broken credential or config is never masked by
    /// silently starting over with no history.
    StaleSessionHandle {
        provider: String,
        message: String,
    },

    PermissionDenied(String),

    PermissionRequestNotFound(String),

    QueueFull {
        agent_id: String,
        max: usize,
    },

    DuplicateMessage(String),

    /// Aggregate serialized queue bytes would pass the admission
    /// cap (see `tasks::MAX_QUEUE_BYTES`). Wire code
    /// `resource_limit`.
    QueueBytesExceeded {
        max_bytes: usize,
    },

    /// An admission cap refused a creation (agent count,
    /// per-parent children, spawn depth, schedule count).
    /// The message names the limit and the remedy. Wire code
    /// `resource_limit`, like [`AgentsError::QueueBytesExceeded`].
    ResourceLimit(String),

    /// No queued message with this id for the agent (already
    /// dispatched, withdrawn, or never admitted). Wire code
    /// `queue_message_not_found`.
    QueuedMessageNotFound {
        agent_id: String,
        message_id: String,
    },

    /// The queued message is being dispatched to the provider, so
    /// withdraw/promote refuse it (docs/agent-lifecycle.md: a
    /// dispatching row takes no command). Wire code
    /// `queue_message_dispatching`.
    QueuedMessageDispatching {
        agent_id: String,
        message_id: String,
    },

    /// A client `messageId` was reused with a different request
    /// (the stored receipt hash does not match). Wire code
    /// `message_id_conflict`.
    MessageIdConflict {
        message_id: String,
    },

    /// A previous process claimed this `messageId` and died while
    /// dispatching, so the prompt may or may not have reached the
    /// provider. Wire code `agent_request_outcome_unknown`; the
    /// caller must inspect the agent and choose a new id rather
    /// than resubmitting blindly.
    RequestOutcomeUnknown {
        message_id: String,
    },

    Timeout {
        operation: String,
        waited_ms: u64,
    },

    TurnStartCanceled,

    /// A workspace archive aborted at a checkpoint because an
    /// undo arrived in its lane (docs/agent-lifecycle.md).
    /// Wire code `canceled`.
    WorkspaceArchiveCanceled,

    RewindNotApplied,

    /// The agent's provider cannot rewind its conversation
    /// (`supportsRewindConversation` is not `true`): the core
    /// refuses rather than retiring rows the provider still holds.
    RewindUnsupported {
        provider: String,
    },

    /// The agent's provider has no native current-context fork;
    /// handoff-seed fork is an owner design decision, so the core
    /// refuses rather than faking continuity. Wire code
    /// `fork_unsupported`.
    ForkUnsupported {
        provider: String,
    },

    /// The provider session has no background-turn surface:
    /// `start_turn` would drop the prompt, so the trait
    /// default refuses instead of minting a turn id for a
    /// turn that never runs. Turns run through `run`.
    /// Wire code `start_turn_unsupported`.
    StartTurnUnsupported {
        provider: String,
    },

    /// No active timeline row carries the rewind target id.
    RewindMessageNotFound {
        message_id: String,
    },

    /// The target text matches several provider user messages and
    /// the ordinal does not disambiguate them; forking any one
    /// could cut the conversation at the wrong point.
    RewindAmbiguous {
        matches: usize,
    },

    Io(std::io::Error),

    Serde(serde_json::Error),

    Storage(String),

    Other(String),
}

impl std::fmt::Display for AgentsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use AgentsError::*;
        match self {
            NotStarted => write!(f, "core is not started"),
            AlreadyStarted => write!(f, "core is already started"),
            ReadOnly(op) => write!(f, "core is read-only: {} is not allowed", echo(op)),
            AgentNotFound(id) => write!(f, "agent not found: {}", echo(id)),
            AgentArchived(id) => write!(f, "agent {} is archived", echo(id)),
            AgentAlreadyExists(id) => write!(f, "agent already exists: {}", echo(id)),
            AgentRecordCorrupt { id, path, reason } => write!(
                f,
                "agent record corrupt: {} at {}: {}",
                echo(id),
                echo(path),
                message(reason)
            ),
            WorkspaceNotFound(id) => write!(f, "workspace not found: {}", echo(id)),
            ProjectNotFound(id) => write!(f, "project not found: {}", echo(id)),
            UnknownBranch(branch) => write!(f, "unknown branch '{}'", echo(branch)),
            BranchAlreadyCheckedOut {
                branch,
                message: msg,
            } => write!(
                f,
                "branch '{}' is already checked out: {}",
                echo(branch),
                message(msg)
            ),
            WorkspaceLabelNotFound(name) => {
                write!(f, "workspace label not found: {}", echo(name))
            }
            WorkspaceLabelAlreadyExists(name) => {
                write!(f, "workspace label already exists: {}", echo(name))
            }
            WorkspaceLabelInvalid(detail) => {
                write!(f, "invalid workspace label: {}", echo(detail))
            }
            WorkspaceLabelStorageUncertain => write!(
                f,
                "workspace label storage uncertain; registry writes are frozen until restart"
            ),
            ScheduleNotFound(id) => write!(f, "schedule not found: {}", echo(id)),
            HostNotFound(id) => write!(f, "no host registration '{}'", echo(id)),
            PluginNotFound(id) => write!(f, "plugin '{}' not found", echo(id)),
            PluginsDisabled => write!(
                f,
                "plugins are disabled: set pluginsEnabled=true in config.json"
            ),
            InvalidTransition { from, to } => {
                write!(
                    f,
                    "invalid lifecycle transition: {} -> {}",
                    echo(from),
                    echo(to)
                )
            }
            InvalidConfig(msg) => write!(f, "invalid agent config: {}", message(msg)),
            Provider {
                provider,
                message: msg,
                ..
            } => write!(f, "provider error ({}): {}", echo(provider), message(msg)),
            ProviderUnavailable(msg) => write!(f, "provider unavailable: {}", message(msg)),
            StaleSessionHandle {
                provider,
                message: msg,
            } => write!(
                f,
                "stale session handle ({}): {}",
                echo(provider),
                message(msg)
            ),
            PermissionDenied(msg) => write!(f, "permission denied: {}", message(msg)),
            PermissionRequestNotFound(id) => {
                write!(f, "permission request not found: {}", echo(id))
            }
            QueueFull { agent_id, max } => write!(
                f,
                "message queue is full (max {max} messages) for agent {}",
                echo(agent_id)
            ),
            DuplicateMessage(id) => write!(f, "duplicate message id: {}", echo(id)),
            QueueBytesExceeded { max_bytes } => write!(
                f,
                "message queue byte limit reached (max {max_bytes} serialized bytes)"
            ),
            ResourceLimit(msg) => write!(f, "{}", message(msg)),
            QueuedMessageNotFound {
                agent_id,
                message_id,
            } => write!(
                f,
                "no queued message '{}' for agent {}",
                echo(message_id),
                echo(agent_id)
            ),
            QueuedMessageDispatching {
                agent_id,
                message_id,
            } => write!(
                f,
                "queued message '{}' for agent {} is dispatching",
                echo(message_id),
                echo(agent_id)
            ),
            MessageIdConflict { message_id } => write!(
                f,
                "messageId '{}' was already used with a different request",
                echo(message_id)
            ),
            RequestOutcomeUnknown { message_id } => write!(
                f,
                "outcome of messageId '{}' is unknown (dispatch interrupted by restart)",
                echo(message_id)
            ),
            Timeout {
                operation,
                waited_ms,
            } => write!(
                f,
                "operation timed out: {} after {waited_ms}ms",
                echo(operation)
            ),
            TurnStartCanceled => write!(f, "turn was canceled before starting"),
            WorkspaceArchiveCanceled => write!(f, "workspace archive canceled by undo"),
            RewindNotApplied => write!(f, "rewind was not applied: conversation unchanged"),
            RewindUnsupported { provider } => write!(
                f,
                "provider '{}' does not support conversation rewind",
                echo(provider)
            ),
            ForkUnsupported { provider } => {
                write!(
                    f,
                    "provider '{}' does not support native fork",
                    echo(provider)
                )
            }
            StartTurnUnsupported { provider } => write!(
                f,
                "provider '{}' does not support start_turn; run the turn through run",
                echo(provider)
            ),
            RewindMessageNotFound { message_id } => {
                write!(f, "rewind target message not found: {}", echo(message_id))
            }
            RewindAmbiguous { matches } => write!(
                f,
                "rewind target is ambiguous: {matches} provider user messages match"
            ),
            Io(inner) => write_inner_capped(f, "io error: ", inner),
            Serde(inner) => write_inner_capped(f, "serialization error: ", inner),
            Storage(msg) => write!(f, "storage error: {}", message(msg)),
            Other(msg) => write!(f, "{}", message(msg)),
        }
    }
}

impl std::error::Error for AgentsError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            AgentsError::Provider { source, .. } => source
                .as_ref()
                .map(|source| source.as_ref() as &(dyn std::error::Error + 'static)),
            AgentsError::Io(inner) => Some(inner),
            AgentsError::Serde(inner) => Some(inner),
            _ => None,
        }
    }
}

impl From<std::io::Error> for AgentsError {
    fn from(inner: std::io::Error) -> Self {
        AgentsError::Io(inner)
    }
}

impl From<serde_json::Error> for AgentsError {
    fn from(inner: serde_json::Error) -> Self {
        AgentsError::Serde(inner)
    }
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
            provider: capped_owned(provider.into(), MAX_AGENTS_ERROR_ECHO_BYTES),
            message: capped_owned(message.into(), MAX_AGENTS_ERROR_MESSAGE_BYTES),
            source: None,
        }
    }

    pub fn stale_session_handle(provider: impl Into<String>, message: impl Into<String>) -> Self {
        AgentsError::StaleSessionHandle {
            provider: capped_owned(provider.into(), MAX_AGENTS_ERROR_ECHO_BYTES),
            message: capped_owned(message.into(), MAX_AGENTS_ERROR_MESSAGE_BYTES),
        }
    }

    pub fn is_stale_session_handle(&self) -> bool {
        matches!(self, AgentsError::StaleSessionHandle { .. })
    }

    pub fn storage(message: impl Into<String>) -> Self {
        AgentsError::Storage(capped_owned(message.into(), MAX_AGENTS_ERROR_MESSAGE_BYTES))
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

#[cfg(test)]
mod display_cap_tests {
    use super::AgentsError as E;
    use super::*;

    fn hostile() -> String {
        "x".repeat(100_000)
    }

    #[test]
    fn display_caps_every_hostile_payload() {
        // Every string-bearing variant, hostile payload in
        // every field: rendering stays within the per-field
        // caps plus template text, and the code is the same
        // as the small-payload variant's.
        let h = hostile();
        let cases: Vec<(AgentsError, usize)> = vec![
            (E::ReadOnly(h.clone()), MAX_AGENTS_ERROR_ECHO_BYTES),
            (E::AgentNotFound(h.clone()), MAX_AGENTS_ERROR_ECHO_BYTES),
            (E::AgentArchived(h.clone()), MAX_AGENTS_ERROR_ECHO_BYTES),
            (
                E::AgentAlreadyExists(h.clone()),
                MAX_AGENTS_ERROR_ECHO_BYTES,
            ),
            (
                E::AgentRecordCorrupt {
                    id: h.clone(),
                    path: h.clone(),
                    reason: h.clone(),
                },
                2 * MAX_AGENTS_ERROR_ECHO_BYTES + MAX_AGENTS_ERROR_MESSAGE_BYTES,
            ),
            (E::WorkspaceNotFound(h.clone()), MAX_AGENTS_ERROR_ECHO_BYTES),
            (E::ProjectNotFound(h.clone()), MAX_AGENTS_ERROR_ECHO_BYTES),
            (E::UnknownBranch(h.clone()), MAX_AGENTS_ERROR_ECHO_BYTES),
            (
                E::BranchAlreadyCheckedOut {
                    branch: h.clone(),
                    message: h.clone(),
                },
                MAX_AGENTS_ERROR_ECHO_BYTES + MAX_AGENTS_ERROR_MESSAGE_BYTES,
            ),
            (
                E::WorkspaceLabelNotFound(h.clone()),
                MAX_AGENTS_ERROR_ECHO_BYTES,
            ),
            (
                E::WorkspaceLabelAlreadyExists(h.clone()),
                MAX_AGENTS_ERROR_ECHO_BYTES,
            ),
            (
                E::WorkspaceLabelInvalid(h.clone()),
                MAX_AGENTS_ERROR_ECHO_BYTES,
            ),
            (E::ScheduleNotFound(h.clone()), MAX_AGENTS_ERROR_ECHO_BYTES),
            (E::HostNotFound(h.clone()), MAX_AGENTS_ERROR_ECHO_BYTES),
            (E::PluginNotFound(h.clone()), MAX_AGENTS_ERROR_ECHO_BYTES),
            (
                E::InvalidTransition {
                    from: h.clone(),
                    to: h.clone(),
                },
                2 * MAX_AGENTS_ERROR_ECHO_BYTES,
            ),
            (E::InvalidConfig(h.clone()), MAX_AGENTS_ERROR_MESSAGE_BYTES),
            (
                E::Provider {
                    provider: h.clone(),
                    message: h.clone(),
                    source: None,
                },
                MAX_AGENTS_ERROR_ECHO_BYTES + MAX_AGENTS_ERROR_MESSAGE_BYTES,
            ),
            (
                E::ProviderUnavailable(h.clone()),
                MAX_AGENTS_ERROR_MESSAGE_BYTES,
            ),
            (
                E::StaleSessionHandle {
                    provider: h.clone(),
                    message: h.clone(),
                },
                MAX_AGENTS_ERROR_ECHO_BYTES + MAX_AGENTS_ERROR_MESSAGE_BYTES,
            ),
            (
                E::PermissionDenied(h.clone()),
                MAX_AGENTS_ERROR_MESSAGE_BYTES,
            ),
            (
                E::PermissionRequestNotFound(h.clone()),
                MAX_AGENTS_ERROR_ECHO_BYTES,
            ),
            (
                E::QueueFull {
                    agent_id: h.clone(),
                    max: 7,
                },
                MAX_AGENTS_ERROR_ECHO_BYTES,
            ),
            (E::DuplicateMessage(h.clone()), MAX_AGENTS_ERROR_ECHO_BYTES),
            (E::ResourceLimit(h.clone()), MAX_AGENTS_ERROR_MESSAGE_BYTES),
            (
                E::QueuedMessageNotFound {
                    agent_id: h.clone(),
                    message_id: h.clone(),
                },
                2 * MAX_AGENTS_ERROR_ECHO_BYTES,
            ),
            (
                E::QueuedMessageDispatching {
                    agent_id: h.clone(),
                    message_id: h.clone(),
                },
                2 * MAX_AGENTS_ERROR_ECHO_BYTES,
            ),
            (
                E::MessageIdConflict {
                    message_id: h.clone(),
                },
                MAX_AGENTS_ERROR_ECHO_BYTES,
            ),
            (
                E::RequestOutcomeUnknown {
                    message_id: h.clone(),
                },
                MAX_AGENTS_ERROR_ECHO_BYTES,
            ),
            (
                E::Timeout {
                    operation: h.clone(),
                    waited_ms: 5,
                },
                MAX_AGENTS_ERROR_ECHO_BYTES,
            ),
            (
                E::RewindUnsupported {
                    provider: h.clone(),
                },
                MAX_AGENTS_ERROR_ECHO_BYTES,
            ),
            (
                E::ForkUnsupported {
                    provider: h.clone(),
                },
                MAX_AGENTS_ERROR_ECHO_BYTES,
            ),
            (
                E::StartTurnUnsupported {
                    provider: h.clone(),
                },
                MAX_AGENTS_ERROR_ECHO_BYTES,
            ),
            (
                E::RewindMessageNotFound {
                    message_id: h.clone(),
                },
                MAX_AGENTS_ERROR_ECHO_BYTES,
            ),
            (
                E::Io(std::io::Error::other(h.clone())),
                MAX_AGENTS_ERROR_MESSAGE_BYTES,
            ),
            (E::Storage(h.clone()), MAX_AGENTS_ERROR_MESSAGE_BYTES),
            (E::Other(h), MAX_AGENTS_ERROR_MESSAGE_BYTES),
        ];
        for (error, payload_cap) in cases {
            let rendered = error.to_string();
            // Template text + one marker per field is the
            // only slack over the payload caps.
            assert!(
                rendered.len() <= payload_cap + 128,
                "{} rendered {} bytes over cap {payload_cap}",
                error.wire_code(),
                rendered.len()
            );
            assert!(
                !rendered.contains(&"x".repeat(MAX_AGENTS_ERROR_MESSAGE_BYTES + 1)),
                "{} echoed past the message cap",
                error.wire_code()
            );
            assert!(
                rendered.contains('…'),
                "{} missing marker",
                error.wire_code()
            );
        }
    }

    #[test]
    fn display_cap_preserves_shape_and_below_cap_text() {
        // Below the caps: byte-identical to the historical
        // templates.
        assert_eq!(
            E::AgentNotFound("a1".into()).to_string(),
            "agent not found: a1"
        );
        assert_eq!(
            E::provider("mock", "boom").to_string(),
            "provider error (mock): boom"
        );
        assert_eq!(E::Other("boom".into()).to_string(), "boom");
        assert_eq!(
            E::Io(std::io::Error::other("disk gone")).to_string(),
            "io error: disk gone"
        );
        // Over the caps: prefix/suffix shape survives, the
        // echo keeps exactly cap bytes plus the marker.
        let h = hostile();
        let rendered = E::ReadOnly(h.clone()).to_string();
        assert!(rendered.starts_with("core is read-only: "));
        assert!(rendered.ends_with("… is not allowed"), "{rendered}");
        assert!(rendered.contains(&"x".repeat(MAX_AGENTS_ERROR_ECHO_BYTES)));
        assert!(!rendered.contains(&"x".repeat(MAX_AGENTS_ERROR_ECHO_BYTES + 1)));
        let rendered = E::UnknownBranch(h.clone()).to_string();
        assert!(rendered.starts_with("unknown branch '"));
        assert!(rendered.ends_with("…'"), "{rendered}");
        let rendered = E::Other(h).to_string();
        assert_eq!(
            rendered.len(),
            MAX_AGENTS_ERROR_MESSAGE_BYTES + '…'.len_utf8()
        );
        assert!(rendered.ends_with('…'));
    }

    #[test]
    fn display_cap_cuts_on_char_boundary() {
        // 2-byte chars: the echo keeps 1024 whole chars
        // (2048 bytes), never a split codepoint.
        let rendered = E::AgentNotFound("é".repeat(100_000)).to_string();
        assert!(rendered.contains(&"é".repeat(MAX_AGENTS_ERROR_ECHO_BYTES / 2)));
        assert!(!rendered.contains(&"é".repeat(MAX_AGENTS_ERROR_ECHO_BYTES / 2 + 1)));
        assert!(rendered.len() <= MAX_AGENTS_ERROR_ECHO_BYTES + 64);
    }

    #[test]
    fn constructors_retain_only_capped_payloads() {
        let h = hostile();
        match E::provider(h.clone(), h.clone()) {
            E::Provider {
                provider, message, ..
            } => {
                assert!(provider.len() <= MAX_AGENTS_ERROR_ECHO_BYTES + '…'.len_utf8());
                assert!(message.len() <= MAX_AGENTS_ERROR_MESSAGE_BYTES + '…'.len_utf8());
                assert!(provider.ends_with('…') && message.ends_with('…'));
            }
            other => panic!("expected Provider, got {other:?}"),
        }
        match E::stale_session_handle(h.clone(), h.clone()) {
            E::StaleSessionHandle { provider, message } => {
                assert!(provider.len() <= MAX_AGENTS_ERROR_ECHO_BYTES + '…'.len_utf8());
                assert!(message.len() <= MAX_AGENTS_ERROR_MESSAGE_BYTES + '…'.len_utf8());
            }
            other => panic!("expected StaleSessionHandle, got {other:?}"),
        }
        match E::storage(h) {
            E::Storage(message) => {
                assert!(message.len() <= MAX_AGENTS_ERROR_MESSAGE_BYTES + '…'.len_utf8());
            }
            other => panic!("expected Storage, got {other:?}"),
        }
        // Below-cap constructor payloads are retained whole.
        match E::provider("mock", "boom") {
            E::Provider {
                provider, message, ..
            } => assert_eq!((provider.as_str(), message.as_str()), ("mock", "boom")),
            other => panic!("expected Provider, got {other:?}"),
        }
    }

    #[test]
    fn source_chain_is_preserved() {
        use std::error::Error as _;
        let provider = E::Provider {
            provider: "mock".into(),
            message: "boom".into(),
            source: Some(Box::new(std::io::Error::other("root cause"))),
        };
        assert_eq!(
            provider.source().map(|s| s.to_string()).as_deref(),
            Some("root cause")
        );
        assert!(E::provider("mock", "boom").source().is_none());
        assert!(E::Io(std::io::Error::other("io")).source().is_some());
        let serde = E::Serde(serde_json::from_str::<serde_json::Value>("x").unwrap_err());
        assert!(serde.source().is_some());
        assert!(E::Other("boom".into()).source().is_none());
        // From conversions keep their variants.
        assert!(matches!(
            AgentsError::from(std::io::Error::other("io")),
            E::Io(_)
        ));
    }
}
