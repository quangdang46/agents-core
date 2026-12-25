//! `agents-core` — headless agent orchestration core.
//!
//! A Rust port of the TypeScript engine in `packages/core` /
//! `packages/server/src/server/agent/` (see `PORTING.md` for the module map).
//! The core orchestrates coding agents — Claude Code, Codex, GitHub
//! Copilot, OpenCode, Pi, Antigravity, Muse Code, and any ACP agent —
//! behind one lifecycle, one event bus, and one persistence layout, with
//! no UI of any kind. UIs are consumers of this crate, never part of it.
//!
//! # Quick start
//!
//! ```no_run
//! use agents_core::{AgentsCore, CoreConfig, AgentSessionConfig};
//!
//! # async fn run() -> agents_core::Result<()> {
//! let core = AgentsCore::new(CoreConfig::new(".agents-core-home"));
//! // The core starts with an empty provider registry. Register the
//! // whole registry built from `agents.providers` in the home's
//! // `config.json` (built-ins plus custom providers, display
//! // metadata, and config diagnostics), the way the CLI, daemon,
//! // and MCP server do. Registering clients one by one with
//! // `register_provider` drops that metadata.
//! let overrides = core.load_daemon_config()?.agents.providers;
//! let registry = agents_providers::registry_with_overrides(&overrides);
//! core.register_provider_registry(registry).await;
//! core.start().await?;
//! let agent = core.agents().create(AgentSessionConfig {
//!     provider: "mock".into(),
//!     cwd: ".".into(),
//!     ..Default::default()
//! }).await?;
//! let result = core.run_agent(&agent.id, "Say hello").await?;
//! println!("{}", result.final_text);
//! core.stop().await?;
//! # Ok(())
//! # }
//! ```

pub mod agent;
pub mod commit_gate;
pub mod config;
pub mod config_store;
pub mod error;
pub mod events;
pub mod file_observer;
pub mod forge;
pub mod forge_gitea;
pub mod forge_github;
pub mod forge_gitlab;
pub mod forge_web;
pub mod hosts;
pub mod ids;
pub mod line_reader;
pub mod orchestrator;
pub use agents_js::parse_budget;
pub mod plugins;
pub mod provider;
pub mod redact;
pub mod registry;
pub mod schedule;
pub mod session;
pub mod skills;
pub mod skills_controller;
#[cfg(feature = "sqlite")]
pub mod store;
pub mod stream_coalescer;
pub mod subprocess;
pub mod tasks;
pub mod timeline;
pub mod tools;
pub mod workspace;
pub mod workspace_git;
pub mod workspace_script;

pub use agent::{
    AgentMode, AgentRecord, AgentStatus, AttentionReason, PersistenceHandle, RuntimeInfo,
};
pub use commit_gate::{AuthorityEpochSnapshot, CommitGate, CommitGuard};
pub use config::{
    near_miss_config_key, parse_listen, provider_override_field_no_consumer,
    provider_override_no_consumer_fields, resolve_catalog_refresh_timeout, resolve_listen,
    AgentsSettings, CoreConfig, CorsSettings, DaemonConfig, DaemonToolGroups, DaemonToolsConfig,
    PluginSourceConfig, ProviderCommand, ProviderModel, ProviderModelDetailed, ProviderOverride,
    ProviderThinkingOption, RelaySettings, SkillsSettings, ToolPolicyConfig,
    MAX_CATALOG_REFRESH_TIMEOUT_MS, PROVIDER_OVERRIDE_KEYS,
};
pub use config_store::{ConfigPatchResult, ConfigView, DaemonConfigStore, MAX_CONFIG_PATCH_BYTES};
pub use error::{
    AgentsError, Result, INVALID_CONFIG_CLI_ALIAS, MAX_AGENTS_ERROR_ECHO_BYTES,
    MAX_AGENTS_ERROR_MESSAGE_BYTES,
};
pub use events::{CoreEvent, EventBus, EventReceiver};
pub use forge::{ForgeAdapterRegistration, ForgeRegistry};
pub use forge_web::ForgeWeb;
pub use orchestrator::{
    agent_record_wire_json, agent_status_wire, agent_wire_json, creation_request_hash,
    prompt_request_hash, provider_config_fingerprint, validate_prompt, AgentSnapshot, AgentsCore,
    AgentsHandle, MessageAdmission, ProviderCatalogEntry, ProviderDiagnostic, ProviderMetadata,
    ProviderRegistry, ProviderSwitchReceipt, QueuePromoteReceipt, QueueSnapshot,
    QueueSnapshotDescriptor, SendMessageReceipt, SendMessageStatus, StartMode, TimelineHeadInfo,
    FORK_JOURNAL_NAMESPACE, MAX_AGENTS, MAX_AGENT_SPAWN_DEPTH, MAX_CHILDREN_PER_PARENT,
    MAX_SCHEDULES, MAX_SCHEDULE_AGENTS_KEPT, PROMPT_RECEIPT_NAMESPACE,
};
pub use plugins::PluginManifest;
pub use provider::{
    agent_event_channel, agent_event_channel_with_limits, bound_permission_field,
    bound_permission_request, bounded_final_text, bounded_persistence_handle,
    parse_permission_response, provider_id_within_cap, push_bounded_final_text,
    retained_len_capped, serialized_len_capped, validate_mcp_servers_for_format,
    validate_provider_options, validate_system_prompt, validate_thinking_option,
    validate_thinking_option_catalog, AgentCapabilityFlags, AgentClient, AgentEventReceiver,
    AgentEventSendError, AgentEventSink, AgentModelDefinition, AgentPermissionRequest,
    AgentPermissionResponse, AgentProvider, AgentRunResult, AgentSession, AgentSessionConfig,
    AgentStreamEvent, AgentUsage, McpServerConfig, McpServerFormat, ProviderCatalog, RewindTarget,
    FINAL_TEXT_TRUNCATION_MARKER, MAX_FINAL_TEXT_BYTES, MAX_PENDING_PERMISSIONS,
    MAX_PROVIDER_ID_BYTES, TURN_EVENT_CHANNEL_CAPACITY, TURN_EVENT_QUEUED_BYTES_BUDGET,
};
pub use redact::{redact_secret_text, redact_secret_values, redacted_json};
pub use schedule::{
    schedule_wire_json, Schedule, ScheduleCadence, ScheduleRun, ScheduleRunStatus, ScheduleStatus,
    ScheduleTarget, ScheduleUpdate, MAX_EVERY_MS, MAX_SCHEDULE_PROMPT_BYTES,
    MAX_SCHEDULE_RECORD_BYTES, MAX_SCHEDULE_RUNS_KEPT,
};
pub use skills::{SkillSelection, SkillSyncOptions, SkillSyncResult};
pub use skills_controller::{SkillsController, SkillsSnapshot};
pub use tasks::{
    ActiveTurnBehavior, ProviderSwitch, ProviderSwitchBehavior, ProviderSwitchSettings,
    QueuedMessage,
};
pub use timeline::{TimelineItem, TimelineKind};
pub use workspace::{
    canonical_workspace_path, workspace_label_colors, workspace_wire_json, Project, Workspace,
    WorkspaceKind, WorkspaceLabel, MAX_WORKSPACE_LABEL_CATALOG_ENTRIES,
    MAX_WORKSPACE_LABEL_EXTRA_RETAINED_BYTES, MAX_WORKSPACE_LABEL_NAME_BYTES,
};
pub use workspace_git::{workspace_git_status, workspace_ignored_roots, WorkspaceGitStatus};
pub use workspace_script::{
    run_workspace_script, WorkspaceScriptResult, WORKSPACE_SCRIPT_OUTPUT_CAP,
    WORKSPACE_SCRIPT_TIMEOUT,
};

pub use hosts::{
    load_or_create_server_id, HostInternalSnapshot, HostRegistration, HostRegistry, HostTarget,
    HostView, HostsFileFingerprint, MAX_HOST_REGISTRATIONS,
};

/// Environment keys carrying daemon/operator secrets that child
/// processes (providers, plugins, workspace scripts) must not
/// inherit from the daemon's environment. Provider API keys are
/// not listed: those are the provider's own auth. An explicitly
/// configured per-provider/per-plugin env entry still wins — only
/// inheritance is stripped.
pub const SECRET_ENV_KEYS: &[&str] = &[
    "PASEO_PASSWORD",
    "AGENTS_CORE_PASSWORD",
    "AGENTS_DAEMON_PASSWORD",
    "GH_TOKEN",
    "GITHUB_TOKEN",
    "GH_ENTERPRISE_TOKEN",
    "GITHUB_ENTERPRISE_TOKEN",
    "GITLAB_TOKEN",
    "OPENCODE_SERVER_PASSWORD",
];

/// Provider API keys: the provider child's own auth, so provider
/// spawns keep them, but non-provider children (workspace
/// scripts, git/forge CLIs, plugin git clone) must not inherit
/// them — a repo script has no business reading the operator's
/// model-provider keys.
pub const PROVIDER_API_KEY_ENV_KEYS: &[&str] = &[
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_AUTH_TOKEN",
    "OPENAI_API_KEY",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "GOOGLE_GENERATIVE_AI_API_KEY",
    "OPENROUTER_API_KEY",
    "XAI_API_KEY",
    "DEEPSEEK_API_KEY",
    "MISTRAL_API_KEY",
    "GROQ_API_KEY",
    "TOGETHER_API_KEY",
    "FIREWORKS_API_KEY",
    "PERPLEXITY_API_KEY",
    "COHERE_API_KEY",
    "HUGGINGFACE_API_KEY",
    "HF_TOKEN",
    "CURSOR_API_KEY",
    "WINDSURF_API_KEY",
    "AIDER_API_KEY",
    "CLAUDE_CODE_OAUTH_TOKEN",
    "CODEX_API_KEY",
    "CODEX_ACCESS_TOKEN",
    "CURSOR_AUTH_TOKEN",
    "COPILOT_GITHUB_TOKEN",
    "PASEO_HUB_API_KEY",
    "AGENTS_CORE_HUB_API_KEY",
];

/// Cap for small JSON state files (hosts, auth store, agent
/// records, plugin settings, finish subscriptions). They are
/// written by this core and stay far below this; a larger file
/// is corrupt or hostile and must not be slurped into memory.
pub const MAX_STATE_FILE_BYTES: u64 = 4 * 1024 * 1024;

/// Cap for manifest files read from workspace/plugin directories
/// (`package.json`, plugin manifest): untrusted input, small by
/// nature.
pub const MAX_MANIFEST_BYTES: u64 = 1024 * 1024;

/// Open a regular file without ever blocking on a FIFO/device
/// (`agents_fs::regular_file`): `O_NONBLOCK` makes the open
/// itself return immediately, then `fstat` rejects anything
/// that is not a regular file (a symlink to a regular file
/// still works; a symlink to a FIFO is refused fast instead of
/// hanging the caller forever).
pub use agents_fs::regular_file::open_regular_file;

/// `read_to_string` with a hard cap enforced before allocation
/// grows past it: reads at most `cap + 1` bytes and errors
/// `InvalidData` when the file is larger.
pub fn read_to_string_capped(path: &std::path::Path, cap: u64) -> std::io::Result<String> {
    use std::io::Read;
    let file = open_regular_file(path)?;
    let mut bytes = Vec::new();
    file.take(cap + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > cap {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("{} exceeds {cap} byte limit", path.display()),
        ));
    }
    String::from_utf8(bytes).map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
}

/// Remove inherited secret keys from an environment map about to
/// be handed to a child process.
pub fn is_secret_env_key(key: &str) -> bool {
    let upper = key.to_ascii_uppercase();
    if SECRET_ENV_KEYS.contains(&upper.as_str()) {
        return true;
    }
    if matches!(
        upper.as_str(),
        "TOKEN"
            | "SECRET"
            | "PASSWORD"
            | "PASSWD"
            | "API_KEY"
            | "APIKEY"
            | "KEY"
            | "AUTH"
            | "COOKIE"
            | "DSN"
            | "CREDENTIAL"
            | "CREDENTIALS"
            | "PRIVATE_KEY"
            | "SSH_AUTH_SOCK"
            | "GPG_AGENT_INFO"
            | "GOOGLE_APPLICATION_CREDENTIALS"
            | "DATABASE_URL"
            | "REDIS_URL"
            | "MONGODB_URI"
            | "AMQP_URL"
    ) || upper.starts_with("AWS_")
        || upper.starts_with("AZURE_")
    {
        return true;
    }
    [
        "_TOKEN",
        "_SECRET",
        "_PASSWORD",
        "_PASSWD",
        "_API_KEY",
        "_PRIVATE_KEY",
        "_CREDENTIAL",
        "_CREDENTIALS",
        "_KEY",
        "_AUTH",
        "_COOKIE",
        "_DSN",
    ]
    .iter()
    .any(|suffix| upper.ends_with(suffix))
}

pub fn strip_secret_env(env: &mut std::collections::HashMap<String, String>) {
    // Provider API keys stay: this map feeds provider spawns;
    // non-provider runners strip PROVIDER_API_KEY_ENV_KEYS too.
    env.retain(|key, _| {
        !is_secret_env_key(key) || PROVIDER_API_KEY_ENV_KEYS.contains(&key.as_str())
    });
}

#[cfg(test)]
mod capped_read_tests {
    #[test]
    fn capped_read_enforces_limit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f.txt");
        std::fs::write(&path, "12345").unwrap();
        assert_eq!(super::read_to_string_capped(&path, 5).unwrap(), "12345");
        assert!(super::read_to_string_capped(&path, 4).is_err());
        assert!(super::read_to_string_capped(&dir.path().join("nope"), 4).is_err());
    }
}

#[cfg(test)]
mod secret_env_tests {
    #[test]
    fn strip_secret_env_removes_only_secrets() {
        let mut env: std::collections::HashMap<String, String> = [
            ("PASEO_PASSWORD", "x"),
            ("GH_TOKEN", "y"),
            ("ANTHROPIC_API_KEY", "keep"),
            ("PATH", "/bin"),
            ("AWS_SECRET_ACCESS_KEY", "a"),
            ("NPM_TOKEN", "b"),
            ("DATABASE_URL", "c"),
            ("SSH_AUTH_SOCK", "d"),
            ("custom_api_key", "e"),
        ]
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        super::strip_secret_env(&mut env);
        assert!(!env.contains_key("PASEO_PASSWORD"));
        assert!(!env.contains_key("GH_TOKEN"));
        assert_eq!(env["ANTHROPIC_API_KEY"], "keep");
        for key in [
            "TOKEN",
            "SECRET",
            "KEY",
            "AUTH",
            "COOKIE",
            "DSN",
            "MY_KEY",
            "MY_AUTH",
            "SESSION_COOKIE",
            "DB_DSN",
        ] {
            assert!(super::is_secret_env_key(key), "{key}");
        }
        assert!(!super::is_secret_env_key("MONKEY"));
        assert!(!super::is_secret_env_key("PATH"));
        assert_eq!(env["PATH"], "/bin");
    }
}

#[cfg(all(test, unix))]
mod regular_file_tests {
    #[test]
    fn fifo_and_symlink_to_fifo_refused_fast_regular_ok() {
        let dir = std::env::temp_dir().join(format!("agents-fifo-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let fifo = dir.join("pipe");
        let c_path = std::ffi::CString::new(fifo.to_string_lossy().as_bytes()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0);
        // Would block forever on a plain File::open.
        assert!(super::read_to_string_capped(&fifo, 1024).is_err());
        let link = dir.join("link");
        std::os::unix::fs::symlink(&fifo, &link).unwrap();
        assert!(super::open_regular_file(&link).is_err());
        let regular = dir.join("config.json");
        std::fs::write(&regular, "{}").unwrap();
        assert_eq!(super::read_to_string_capped(&regular, 1024).unwrap(), "{}");
        let reg_link = dir.join("reg-link");
        std::os::unix::fs::symlink(&regular, &reg_link).unwrap();
        assert_eq!(super::read_to_string_capped(&reg_link, 1024).unwrap(), "{}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
