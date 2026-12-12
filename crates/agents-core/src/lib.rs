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
pub mod config;
pub mod error;
pub mod events;
pub mod file_observer;
pub mod forge;
pub mod forge_gitea;
pub mod forge_github;
pub mod forge_gitlab;
pub mod hosts;
pub mod ids;
pub mod line_reader;
pub mod orchestrator;
pub mod plugins;
pub mod provider;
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

pub use agent::{
    AgentMode, AgentRecord, AgentStatus, AttentionReason, PersistenceHandle, RuntimeInfo,
};
pub use config::{
    CoreConfig, CorsSettings, DaemonConfig, PluginSourceConfig, ProviderOverride, SkillsSettings,
};
pub use error::{AgentsError, Result};
pub use events::{CoreEvent, EventBus};
pub use forge::{ForgeAdapterRegistration, ForgeRegistry};
pub use orchestrator::{AgentSnapshot, AgentsCore, AgentsHandle, ProviderRegistry};
pub use plugins::{
    PluginManifest, PluginProcessMessage, PluginProcessRequest, TunnelEvent, TunnelTarget,
};
pub use provider::{
    AgentCapabilityFlags, AgentClient, AgentModelDefinition, AgentPermissionRequest,
    AgentPermissionResponse, AgentProvider, AgentRunResult, AgentSession, AgentSessionConfig,
    AgentStreamEvent, AgentUsage, McpServerConfig, ProviderCatalog,
};
pub use schedule::{Schedule, ScheduleCadence, ScheduleStatus, ScheduleTarget};
pub use skills::{SkillSelection, SkillSyncOptions, SkillSyncResult};
pub use skills_controller::{SkillsController, SkillsSnapshot};
pub use timeline::{TimelineItem, TimelineKind};
pub use workspace::{Project, Workspace, WorkspaceKind};
pub use workspace_git::{workspace_git_status, workspace_ignored_roots, WorkspaceGitStatus};

pub use hosts::{load_or_create_server_id, HostRegistration, HostRegistry, HostTarget, HostView};

/// Environment keys carrying daemon/operator secrets that child
/// processes (providers, plugins, workspace scripts) must not
/// inherit from the daemon's environment. Provider API keys are
/// not listed: those are the provider's own auth. An explicitly
/// configured per-provider/per-plugin env entry still wins — only
/// inheritance is stripped.
pub const SECRET_ENV_KEYS: &[&str] = &[
    "PASEO_PASSWORD",
    "AGENTS_DAEMON_PASSWORD",
    "GH_TOKEN",
    "GITHUB_TOKEN",
];

/// Remove inherited secret keys from an environment map about to
/// be handed to a child process.
pub fn strip_secret_env(env: &mut std::collections::HashMap<String, String>) {
    for key in SECRET_ENV_KEYS {
        env.remove(*key);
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
        ]
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        super::strip_secret_env(&mut env);
        assert!(!env.contains_key("PASEO_PASSWORD"));
        assert!(!env.contains_key("GH_TOKEN"));
        assert_eq!(env["ANTHROPIC_API_KEY"], "keep");
        assert_eq!(env["PATH"], "/bin");
    }
}
