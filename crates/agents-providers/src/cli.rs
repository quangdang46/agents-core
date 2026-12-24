//! CLI-based providers (Claude Code, Codex, OpenCode, Pi, Copilot,
//! Antigravity, Muse Code).
//!
//! Port of the provider adapters in
//! `packages/server/src/server/agent/providers/` at the launch-config
//! level: each provider is a `ProviderSpec` (binary, one-shot command,
//! session-file location, modes, models). The TS adapters speak rich
//! interactive protocols (Claude Agent SDK, Codex AppServer over JSON-RPC,
//! ACP); the Rust v1 adapters run the provider CLIs in one-shot mode and
//! stream their output, which covers `run` end to end. Interactive resume,
//! AppServer/ACP sessions, and provider-native subagents are follow-ups
//! (see `PORTING.md`).
//!
//! One-shot commands used (only where the CLI is known to offer them):
//! * Claude Code: `claude --print <prompt>` (reads the prompt from argv;
//!   `--output-format stream-json` when the caller wants JSON lines).
//!   The `claude` spec runs through `claude.rs`: stream-json parsing for
//!   streaming text + tool calls, and `--resume <session-id>` for
//!   interactive resume (see that module for the protocol notes).
//! * Codex: `codex exec <prompt>`.
//! * OpenCode: `opencode run <prompt>`.
//! * Pi / Copilot / Antigravity / Muse: no stable one-shot command is
//!   modelled yet — those adapters report availability + catalog only, and
//!   `run` returns a clear `ProviderUnavailable` error. Adding their
//!   one-shot commands is a small, well-isolated follow-up. Copilot and
//!   Antigravity are served over ACP instead (see `acp.rs`); Pi speaks
//!   its own JSONL RPC (see `pi.rs`); Muse speaks MSP (see `msp.rs`).

use crate::process::{find_binary, launch_env, run_one_shot};
use agents_core::provider::{
    AgentCapabilityFlags, AgentClient, AgentEventSink, AgentModelDefinition,
    AgentPermissionRequest, AgentPermissionResponse, AgentRunResult, AgentSession,
    AgentSessionConfig, AgentStreamEvent, ProviderCatalog,
};
use agents_core::{AgentMode, AgentsError, PersistenceHandle, Result, RuntimeInfo};
use async_trait::async_trait;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

/// Static launch spec for one CLI provider.
#[derive(Debug, Clone)]
pub struct ProviderSpec {
    pub id: std::borrow::Cow<'static, str>,
    /// Underlying built-in this spec behaves as (custom providers
    /// extending claude/codex/opencode keep the base behaviour
    /// under their own id).
    pub base_id: &'static str,
    /// Extra argv from a custom-provider override.
    pub extra_args: Vec<String>,
    pub label: std::borrow::Cow<'static, str>,
    /// Binary name on PATH.
    pub binary: std::borrow::Cow<'static, str>,
    /// One-shot argv (without the prompt).
    /// `None` means no one-shot mode is modelled yet.
    pub one_shot_args: Option<Vec<&'static str>>,
    /// Prompt travels on stdin instead of argv (argv is visible
    /// in `ps`, a dash-leading prompt can parse as a flag, and
    /// ARG_MAX caps prompt size). Claude `--print` and Codex
    /// `exec` read the prompt from stdin when none is given;
    /// OpenCode `run` requires the positional, so it stays argv.
    pub prompt_via_stdin: bool,
    /// Where the provider keeps session files (for import/resume).
    pub session_dir: Option<&'static str>,
    pub modes: Vec<AgentMode>,
    pub models: Vec<AgentModelDefinition>,
    /// `models` came from explicit user config
    /// (`agents.providers.<id>.models`, registry) rather
    /// than the static built-in list / settings discovery:
    /// only then is the catalog complete
    /// (`incomplete: false`). `additionalModels` over a
    /// static base does not set this.
    pub models_configured: bool,
    /// Extra env the provider needs (e.g. `TERM`).
    pub env: HashMap<String, String>,
    /// `envPassThrough` names declared for this provider
    /// (registry), whether or not a value resolved into `env`:
    /// the OpenCode serve warning distinguishes
    /// declared-but-unset from never-declared.
    pub env_pass_through: Vec<String>,
    /// `options.rpcTimeoutMs` override for control-plane RPCs
    /// (Pi/OMP, docs/custom-providers.md); None = driver default.
    pub rpc_timeout_ms: Option<u64>,
}

fn mode(id: &str, label: &str, is_unattended: Option<bool>) -> AgentMode {
    crate::common::mode(id, label, is_unattended)
}

fn model(provider: &str, id: &str, label: &str) -> AgentModelDefinition {
    crate::common::model(provider, id, label)
}

/// All built-in CLI provider specs.
pub fn builtin_specs() -> Vec<ProviderSpec> {
    vec![
        ProviderSpec {
            id: std::borrow::Cow::Borrowed("claude"),
            base_id: "claude",
            extra_args: Vec::new(),
            label: std::borrow::Cow::Borrowed("Claude Code"),
            binary: std::borrow::Cow::Borrowed("claude"),
            one_shot_args: Some(vec!["--print"]),
            prompt_via_stdin: true,
            session_dir: Some("~/.claude/projects"),
            modes: vec![
                mode("default", "Default", Some(false)),
                mode("plan", "Plan", Some(false)),
                mode("acceptEdits", "Accept edits", Some(false)),
                mode("bypassPermissions", "Bypass permissions", Some(true)),
            ],
            models: vec![model("claude", "claude-opus-4-6", "Claude Opus 4.6")],
            env: HashMap::new(),
            env_pass_through: Vec::new(),
            rpc_timeout_ms: None,
            models_configured: false,
        },
        ProviderSpec {
            id: std::borrow::Cow::Borrowed("codex"),
            base_id: "codex",
            extra_args: Vec::new(),
            label: std::borrow::Cow::Borrowed("Codex"),
            binary: std::borrow::Cow::Borrowed("codex"),
            one_shot_args: Some(vec!["exec"]),
            prompt_via_stdin: true,
            session_dir: Some("~/.codex/sessions"),
            modes: vec![
                mode("auto", "Auto", Some(false)),
                mode("plan", "Plan", Some(false)),
                mode("full-access", "Full access", Some(true)),
            ],
            models: vec![model("codex", "gpt-5", "GPT-5")],
            env: HashMap::new(),
            env_pass_through: Vec::new(),
            rpc_timeout_ms: None,
            models_configured: false,
        },
        ProviderSpec {
            id: std::borrow::Cow::Borrowed("opencode"),
            base_id: "opencode",
            extra_args: Vec::new(),
            label: std::borrow::Cow::Borrowed("OpenCode"),
            binary: std::borrow::Cow::Borrowed("opencode"),
            one_shot_args: Some(vec!["run"]),
            prompt_via_stdin: false,
            session_dir: None,
            modes: vec![
                mode("build", "Build", Some(false)),
                mode("plan", "Plan", Some(false)),
                mode("full-access", "Full access", Some(true)),
            ],
            models: vec![],
            env: HashMap::new(),
            env_pass_through: Vec::new(),
            rpc_timeout_ms: None,
            models_configured: false,
        },
        ProviderSpec {
            id: std::borrow::Cow::Borrowed("pi"),
            base_id: "pi",
            extra_args: Vec::new(),
            label: std::borrow::Cow::Borrowed("Pi"),
            binary: std::borrow::Cow::Borrowed("pi"),
            one_shot_args: None,
            prompt_via_stdin: false,
            session_dir: Some("~/.pi/agent/sessions"),
            modes: vec![mode("default", "Default", Some(false))],
            models: vec![],
            env: HashMap::new(),
            env_pass_through: Vec::new(),
            rpc_timeout_ms: None,
            models_configured: false,
        },
        // Copilot/Antigravity run over ACP and Muse is
        // catalog-only (MSP library-only): their mode
        // unattended semantics are unknown, so `None` below,
        // never a guessed attended `false`.
        ProviderSpec {
            id: std::borrow::Cow::Borrowed("copilot"),
            base_id: "copilot",
            extra_args: Vec::new(),
            label: std::borrow::Cow::Borrowed("GitHub Copilot"),
            binary: std::borrow::Cow::Borrowed("copilot"),
            one_shot_args: None,
            prompt_via_stdin: false,
            session_dir: None,
            modes: vec![mode("default", "Default", None), mode("plan", "Plan", None)],
            models: vec![],
            env: HashMap::new(),
            env_pass_through: Vec::new(),
            rpc_timeout_ms: None,
            models_configured: false,
        },
        ProviderSpec {
            id: std::borrow::Cow::Borrowed("antigravity"),
            base_id: "antigravity",
            extra_args: Vec::new(),
            label: std::borrow::Cow::Borrowed("Antigravity"),
            binary: std::borrow::Cow::Borrowed("antigravity"),
            one_shot_args: None,
            prompt_via_stdin: false,
            session_dir: None,
            modes: vec![mode("default", "Default", None)],
            models: vec![],
            env: HashMap::new(),
            env_pass_through: Vec::new(),
            rpc_timeout_ms: None,
            models_configured: false,
        },
        ProviderSpec {
            id: std::borrow::Cow::Borrowed("muse"),
            base_id: "muse",
            extra_args: Vec::new(),
            label: std::borrow::Cow::Borrowed("Muse Code"),
            binary: std::borrow::Cow::Borrowed("muse"),
            one_shot_args: None,
            prompt_via_stdin: false,
            session_dir: None,
            modes: vec![mode("default", "Default", None)],
            models: vec![],
            env: HashMap::new(),
            env_pass_through: Vec::new(),
            rpc_timeout_ms: None,
            models_configured: false,
        },
    ]
}

/// The built-in mode spec for one base id (empty for an
/// unknown base). Drivers built without a spec (test
/// constructors, `from_spec` with an empty mode list) fill
/// their modes from here so mode validation and the catalog
/// always run against the base driver's real mode set,
/// never an empty list that would pass or reject blindly.
pub(crate) fn builtin_modes(base_id: &str) -> Vec<AgentMode> {
    builtin_specs()
        .into_iter()
        .find(|spec| spec.base_id == base_id)
        .map(|spec| spec.modes)
        .unwrap_or_default()
}

/// A CLI provider client built from a `ProviderSpec`.
pub struct CliProviderClient {
    spec: ProviderSpec,
    capabilities: AgentCapabilityFlags,
    /// Resolved at construction; re-resolved while missing
    /// (installed since; bare-name misses negative-cached
    /// briefly) at is_available/create/resume.
    binary_path: crate::common::BinarySlot,
}

/// Single capability constructor from the spec: client and
/// session advertise the same flags.
fn cli_capabilities(spec: &ProviderSpec) -> AgentCapabilityFlags {
    // Catalog-only specs (muse; the copilot/antigravity
    // one-shot fallbacks ACP supersedes) cannot run a turn,
    // so they must not claim streaming/MCP/tool support on
    // the provider.list wire.
    let runnable = spec.base_id == "claude" || spec.one_shot_args.is_some();
    AgentCapabilityFlags {
        supports_streaming: runnable,
        // Only the Claude one-shot argv delivers mcpServers
        // (--mcp-config); codex exec / opencode run have no
        // MCP surface wired in this fallback, so they must
        // not claim it (the registered interactive drivers
        // are separate clients).
        supports_mcp_servers: spec.base_id == "claude",
        supports_tool_invocations: runnable,
        supports_session_persistence: matches!(spec.base_id, "claude" | "codex" | "opencode"),
        supports_dynamic_modes: spec.one_shot_args.is_some() && !spec.modes.is_empty(),
        supports_reasoning_stream: spec.base_id == "claude",
        // Only the Claude one-shot argv has a proven prompt
        // surface (--append-system-prompt). Codex exec and
        // OpenCode run have none wired in-tree (OpenCode
        // support is the serve driver's prompt body, not
        // this fallback): reject instead of dropping.
        supports_system_prompt: Some(spec.base_id == "claude"),
        // One-shot thinking: Claude `--effort` argv and
        // Codex `-c model_reasoning_effort=...` are proven
        // shapes; OpenCode `--variant` is a proven
        // providerOptions field but not a proven
        // thinkingOptionId mapping (serve driver rejects
        // likewise), and other bases have no shape wired.
        supports_thinking_option: Some(matches!(spec.base_id, "claude" | "codex")),
        // One-shot providerOptions: Claude/Codex argv carries
        // their full known set; OpenCode `run` argv carries
        // only agent/variant/title, so `system`/`tools` reject
        // key-specific in validate_cli_provider_options (they
        // apply only on the serve driver). Other bases consume
        // nothing and reject any non-null value.
        supports_provider_options: Some(matches!(spec.base_id, "claude" | "codex" | "opencode")),
        // One-shot CLIs (Claude included) have no wired
        // conversation rewind.
        supports_rewind_conversation: Some(false),
        supports_fork_current: Some(false),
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

impl CliProviderClient {
    pub fn new(mut spec: ProviderSpec) -> Self {
        if spec.modes.is_empty() {
            spec.modes = builtin_modes(spec.base_id);
        }
        let binary_path = crate::common::BinarySlot::new(find_binary(&spec.binary), &spec.binary);
        let capabilities = cli_capabilities(&spec);
        CliProviderClient {
            spec,
            capabilities,
            binary_path,
        }
    }

    pub fn spec(&self) -> &ProviderSpec {
        &self.spec
    }

    pub fn binary_path(&self) -> Option<PathBuf> {
        crate::common::resolve_binary(&self.binary_path, &self.spec.binary)
    }
}

#[async_trait]
impl AgentClient for CliProviderClient {
    fn provider(&self) -> &str {
        &self.spec.id
    }

    fn capabilities(&self) -> &AgentCapabilityFlags {
        &self.capabilities
    }

    fn validate_provider_options(
        &self,
        options: Option<&std::collections::HashMap<String, serde_json::Value>>,
    ) -> Result<()> {
        // The one-shot fallback owns its base provider's option
        // contract minus what its argv cannot carry (OpenCode
        // `system`/`tools` are serve-only and reject here).
        crate::common::validate_cli_provider_options(self.spec.base_id, &self.spec.id, options)
    }

    fn validate_set_mode(
        &self,
        mode_id: &str,
        options: Option<&std::collections::HashMap<String, serde_json::Value>>,
    ) -> Result<()> {
        // Mirror the registered drivers: the one-shot argv
        // carries the same mode-overriding options
        // (Claude `permissionMode`, Codex
        // `approval_policy`/`sandbox_mode`, OpenCode
        // `agent`), so the same refusal applies here.
        crate::common::validate_set_mode_overrides(
            &self.spec.id,
            self.spec.base_id,
            mode_id,
            options,
        )
    }

    fn validate_mcp_servers(
        &self,
        servers: Option<&HashMap<String, agents_core::provider::McpServerConfig>>,
    ) -> Result<()> {
        // Claude base: --mcp-config carries every field.
        // Every other base delivers no mcpServers in this
        // fallback: reject instead of dropping.
        let format = if self.spec.base_id == "claude" {
            agents_core::provider::McpServerFormat::Claude
        } else {
            agents_core::provider::McpServerFormat::Unsupported
        };
        agents_core::provider::validate_mcp_servers_for_format(&self.spec.id, format, servers)
    }

    fn validate_thinking_option(
        &self,
        thinking_option_id: Option<&str>,
        model: Option<&str>,
        catalog: Option<&ProviderCatalog>,
    ) -> Result<()> {
        agents_core::provider::validate_thinking_option(
            &self.spec.id,
            &self.capabilities,
            thinking_option_id,
        )?;
        if let Some(catalog) = catalog {
            agents_core::provider::validate_thinking_option_catalog(
                &self.spec.id,
                catalog,
                model,
                thinking_option_id,
            )?;
        }
        if self.spec.base_id == "claude" {
            crate::claude::validate_claude_thinking(&self.spec.id, thinking_option_id)?;
        }
        Ok(())
    }

    async fn create_session(&self, config: &AgentSessionConfig) -> Result<Arc<dyn AgentSession>> {
        self.validate_provider_options(config.provider_options.as_ref())?;
        self.validate_system_prompt(config.system_prompt.as_deref())?;
        self.validate_mcp_servers(config.mcp_servers.as_ref())?;
        self.validate_thinking_option(
            config.thinking_option_id.as_deref(),
            config.model.as_deref(),
            Some(&crate::common::models_catalog(&self.spec.models)),
        )?;
        crate::common::validate_mode(&self.spec.id, &self.spec.modes, config.mode_id.as_deref())?;
        crate::common::validate_model_not_blank(&self.spec.id, config.model.as_deref())?;
        let binary = crate::common::resolve_binary(&self.binary_path, &self.spec.binary)
            .ok_or_else(|| {
                AgentsError::ProviderUnavailable(format!(
                    "provider '{}' CLI binary '{}' not found on PATH",
                    self.spec.id, self.spec.binary
                ))
            })?;
        Ok(Arc::new(CliSession::new(
            self.spec.clone(),
            binary,
            config.clone(),
        )))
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
            Some(&crate::common::models_catalog(&self.spec.models)),
        )?;
        crate::common::validate_mode(
            &self.spec.id,
            &self.spec.modes,
            overrides.mode_id.as_deref(),
        )?;
        crate::common::validate_model_not_blank(&self.spec.id, overrides.model.as_deref())?;
        // Foreign/blank handles are stale, not a fresh
        // session silently adopted under another provider's
        // id (or no id): the fallback is the orchestrator's
        // stale-handle path, which records it.
        let session_id = crate::common::resume_handle_id(
            &self.spec.id,
            Some(self.spec.base_id),
            &self.spec.label,
            handle,
            false,
        )?;
        // One-shot CLIs have no interactive resume in v1; a resume degrades
        // to a fresh session carrying the same config (the durable provider
        // history stays in the provider's own session files). Exception:
        // Claude keeps its provider session id from the stream-json run,
        // and `--resume <id>` resumes it in place.
        let binary = crate::common::resolve_binary(&self.binary_path, &self.spec.binary)
            .ok_or_else(|| {
                AgentsError::ProviderUnavailable(format!(
                    "provider '{}' CLI binary '{}' not found on PATH",
                    self.spec.id, self.spec.binary
                ))
            })?;
        let session = CliSession::new(self.spec.clone(), binary, overrides.clone());
        if matches!(self.spec.base_id, "claude" | "codex" | "opencode") {
            session.set_resume_session_id(session_id);
        }
        Ok(Arc::new(session))
    }

    async fn fetch_catalog(&self) -> Result<ProviderCatalog> {
        Ok(ProviderCatalog {
            models: self.spec.models.clone(),
            modes: self.spec.modes.clone(),
            default_mode_id: self.spec.modes.first().map(|m| m.id.clone()),
            // Static/empty lists are partial; only explicit
            // user-configured models are a complete catalog.
            incomplete: Some(!self.spec.models_configured),
        })
    }

    async fn is_available(&self) -> bool {
        crate::common::resolve_binary(&self.binary_path, &self.spec.binary).is_some()
    }

    fn runnable(&self) -> bool {
        // Mirror the `run` gate in `CliSession::run`: the
        // claude base runs stream-json, every other base needs
        // a one-shot argv. No one-shot (muse) is catalog-only.
        self.spec.base_id == "claude" || self.spec.one_shot_args.is_some()
    }
}

/// Extra argv for one-shot providers: the selected model and mode
/// must reach the CLI, otherwise `--model` is silently ignored and
/// the provider config default wins (dogfood 2026-12-13). Codex
/// also needs `--skip-git-repo-check`: workspaces are not always
/// git repos, and `codex exec` refuses to start outside one.
pub fn one_shot_extra_args(
    provider: &str,
    model: Option<&str>,
    mode: &str,
    cwd: &str,
) -> Vec<String> {
    one_shot_extra_args_with_options(provider, model, mode, cwd, None)
}

/// One-shot argv with `providerOptions` (docs/custom-providers.md):
/// Codex `sandbox_mode` overrides the mode `--sandbox` and every
/// other config key rides as `-c key=<toml>` (`fast_mode`
/// converts to `service_tier`, `plan_mode` to
/// `features.plan_mode`); OpenCode `agent` overrides the mode
/// `--agent`, `variant`/`title` map to `--variant`/`--title`
/// (`system`/`tools` have no one-shot argv, apply only on the
/// registered serve driver, and reject at session creation in
/// this fallback). Claude options ride in
/// `claude::print_args_with_options` instead.
pub fn one_shot_extra_args_with_options(
    provider: &str,
    model: Option<&str>,
    mode: &str,
    cwd: &str,
    options: Option<&std::collections::HashMap<String, serde_json::Value>>,
) -> Vec<String> {
    one_shot_extra_args_with_thinking(provider, model, mode, cwd, options, None)
}

/// [`one_shot_extra_args_with_options`] plus the thinking
/// selection: Codex rides `-c model_reasoning_effort=...`
/// when the explicit option is unset (option wins). Claude
/// thinking rides `claude::print_args_with_thinking`
/// instead; OpenCode/other bases reject the selection at
/// session creation, so nothing is mapped here.
pub fn one_shot_extra_args_with_thinking(
    provider: &str,
    model: Option<&str>,
    mode: &str,
    cwd: &str,
    options: Option<&std::collections::HashMap<String, serde_json::Value>>,
    thinking_option_id: Option<&str>,
) -> Vec<String> {
    use crate::common::option_value;
    let mut args = Vec::new();
    match provider {
        "codex" => {
            args.push("--skip-git-repo-check".to_string());
            if let Some(model) = model {
                args.push("--model".to_string());
                args.push(model.to_string());
            }
            if let Some(sandbox) = option_value(options, "sandbox_mode").and_then(|v| v.as_str()) {
                args.extend(["--sandbox".into(), sandbox.to_string()]);
            } else {
                match mode {
                    "plan" => args.extend(["--sandbox".into(), "read-only".into()]),
                    "full-access" => args.extend(["--sandbox".into(), "danger-full-access".into()]),
                    "auto" => args.extend(["--sandbox".into(), "workspace-write".into()]),
                    _ => {}
                }
            }
            // Remaining config keys as `-c key=<toml value>` in
            // sorted key order for deterministic argv.
            let mut overrides: Vec<(String, serde_json::Value)> = Vec::new();
            if let Some(options) = options {
                for key in crate::common::CODEX_OPTION_KEYS {
                    if matches!(
                        *key,
                        "fast_mode" | "plan_mode" | "sandbox_mode" | "service_tier"
                    ) {
                        continue;
                    }
                    if let Some(value) = option_value(Some(options), key) {
                        overrides.push((key.to_string(), value.clone()));
                    }
                }
                if let Some(tier) = crate::codex::codex_service_tier(Some(options)) {
                    overrides.push(("service_tier".to_string(), serde_json::json!(tier)));
                }
                if let Some(plan) = option_value(Some(options), "plan_mode") {
                    overrides.push(("features.plan_mode".to_string(), plan.clone()));
                }
            }
            if option_value(options, "model_reasoning_effort").is_none() {
                if let Some(thinking) = thinking_option_id.filter(|id| !id.trim().is_empty()) {
                    overrides.push((
                        "model_reasoning_effort".to_string(),
                        serde_json::json!(thinking),
                    ));
                }
            }
            overrides.sort_by(|a, b| a.0.cmp(&b.0));
            for (key, value) in overrides {
                let rendered = match &value {
                    serde_json::Value::String(text) => format!("{text:?}"),
                    other => other.to_string(),
                };
                args.extend(["-c".to_string(), format!("{key}={rendered}")]);
            }
        }
        "opencode" => {
            // Without --dir, opencode resolves the project root
            // itself and can write outside the agent cwd in
            // non-git directories (dogfood 2026-12-13).
            args.extend(["--dir".into(), cwd.to_string()]);
            if let Some(model) = model {
                args.push("--model".to_string());
                args.push(model.to_string());
            }
            if let Some(agent) = option_value(options, "agent").and_then(|v| v.as_str()) {
                args.extend(["--agent".into(), agent.to_string()]);
                if mode == "full-access" {
                    args.push("--auto".to_string());
                }
            } else {
                match mode {
                    "plan" => args.extend(["--agent".into(), "plan".into()]),
                    "full-access" => args.push("--auto".to_string()),
                    _ => {}
                }
            }
            if let Some(variant) = option_value(options, "variant").and_then(|v| v.as_str()) {
                args.extend(["--variant".into(), variant.to_string()]);
            }
            if let Some(title) = option_value(options, "title").and_then(|v| v.as_str()) {
                args.extend(["--title".into(), title.to_string()]);
            }
        }
        _ => {}
    }
    args
}

/// `-c` argv for the custom Codex endpoint (OPENAI_BASE_URL in
/// the provider env, docs/custom-providers.md) on the one-shot
/// `codex exec` path: the same `model_provider` /
/// `model_providers."agents-core:<id>"` mapping the AppServer driver
/// puts in thread config. Empty when no endpoint is configured.
pub fn codex_endpoint_args(spec: &ProviderSpec) -> Vec<String> {
    let Some(config) = crate::codex::codex_endpoint_config(&spec.id, &spec.label, &spec.env) else {
        return Vec::new();
    };
    let key = format!("agents-core:{}", spec.id);
    let provider = &config["model_providers"][&key];
    let mut overrides: Vec<(String, serde_json::Value)> = vec![(
        "model_provider".to_string(),
        config["model_provider"].clone(),
    )];
    if let Some(provider) = provider.as_object() {
        for (field, value) in provider {
            overrides.push((format!("model_providers.{key:?}.{field}"), value.clone()));
        }
    }
    overrides.sort_by(|a, b| a.0.cmp(&b.0));
    let mut args = Vec::new();
    for (key, value) in overrides {
        let rendered = match &value {
            serde_json::Value::String(text) => format!("{text:?}"),
            other => other.to_string(),
        };
        args.extend(["-c".to_string(), format!("{key}={rendered}")]);
    }
    args
}

/// One `codex exec --json` output line.
enum CodexLine {
    Thread(String),
    Message(String),
    Ignore,
    Raw,
}

fn parse_codex_json_line(line: &str) -> CodexLine {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(line) else {
        return CodexLine::Raw;
    };
    match value.get("type").and_then(|t| t.as_str()) {
        // Over-cap reads as absent: never retained as the
        // resume id (`exec resume <id>`) or persisted.
        Some("thread.started") => value
            .get("thread_id")
            .and_then(|t| t.as_str())
            .filter(|id| agents_core::provider_id_within_cap(id))
            .map(|id| CodexLine::Thread(id.to_string()))
            .unwrap_or(CodexLine::Ignore),
        Some("item.completed") => {
            let item = value.get("item");
            if item.and_then(|i| i.get("type")).and_then(|t| t.as_str()) == Some("agent_message") {
                item.and_then(|i| i.get("text"))
                    .and_then(|t| t.as_str())
                    .map(|t| CodexLine::Message(t.to_string()))
                    .unwrap_or(CodexLine::Ignore)
            } else {
                CodexLine::Ignore
            }
        }
        Some(_) => CodexLine::Ignore,
        None => CodexLine::Raw,
    }
}

/// One `opencode run --format json` output line: events carry
/// `sessionID`; assistant text arrives as `part.type == "text"`.
enum OpencodeLine {
    Text {
        session: Option<String>,
        text: String,
    },
    Session(String),
    Ignore,
    Raw,
}

fn parse_opencode_json_line(line: &str) -> OpencodeLine {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(line) else {
        return OpencodeLine::Raw;
    };
    let session = value
        .get("sessionID")
        .and_then(|v| v.as_str())
        .filter(|id| agents_core::provider_id_within_cap(id))
        .map(str::to_string);
    let part = value.get("part");
    if part.and_then(|p| p.get("type")).and_then(|t| t.as_str()) == Some("text") {
        if let Some(text) = part.and_then(|p| p.get("text")).and_then(|t| t.as_str()) {
            return OpencodeLine::Text {
                session,
                text: text.to_string(),
            };
        }
    }
    match session {
        Some(id) => OpencodeLine::Session(id),
        None => OpencodeLine::Ignore,
    }
}

/// One CLI session: each turn spawns the provider binary in one-shot mode.
pub struct CliSession {
    spec: ProviderSpec,
    binary: PathBuf,
    config: AgentSessionConfig,
    capabilities: AgentCapabilityFlags,
    cancelled: AtomicBool,
    closed: AtomicBool,
    active: AtomicBool,
    mode: Mutex<String>,
    model: Mutex<Option<String>>,
    thinking_option_id: Mutex<Option<String>>,
    turn_counter: std::sync::atomic::AtomicU64,
    /// Provider session id captured from a previous run (Claude
    /// stream-json `session_id`); passed back as `--resume <id>`.
    session_id: Mutex<Option<String>>,
}

impl CliSession {
    fn new(spec: ProviderSpec, binary: PathBuf, config: AgentSessionConfig) -> Self {
        // Absent mode is the spec's default (first mode:
        // Claude/Pi `default`, Codex `auto`, OpenCode
        // `build`), never a hardcoded `default` the codex/
        // opencode catalogs do not offer while the argv
        // silently runs their real default.
        let mode = config.mode_id.clone().unwrap_or_else(|| {
            spec.modes
                .first()
                .map(|mode| mode.id.clone())
                .unwrap_or_else(|| "default".to_string())
        });
        // No model is the catalog default, like the
        // interactive drivers; a live clear returns to it
        // in the next turn's one-shot argv.
        let model = config
            .model
            .clone()
            .or_else(|| crate::common::default_model(&spec.models));
        let thinking_option_id = config.thinking_option_id.clone();
        let capabilities = cli_capabilities(&spec);
        CliSession {
            spec,
            binary,
            config,
            capabilities,
            cancelled: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            active: AtomicBool::new(false),
            mode: Mutex::new(mode),
            model: Mutex::new(model),
            thinking_option_id: Mutex::new(thinking_option_id),
            turn_counter: std::sync::atomic::AtomicU64::new(0),
            session_id: Mutex::new(None),
        }
    }

    /// Record a provider session id to resume on the next run (Claude).
    pub fn set_resume_session_id(&self, id: String) {
        *self.session_id.lock().unwrap() = Some(id);
    }

    /// Run one Claude turn in stream-json mode: `claude --print
    /// --output-format stream-json [--resume <id>]` with the prompt
    /// on stdin, mapping each
    /// stream-json line to core events (assistant text, tool calls, tool
    /// results). Captures the provider session id for resume.
    async fn run_claude(&self, prompt: &str, events: &AgentEventSink) -> Result<AgentRunResult> {
        // `cancelled` was reset (and `closed` rechecked) by
        // `run` before dispatch; resetting here could clear a
        // close that landed between claim and dispatch.
        let turn_no = self.turn_counter.fetch_add(1, Ordering::SeqCst) + 1;
        let turn_id = crate::unique_turn_id(&self.spec.id, turn_no);
        let _ = events.send(AgentStreamEvent::TurnStarted {
            provider: self.spec.id.to_string(),
            turn_id: Some(turn_id.clone()),
        });
        let resume = self.session_id.lock().unwrap().clone();
        let mut argv = crate::claude::print_args_with_thinking(
            resume.as_deref(),
            self.model.lock().unwrap().as_deref(),
            Some(&self.mode.lock().unwrap().clone()),
            self.config.provider_options.as_ref(),
            self.config.system_prompt.as_deref(),
            self.thinking_option_id.lock().unwrap().as_deref(),
        );
        argv.extend(self.spec.extra_args.iter().cloned());
        // Guard, not a bare path removed after the await:
        // aborting the turn future mid-run must not leak the
        // 0600 MCP config (may carry secrets) until the stale
        // sweep. Drop removes it on every exit path.
        let mut mcp_config_file = None;
        if let Some(servers) = &self.config.mcp_servers {
            if !servers.is_empty() {
                let json = agents_core::provider::mcp_servers_claude_json(servers);
                match crate::process::write_private_config_file(&json) {
                    Ok(path) => {
                        argv.push("--mcp-config".to_string());
                        argv.push(path.to_string_lossy().into_owned());
                        mcp_config_file = Some(crate::process::TempFileGuard::new(path));
                    }
                    Err(e) => {
                        return Err(agents_core::AgentsError::provider(
                            self.spec.id.to_string(),
                            e.to_string(),
                        ));
                    }
                }
            }
        }
        let env = launch_env(&self.spec.env);
        let cwd = Path::new(&self.config.cwd);
        let provider = self.spec.id.to_string();
        let turn_id2 = turn_id.clone();
        let events2 = events.clone();
        let mut mapper = crate::claude::ClaudeLineMapper::new(resume);
        // Malformed flood abort: `run_one_shot` only polls
        // `cancelled`, so the feed closure latches it (plus a
        // distinguishing flag) once the mapper's threshold
        // trips; the child is group-killed instead of the
        // flood being discarded until it chooses to exit.
        let malformed_abort = AtomicBool::new(false);
        let cancelled = &self.cancelled;
        let status = run_one_shot(
            &self.binary,
            &argv,
            cwd,
            &env,
            prompt,
            &self.cancelled,
            |line| {
                for event in mapper.feed(&line, &provider, &turn_id2) {
                    let _ = events2.send(event);
                }
                if mapper.malformed_exceeded() {
                    malformed_abort.store(true, Ordering::SeqCst);
                    cancelled.store(true, Ordering::SeqCst);
                }
            },
        )
        .await;
        if malformed_abort.load(Ordering::SeqCst) {
            // Our latch, not a user interrupt: clear it so
            // the turn settles as the malformed failure below
            // (a close racing this re-latches closed+cancelled
            // itself; the next run resets cancelled anyway).
            self.cancelled.store(false, Ordering::SeqCst);
        }
        drop(mcp_config_file);
        if let Some(captured) = mapper.session_id().map(str::to_string) {
            *self.session_id.lock().unwrap() = Some(captured);
        }
        let final_text = mapper.final_text().to_string();
        let usage = mapper.usage();
        let result_error = mapper
            .malformed_error()
            .or_else(|| mapper.error().map(str::to_string))
            .or_else(|| mapper.permission_blocked_error());
        let session_id = self.session_id.lock().unwrap().clone().unwrap_or_default();
        if self.cancelled.load(Ordering::SeqCst) {
            let _ = events.send(AgentStreamEvent::TurnCanceled {
                provider: self.spec.id.to_string(),
                reason: "cancelled".into(),
                turn_id: Some(turn_id),
            });
            return Ok(AgentRunResult {
                session_id,
                final_text,
                usage,
                timeline_count: 0,
                canceled: true,
                error: None,
                code: None,
            });
        }
        // A terminal result with is_error fails the turn even
        // when the process exits 0.
        let status = match (status, result_error) {
            // Malformed abort surfaced as run_one_shot's
            // "interrupted"; report the real reason.
            (Err(_), Some(error)) if malformed_abort.load(Ordering::SeqCst) => {
                let _ = events.send(AgentStreamEvent::TurnFailed {
                    provider: self.spec.id.to_string(),
                    error: error.clone(),
                    code: None,
                    turn_id: Some(turn_id),
                });
                return Err(AgentsError::provider(&*self.spec.id, error));
            }
            (Ok(status), Some(error)) if status.success() => {
                let _ = events.send(AgentStreamEvent::TurnFailed {
                    provider: self.spec.id.to_string(),
                    error: error.clone(),
                    code: error
                        .starts_with("permission blocked:")
                        .then(|| "permission_blocked".to_string()),
                    turn_id: Some(turn_id),
                });
                return Err(AgentsError::provider(&*self.spec.id, error));
            }
            (status, _) => status,
        };
        match status {
            Ok(status) if status.success() => {
                let _ = events.send(AgentStreamEvent::TurnCompleted {
                    provider: self.spec.id.to_string(),
                    usage: usage.clone(),
                    turn_id: Some(turn_id),
                    metrics: None,
                });
                Ok(AgentRunResult {
                    session_id,
                    final_text,
                    usage,
                    timeline_count: 0,
                    canceled: false,
                    error: None,
                    code: None,
                })
            }
            Ok(status) => {
                let error = format!("provider exited with status {status}");
                let _ = events.send(AgentStreamEvent::TurnFailed {
                    provider: self.spec.id.to_string(),
                    error: error.clone(),
                    code: None,
                    turn_id: Some(turn_id),
                });
                Err(AgentsError::provider(&*self.spec.id, error))
            }
            Err(e) => {
                let _ = events.send(AgentStreamEvent::TurnFailed {
                    provider: self.spec.id.to_string(),
                    error: e.to_string(),
                    code: None,
                    turn_id: Some(turn_id),
                });
                Err(e)
            }
        }
    }
}

#[async_trait]
impl AgentSession for CliSession {
    fn provider(&self) -> &str {
        &self.spec.id
    }

    fn id(&self) -> Option<String> {
        // Captured provider session id (Claude stream-json,
        // Codex thread, OpenCode session) once a turn ran.
        self.session_id.lock().unwrap().clone()
    }

    fn capabilities(&self) -> &AgentCapabilityFlags {
        &self.capabilities
    }

    fn is_dead(&self) -> bool {
        // A closed one-shot session refuses later runs; the
        // orchestrator must evict/resume instead of reusing it.
        self.closed.load(Ordering::SeqCst)
    }

    fn is_turn_active(&self) -> bool {
        self.active.load(Ordering::SeqCst)
    }

    async fn can_stop_runtime(&self) -> Result<bool> {
        Ok(!self.is_turn_active())
    }

    async fn run(&self, prompt: &str, events: &AgentEventSink) -> Result<AgentRunResult> {
        // Claim the turn slot before any shared flag reset
        // (incl. run_claude's): a concurrent run errors
        // instead of clearing `cancelled` under this turn or
        // spawning a second one-shot child on one session.
        let _turn_claim = crate::common::claim_turn(&self.active, &self.spec.id, "CLI")?;
        // Reset, then recheck `closed`: a close that landed
        // before the claim (or races it) sets closed+cancelled,
        // and the reset must not resurrect the session into
        // spawning a child nobody owns. Leave `cancelled`
        // standing on the closed path.
        self.cancelled.store(false, Ordering::SeqCst);
        if self.closed.load(Ordering::SeqCst) {
            self.cancelled.store(true, Ordering::SeqCst);
            return Err(AgentsError::provider(&*self.spec.id, "session is closed"));
        }
        // Claude runs in stream-json mode (see claude.rs): streaming text,
        // tool calls, and a resumable provider session id.
        if self.spec.base_id == "claude" {
            return self.run_claude(prompt, events).await;
        }
        let args = self.spec.one_shot_args.clone().ok_or_else(|| {
            AgentsError::ProviderUnavailable(format!(
                "provider '{}' has no one-shot mode yet; install its interactive CLI or use another provider",
                self.spec.id
            ))
        })?;
        let turn_no = self.turn_counter.fetch_add(1, Ordering::SeqCst) + 1;
        let turn_id = crate::unique_turn_id(&self.spec.id, turn_no);
        let _ = events.send(AgentStreamEvent::TurnStarted {
            provider: self.spec.id.to_string(),
            turn_id: Some(turn_id.clone()),
        });
        let mut argv: Vec<String> = args.iter().map(|s| s.to_string()).collect();
        // Codex runs with --json so the thread id is captured for
        // `exec resume <id>` on later turns (proven against
        // codex-cli 0.164, dogfood 2026-12-13); without it every
        // turn was a fresh thread with no memory.
        let codex_resume = if self.spec.base_id == "codex" {
            self.session_id.lock().unwrap().clone()
        } else {
            None
        };
        if self.spec.base_id == "codex" {
            if let Some(id) = &codex_resume {
                argv.extend(["resume".to_string(), id.clone()]);
            }
            argv.push("--json".to_string());
        }
        // OpenCode: `--format json` events carry `sessionID`;
        // later turns pass `--session <id>` (CLI 1.19 `--help`).
        if self.spec.base_id == "opencode" {
            argv.extend(["--format".to_string(), "json".to_string()]);
            if let Some(id) = self.session_id.lock().unwrap().clone() {
                argv.extend(["--session".to_string(), id]);
            }
        }
        argv.extend(self.spec.extra_args.iter().cloned());
        argv.extend(one_shot_extra_args_with_thinking(
            self.spec.base_id,
            self.model.lock().unwrap().as_deref(),
            &self.mode.lock().unwrap().clone(),
            &self.config.cwd,
            self.config.provider_options.as_ref(),
            self.thinking_option_id.lock().unwrap().as_deref(),
        ));
        if self.spec.base_id == "codex" {
            argv.extend(codex_endpoint_args(&self.spec));
        }
        let stdin_prompt = if self.spec.base_id == "codex" {
            argv.push("-".to_string());
            prompt
        } else if self.spec.prompt_via_stdin {
            prompt
        } else {
            argv.push(prompt.to_string());
            ""
        };
        let env = launch_env(&self.spec.env);
        let cwd = Path::new(&self.config.cwd);
        let provider = self.spec.id.to_string();
        let turn_id2 = turn_id.clone();
        let events2 = events.clone();
        let mut text = String::new();
        let is_codex = self.spec.base_id == "codex";
        let is_opencode = self.spec.base_id == "opencode";
        let captured_id = std::sync::Arc::new(Mutex::new(None::<String>));
        let captured_id2 = captured_id.clone();
        let status = run_one_shot(
            &self.binary,
            &argv,
            cwd,
            &env,
            stdin_prompt,
            &self.cancelled,
            |line| {
                let line = if is_opencode {
                    match parse_opencode_json_line(&line) {
                        OpencodeLine::Text { session, text } => {
                            if let Some(id) = session {
                                *captured_id2.lock().unwrap() = Some(id);
                            }
                            text
                        }
                        OpencodeLine::Session(id) => {
                            *captured_id2.lock().unwrap() = Some(id);
                            return;
                        }
                        OpencodeLine::Ignore => return,
                        OpencodeLine::Raw => line,
                    }
                } else if is_codex {
                    match parse_codex_json_line(&line) {
                        CodexLine::Thread(id) => {
                            *captured_id2.lock().unwrap() = Some(id);
                            return;
                        }
                        CodexLine::Message(t) => t,
                        CodexLine::Ignore => return,
                        CodexLine::Raw => line,
                    }
                } else {
                    line
                };
                agents_core::push_bounded_final_text(&mut text, &line);
                agents_core::push_bounded_final_text(&mut text, "\n");
                let _ = events2.send(AgentStreamEvent::Timeline {
                    item: agents_core::TimelineItem::new(
                        Some(turn_id2.clone()),
                        agents_core::TimelineKind::AssistantMessage {
                            message_id: format!("{turn_id2}-msg"),
                            text: line,
                        },
                    ),
                    provider: provider.clone(),
                    turn_id: Some(turn_id2.clone()),
                    timestamp: None,
                    turn_metrics: None,
                });
            },
        )
        .await;
        if self.cancelled.load(Ordering::SeqCst) {
            // Interrupt settles canceled, not as a provider error
            // (the Claude path already does; generic one-shot did not).
            let _ = events.send(AgentStreamEvent::TurnCanceled {
                provider: self.spec.id.to_string(),
                reason: "cancelled".into(),
                turn_id: Some(turn_id),
            });
            let session_id = captured_id.lock().unwrap().clone().unwrap_or_default();
            if !session_id.is_empty() {
                *self.session_id.lock().unwrap() = Some(session_id.clone());
            }
            return Ok(AgentRunResult {
                session_id,
                final_text: agents_core::bounded_final_text(text.trim_end().to_string()),
                usage: None,
                timeline_count: 0,
                canceled: true,
                error: None,
                code: None,
            });
        }
        match status {
            Ok(status) if status.success() => {
                let _ = events.send(AgentStreamEvent::TurnCompleted {
                    provider: self.spec.id.to_string(),
                    usage: None,
                    turn_id: Some(turn_id),
                    metrics: None,
                });
                let session_id = captured_id.lock().unwrap().clone().unwrap_or_default();
                if !session_id.is_empty() {
                    *self.session_id.lock().unwrap() = Some(session_id.clone());
                }
                Ok(AgentRunResult {
                    session_id,
                    final_text: agents_core::bounded_final_text(text.trim_end().to_string()),
                    usage: None,
                    timeline_count: 0,
                    canceled: false,
                    error: None,
                    code: None,
                })
            }
            Ok(status) => {
                let error = format!("provider exited with status {status}");
                let _ = events.send(AgentStreamEvent::TurnFailed {
                    provider: self.spec.id.to_string(),
                    error: error.clone(),
                    code: None,
                    turn_id: Some(turn_id),
                });
                Err(AgentsError::provider(&*self.spec.id, error))
            }
            Err(e) => {
                let _ = events.send(AgentStreamEvent::TurnFailed {
                    provider: self.spec.id.to_string(),
                    error: e.to_string(),
                    code: None,
                    turn_id: Some(turn_id),
                });
                Err(e)
            }
        }
    }

    async fn steer_active_turn(&self, _prompt: &str, _expected_turn_id: &str) -> Result<bool> {
        Ok(false) // one-shot CLIs cannot steer a running turn
    }

    fn can_steer_active_turn(&self) -> bool {
        false
    }

    async fn interrupt(&self) -> Result<()> {
        // run_one_shot polls this flag and kills the child's
        // process group; the run then reports TurnCanceled.
        self.cancelled.store(true, Ordering::SeqCst);
        Ok(())
    }

    async fn close(&self) -> Result<()> {
        // Not a no-op: latch closed so later runs refuse
        // instead of spawning a fresh one-shot child on a
        // session the caller already tore down, and set
        // cancelled so a turn in flight is group-killed by
        // run_one_shot's poll and settles TurnCanceled.
        // Idempotent: both flags only latch.
        self.closed.store(true, Ordering::SeqCst);
        self.cancelled.store(true, Ordering::SeqCst);
        Ok(())
    }

    async fn get_runtime_info(&self) -> Result<RuntimeInfo> {
        // Effective thinking actually launched with: Claude
        // --effort / Codex model_reasoning_effort after the
        // explicit-option override; other bases reject a
        // selection at creation and report none.
        let thinking = match self.spec.base_id {
            "claude" => crate::claude::claude_effective_effort(
                self.config.provider_options.as_ref(),
                self.thinking_option_id.lock().unwrap().as_deref(),
            ),
            "codex" => crate::codex::codex_effective_reasoning_effort(
                self.config.provider_options.as_ref(),
                self.thinking_option_id.lock().unwrap().as_deref(),
            ),
            _ => None,
        };
        Ok(crate::common::runtime_info(
            self.spec.id.to_string(),
            None,
            self.model.lock().unwrap().clone(),
            thinking,
            Some(self.mode.lock().unwrap().clone()),
        ))
    }

    async fn get_available_modes(&self) -> Result<Vec<AgentMode>> {
        Ok(self.spec.modes.clone())
    }

    async fn get_current_mode(&self) -> Result<Option<String>> {
        Ok(Some(self.mode.lock().unwrap().clone()))
    }

    async fn set_mode(&self, mode_id: &str) -> Result<()> {
        crate::common::validate_mode(&self.spec.id, &self.spec.modes, Some(mode_id))?;
        // One-shot argv is built per turn from the same
        // merged options, so a mode-overriding option
        // would undo this selection on the next turn:
        // refuse before the stamp moves, mirroring the
        // registered drivers.
        crate::common::validate_set_mode_overrides(
            &self.spec.id,
            self.spec.base_id,
            mode_id,
            self.config.provider_options.as_ref(),
        )?;
        *self.mode.lock().unwrap() = mode_id.to_string();
        Ok(())
    }

    async fn set_model(&self, model_id: Option<&str>) -> Result<()> {
        crate::common::validate_model_not_blank(&self.spec.id, model_id)?;
        // One-shot argv is built per turn; clear returns
        // to the catalog default the next turn launches
        // with, matching create/resume with no model.
        *self.model.lock().unwrap() = model_id
            .map(str::to_string)
            .or_else(|| crate::common::default_model(&self.spec.models));
        Ok(())
    }

    async fn set_thinking_option(&self, thinking_option_id: Option<&str>) -> Result<()> {
        // One-shot argv is built per turn, so a live change
        // applies from the next turn for the bases that
        // deliver it; other bases refuse explicitly.
        agents_core::provider::validate_thinking_option(
            &self.spec.id,
            &self.capabilities,
            thinking_option_id,
        )?;
        if self.spec.base_id == "claude" {
            crate::claude::validate_claude_thinking(&self.spec.id, thinking_option_id)?;
        }
        *self.thinking_option_id.lock().unwrap() = thinking_option_id.map(str::to_string);
        Ok(())
    }

    fn get_pending_permissions(&self) -> Vec<AgentPermissionRequest> {
        Vec::new()
    }

    async fn respond_to_permission(
        &self,
        _request_id: &str,
        _response: AgentPermissionResponse,
    ) -> Result<Option<String>> {
        Ok(None)
    }

    fn describe_persistence(&self) -> Option<PersistenceHandle> {
        // Claude/Codex capture their provider session id from JSON
        // output; resume passes it back to the CLI.
        if matches!(self.spec.base_id, "claude" | "codex" | "opencode") {
            self.session_id
                .lock()
                .unwrap()
                .clone()
                .map(|session_id| PersistenceHandle {
                    provider: self.spec.id.to_string(),
                    session_id,
                    native_handle: None,
                    metadata: None,
                })
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn missing_binary_is_unavailable() {
        let spec = ProviderSpec {
            id: std::borrow::Cow::Borrowed("nope"),
            base_id: "nope",
            extra_args: Vec::new(),
            label: std::borrow::Cow::Borrowed("Nope"),
            binary: std::borrow::Cow::Borrowed("definitely-not-a-real-binary-xyz"),
            one_shot_args: None,
            prompt_via_stdin: false,
            session_dir: None,
            modes: vec![],
            models: vec![],
            env: HashMap::new(),
            env_pass_through: Vec::new(),
            rpc_timeout_ms: None,
            models_configured: false,
        };
        let client = CliProviderClient::new(spec);
        assert!(!client.is_available().await);
        let config = AgentSessionConfig {
            provider: "nope".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        assert!(client.create_session(&config).await.is_err());
        // Blank model is a config error, not unavailable;
        // foreign/blank resume handles are stale — all
        // before the binary is even resolved.
        let blank = AgentSessionConfig {
            model: Some(" ".into()),
            ..config.clone()
        };
        let err = client.create_session(&blank).await.err().unwrap();
        assert!(matches!(err, AgentsError::InvalidConfig(_)), "{err:?}");
        for handle in [
            PersistenceHandle {
                provider: "codex".into(),
                session_id: "sess-1".into(),
                native_handle: None,
                metadata: None,
            },
            PersistenceHandle {
                provider: "nope".into(),
                session_id: "".into(),
                native_handle: None,
                metadata: None,
            },
        ] {
            let err = client.resume_session(&handle, &config).await.err().unwrap();
            assert!(err.is_stale_session_handle(), "{handle:?}: {err:?}");
        }
    }

    #[tokio::test]
    async fn binary_installed_after_construction_becomes_available() {
        // The binary resolves once at construction; while it
        // is missing, is_available/create/resume re-resolve
        // instead of caching the None forever (installing
        // the CLI must not need a daemon restart).
        let dir = tempfile::tempdir().unwrap();
        let binary = dir.path().join("late-cli");
        let mut spec = builtin_specs()
            .into_iter()
            .find(|spec| spec.base_id == "claude")
            .unwrap();
        spec.binary = std::borrow::Cow::Owned(binary.to_string_lossy().into_owned());
        let client = CliProviderClient::new(spec);
        assert!(!client.is_available().await);
        let config = AgentSessionConfig {
            provider: "claude".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        assert!(matches!(
            client.create_session(&config).await.err().unwrap(),
            AgentsError::ProviderUnavailable(_)
        ));
        crate::write_mock_script(dir.path(), "late-cli", "#!/bin/sh\nexit 0\n");
        assert!(client.is_available().await);
        assert!(client.create_session(&config).await.is_ok());
        let handle = PersistenceHandle {
            provider: "claude".into(),
            session_id: "sess-1".into(),
            native_handle: None,
            metadata: None,
        };
        assert!(client.resume_session(&handle, &config).await.is_ok());
    }

    #[tokio::test]
    async fn clear_model_returns_to_catalog_default() {
        // One-shot argv per turn: create with no model and
        // a live clear both land on the catalog default.
        let mut spec = builtin_specs()
            .into_iter()
            .find(|spec| spec.base_id == "codex")
            .unwrap();
        let mut default = crate::common::model("codex", "xxx", "xxx");
        default.is_default = Some(true);
        spec.models = vec![default];
        let session = CliSession::new(
            spec,
            PathBuf::from("/bin/true"),
            AgentSessionConfig {
                provider: "codex".into(),
                cwd: "/tmp".into(),
                ..Default::default()
            },
        );
        assert_eq!(
            session.get_runtime_info().await.unwrap().model.as_deref(),
            Some("xxx")
        );
        session.set_model(Some("yyy")).await.unwrap();
        // Blank model rejects on the setter, stamp untouched.
        let err = session.set_model(Some("")).await.unwrap_err();
        assert!(matches!(err, AgentsError::InvalidConfig(_)), "{err:?}");
        assert_eq!(
            session.get_runtime_info().await.unwrap().model.as_deref(),
            Some("yyy")
        );
        session.set_model(None).await.unwrap();
        assert_eq!(
            session.get_runtime_info().await.unwrap().model.as_deref(),
            Some("xxx")
        );
    }

    #[tokio::test]
    async fn unknown_mode_rejected_create_resume_set_mode() {
        // One-shot fallback validates against the spec modes
        // (codex: auto/plan/full-access) before the binary
        // check, so a typo never reaches argv mapping where
        // it would fall through to the CLI default; the
        // absent-mode default is the spec's first mode.
        let mut spec = builtin_specs()
            .into_iter()
            .find(|spec| spec.base_id == "codex")
            .unwrap();
        spec.binary = std::borrow::Cow::Borrowed("definitely-not-a-real-binary-xyz");
        let client = CliProviderClient::new(spec.clone());
        let bad = AgentSessionConfig {
            provider: "codex".into(),
            cwd: "/tmp".into(),
            mode_id: Some("paln".into()),
            ..Default::default()
        };
        let err = client.create_session(&bad).await.err().unwrap();
        assert!(
            matches!(err, AgentsError::InvalidConfig(_))
                && err
                    .to_string()
                    .contains("unknown mode 'paln' for provider 'codex'"),
            "{err:?}"
        );
        let handle = PersistenceHandle {
            provider: "codex".into(),
            session_id: "sess-1".into(),
            native_handle: None,
            metadata: None,
        };
        let err = client.resume_session(&handle, &bad).await.err().unwrap();
        assert!(matches!(err, AgentsError::InvalidConfig(_)), "{err:?}");
        let session = CliSession::new(
            spec,
            PathBuf::from("/bin/true"),
            AgentSessionConfig {
                provider: "codex".into(),
                cwd: "/tmp".into(),
                ..Default::default()
            },
        );
        assert_eq!(
            session.get_current_mode().await.unwrap().as_deref(),
            Some("auto"),
            "absent mode is the spec default, not a hardcoded default"
        );
        let err = session.set_mode("paln").await.unwrap_err();
        assert!(matches!(err, AgentsError::InvalidConfig(_)), "{err:?}");
        assert_eq!(
            session.get_current_mode().await.unwrap().as_deref(),
            Some("auto")
        );
    }

    #[tokio::test]
    async fn one_shot_fallback_system_prompt_only_for_claude_base() {
        // The fallback is not the registered driver for
        // codex/opencode: only Claude's argv can carry the
        // prompt, so the other bases reject it here even
        // though OpenCode serve supports it.
        for (base, supported) in [
            ("claude", true),
            ("codex", false),
            ("opencode", false),
            ("muse", false),
        ] {
            let mut spec = builtin_specs()
                .into_iter()
                .find(|spec| spec.base_id == base)
                .unwrap();
            spec.binary = std::borrow::Cow::Borrowed("definitely-not-a-real-binary-xyz");
            let client = CliProviderClient::new(spec);
            assert_eq!(
                client.capabilities().supports_system_prompt,
                Some(supported),
                "{base}"
            );
            let config = AgentSessionConfig {
                provider: base.into(),
                cwd: "/tmp".into(),
                system_prompt: Some("be terse".into()),
                ..Default::default()
            };
            let err = client.create_session(&config).await.err().unwrap();
            if supported {
                // Past prompt validation; only the missing
                // binary refuses.
                assert!(
                    matches!(err, AgentsError::ProviderUnavailable(_)),
                    "{base}: {err:?}"
                );
            } else {
                assert!(
                    matches!(err, AgentsError::InvalidConfig(_))
                        && err.to_string().contains("systemPrompt"),
                    "{base}: {err:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn one_shot_fallback_thinking_only_for_claude_codex_bases() {
        for (base, supported) in [
            ("claude", true),
            ("codex", true),
            ("opencode", false),
            ("muse", false),
        ] {
            let mut spec = builtin_specs()
                .into_iter()
                .find(|spec| spec.base_id == base)
                .unwrap();
            spec.binary = std::borrow::Cow::Borrowed("definitely-not-a-real-binary-xyz");
            let client = CliProviderClient::new(spec);
            assert_eq!(
                client.capabilities().supports_thinking_option,
                Some(supported),
                "{base}"
            );
            let config = AgentSessionConfig {
                provider: base.into(),
                cwd: "/tmp".into(),
                thinking_option_id: Some("high".into()),
                ..Default::default()
            };
            let err = client.create_session(&config).await.err().unwrap();
            if supported {
                assert!(
                    matches!(err, AgentsError::ProviderUnavailable(_)),
                    "{base}: {err:?}"
                );
            } else {
                assert!(
                    matches!(err, AgentsError::InvalidConfig(_))
                        && err.to_string().contains("thinkingOptionId"),
                    "{base}: {err:?}"
                );
            }
        }
        // Codex one-shot argv carries the selection as -c
        // config; explicit option wins.
        let args =
            one_shot_extra_args_with_thinking("codex", None, "auto", "/work", None, Some("high"));
        assert!(
            args.join(" ")
                .contains(r#"-c model_reasoning_effort="high""#),
            "{args:?}"
        );
        let options: HashMap<String, serde_json::Value> =
            serde_json::from_value(serde_json::json!({ "model_reasoning_effort": "low" })).unwrap();
        let args = one_shot_extra_args_with_thinking(
            "codex",
            None,
            "auto",
            "/work",
            Some(&options),
            Some("high"),
        );
        let joined = args.join(" ");
        assert!(
            joined.contains(r#"model_reasoning_effort="low""#),
            "{joined}"
        );
        assert!(!joined.contains("high"), "{joined}");
    }

    #[tokio::test]
    async fn set_mode_refuses_mode_overriding_options_per_base() {
        // The one-shot fallback mirrors the registered
        // drivers: its per-turn argv carries the same
        // mode-overriding options (Claude
        // `permissionMode`, Codex
        // `approval_policy`/`sandbox_mode`, OpenCode
        // `agent`), so a selection an option would undo
        // refuses naming the key with the stamp unchanged,
        // and an option equal to the target preset passes.
        let session_for = |base: &str, mode: &str, options: serde_json::Value| {
            let spec = builtin_specs()
                .into_iter()
                .find(|spec| spec.base_id == base)
                .unwrap();
            CliSession::new(
                spec,
                PathBuf::from("/bin/true"),
                AgentSessionConfig {
                    provider: base.into(),
                    cwd: "/tmp".into(),
                    mode_id: Some(mode.into()),
                    provider_options: Some(serde_json::from_value(options).unwrap()),
                    ..Default::default()
                },
            )
        };
        // Claude: permissionMode plan blocks bypass, allows plan.
        let session = session_for(
            "claude",
            "default",
            serde_json::json!({ "permissionMode": "plan" }),
        );
        let err = session.set_mode("bypassPermissions").await.unwrap_err();
        assert!(
            matches!(err, AgentsError::InvalidConfig(_))
                && err.to_string().contains("providerOptions.permissionMode"),
            "{err:?}"
        );
        assert_eq!(
            session.get_runtime_info().await.unwrap().mode_id.as_deref(),
            Some("default"),
            "runtime stamp unchanged on refusal"
        );
        session.set_mode("plan").await.unwrap();
        // Codex: read-only sandbox blocks full-access
        // (approval "never" matches every mode), allows plan.
        let session = session_for(
            "codex",
            "auto",
            serde_json::json!({
                "sandbox_mode": "read-only",
                "approval_policy": "never"
            }),
        );
        let err = session.set_mode("full-access").await.unwrap_err();
        assert!(
            err.to_string().contains("providerOptions.sandbox_mode")
                && !err.to_string().contains("providerOptions.approval_policy"),
            "{err}"
        );
        assert_eq!(
            session.get_current_mode().await.unwrap().as_deref(),
            Some("auto")
        );
        session.set_mode("plan").await.unwrap();
        // OpenCode: build agent blocks plan, allows
        // full-access (build agent + `--auto`); a custom
        // agent blocks every mode.
        let session = session_for("opencode", "build", serde_json::json!({ "agent": "build" }));
        let err = session.set_mode("plan").await.unwrap_err();
        assert!(err.to_string().contains("providerOptions.agent"), "{err}");
        assert_eq!(
            session.get_current_mode().await.unwrap().as_deref(),
            Some("build")
        );
        session.set_mode("full-access").await.unwrap();
        let session = session_for(
            "opencode",
            "build",
            serde_json::json!({ "agent": "reviewer" }),
        );
        assert!(session.set_mode("build").await.is_err());
        // The offline client check mirrors the session.
        let spec = builtin_specs()
            .into_iter()
            .find(|spec| spec.base_id == "codex")
            .unwrap();
        let client = CliProviderClient::new(spec);
        let overriding: HashMap<String, serde_json::Value> =
            serde_json::from_value(serde_json::json!({ "sandbox_mode": "read-only" })).unwrap();
        assert!(client
            .validate_set_mode("full-access", Some(&overriding))
            .is_err());
        assert!(client.validate_set_mode("plan", Some(&overriding)).is_ok());
    }

    #[tokio::test]
    async fn one_shot_fallback_provider_options_per_base() {
        // Claude/Codex argv carries their full known set;
        // OpenCode `run` argv carries agent/variant/title only,
        // so serve-only `system`/`tools` reject key-specific in
        // the fallback; other bases consume nothing. Null-only
        // passes (past validation, missing binary).
        let opts = |value: serde_json::Value| -> HashMap<String, serde_json::Value> {
            serde_json::from_value(value).unwrap()
        };
        for (base, supported, options) in [
            ("claude", true, opts(serde_json::json!({"effort": "high"}))),
            ("codex", true, opts(serde_json::json!({"plan_mode": true}))),
            (
                "opencode",
                true,
                opts(serde_json::json!({"variant": "high", "title": "T"})),
            ),
            ("pi", false, opts(serde_json::json!({"fast": true}))),
            ("muse", false, opts(serde_json::json!({"fast": true}))),
            ("copilot", false, opts(serde_json::json!({"fast": true}))),
        ] {
            let mut spec = builtin_specs()
                .into_iter()
                .find(|spec| spec.base_id == base)
                .unwrap();
            spec.binary = std::borrow::Cow::Borrowed("definitely-not-a-real-binary-xyz");
            let client = CliProviderClient::new(spec);
            assert_eq!(
                client.capabilities().supports_provider_options,
                Some(supported),
                "{base}"
            );
            let config = AgentSessionConfig {
                provider: base.into(),
                cwd: "/tmp".into(),
                provider_options: Some(options),
                ..Default::default()
            };
            let err = client.create_session(&config).await.err().unwrap();
            if supported {
                assert!(
                    matches!(err, AgentsError::ProviderUnavailable(_)),
                    "{base}: {err:?}"
                );
            } else {
                assert!(
                    matches!(err, AgentsError::InvalidConfig(_))
                        && err.to_string().contains("providerOptions.fast"),
                    "{base}: {err:?}"
                );
            }
            // Null-only passes (known key for consuming bases:
            // unknown keys reject even when null).
            let null_key = match base {
                "claude" => "effort",
                "codex" => "plan_mode",
                "opencode" => "variant",
                _ => "fast",
            };
            let null_config = AgentSessionConfig {
                provider_options: Some(HashMap::from([(
                    null_key.to_string(),
                    serde_json::Value::Null,
                )])),
                ..config
            };
            let err = client.create_session(&null_config).await.err().unwrap();
            assert!(
                matches!(err, AgentsError::ProviderUnavailable(_)),
                "{base} null-only: {err:?}"
            );
        }
        // OpenCode serve-only keys reject in the fallback, at
        // create and resume, naming the exact key.
        let mut spec = builtin_specs()
            .into_iter()
            .find(|spec| spec.base_id == "opencode")
            .unwrap();
        spec.binary = std::borrow::Cow::Borrowed("definitely-not-a-real-binary-xyz");
        let client = CliProviderClient::new(spec);
        for key in ["system", "tools"] {
            let value = if key == "system" {
                serde_json::json!("be terse")
            } else {
                serde_json::json!({"bash": false})
            };
            let options = HashMap::from([(key.to_string(), value)]);
            let err = client
                .validate_provider_options(Some(&options))
                .unwrap_err();
            assert!(
                err.to_string().contains(&format!("providerOptions.{key}"))
                    && err.to_string().contains("one-shot"),
                "{key}: {err}"
            );
            let config = AgentSessionConfig {
                provider: "opencode".into(),
                cwd: "/tmp".into(),
                provider_options: Some(options),
                ..Default::default()
            };
            let err = client.create_session(&config).await.err().unwrap();
            assert!(
                matches!(err, AgentsError::InvalidConfig(_)),
                "{key}: {err:?}"
            );
            let handle = PersistenceHandle {
                provider: "opencode".into(),
                session_id: "sess-1".into(),
                native_handle: None,
                metadata: None,
            };
            let err = client.resume_session(&handle, &config).await.err().unwrap();
            assert!(
                matches!(err, AgentsError::InvalidConfig(_)),
                "{key}: {err:?}"
            );
        }
        // Null system/tools are unset and pass.
        assert!(client
            .validate_provider_options(Some(&opts(
                serde_json::json!({"system": null, "tools": null})
            )))
            .is_ok());
    }

    #[test]
    fn codex_json_lines_parse_thread_and_message() {
        assert!(matches!(
            parse_codex_json_line(r#"{"type":"thread.started","thread_id":"t1"}"#),
            CodexLine::Thread(id) if id == "t1"
        ));
        assert!(matches!(
            parse_codex_json_line(
                r#"{"type":"item.completed","item":{"type":"agent_message","text":"hi"}}"#
            ),
            CodexLine::Message(t) if t == "hi"
        ));
        assert!(matches!(
            parse_codex_json_line(r#"{"type":"turn.started"}"#),
            CodexLine::Ignore
        ));
        assert!(matches!(
            parse_codex_json_line("plain text"),
            CodexLine::Raw
        ));
        // Over-cap thread id reads as absent, never the resume id.
        let over = "x".repeat(agents_core::MAX_PROVIDER_ID_BYTES + 1);
        assert!(matches!(
            parse_codex_json_line(&format!(
                r#"{{"type":"thread.started","thread_id":"{over}"}}"#
            )),
            CodexLine::Ignore
        ));
    }

    #[test]
    fn opencode_json_lines_parse_session_and_text() {
        assert!(matches!(
            parse_opencode_json_line(
                r#"{"type":"text","sessionID":"ses_1","part":{"type":"text","text":"hi"}}"#
            ),
            OpencodeLine::Text { session: Some(id), text } if id == "ses_1" && text == "hi"
        ));
        assert!(matches!(
            parse_opencode_json_line(r#"{"type":"step_start","sessionID":"ses_1","part":{}}"#),
            OpencodeLine::Session(id) if id == "ses_1"
        ));
        assert!(matches!(
            parse_opencode_json_line("plain"),
            OpencodeLine::Raw
        ));
        // Over-cap sessionID reads as absent, never the resume id.
        let over = "x".repeat(agents_core::MAX_PROVIDER_ID_BYTES + 1);
        assert!(matches!(
            parse_opencode_json_line(&format!(
                r#"{{"type":"step_start","sessionID":"{over}","part":{{}}}}"#
            )),
            OpencodeLine::Ignore
        ));
    }

    #[test]
    fn one_shot_provider_options_map_to_argv() {
        let codex_options: std::collections::HashMap<String, serde_json::Value> =
            serde_json::from_value(serde_json::json!({
                "sandbox_mode": "read-only",
                "approval_policy": "never",
                "fast_mode": true,
                "plan_mode": true
            }))
            .unwrap();
        let args = one_shot_extra_args_with_options(
            "codex",
            None,
            "full-access",
            "/tmp",
            Some(&codex_options),
        );
        let joined = args.join(" ");
        assert!(joined.contains("--sandbox read-only"), "{joined}");
        assert!(!joined.contains("danger-full-access"), "{joined}");
        assert!(joined.contains(r#"-c approval_policy="never""#), "{joined}");
        assert!(joined.contains(r#"-c service_tier="fast""#), "{joined}");
        assert!(joined.contains("-c features.plan_mode=true"), "{joined}");

        let oc_options: std::collections::HashMap<String, serde_json::Value> =
            serde_json::from_value(serde_json::json!({
                "agent": "reviewer",
                "variant": "high",
                "title": "Review"
            }))
            .unwrap();
        let args =
            one_shot_extra_args_with_options("opencode", None, "plan", "/work", Some(&oc_options));
        let joined = args.join(" ");
        assert!(joined.contains("--agent reviewer"), "{joined}");
        assert!(joined.contains("--variant high"), "{joined}");
        assert!(joined.contains("--title Review"), "{joined}");
    }

    #[test]
    fn one_shot_extra_args_carry_model_and_mode() {
        assert_eq!(
            one_shot_extra_args("codex", Some("xxx"), "auto", "/tmp"),
            vec![
                "--skip-git-repo-check",
                "--model",
                "xxx",
                "--sandbox",
                "workspace-write"
            ]
        );
        assert_eq!(
            one_shot_extra_args("opencode", Some("ultra/xxx"), "plan", "/work"),
            vec!["--dir", "/work", "--model", "ultra/xxx", "--agent", "plan"]
        );
        assert!(one_shot_extra_args("claude", Some("xxx"), "default", "/tmp").is_empty());
    }

    #[test]
    fn codex_endpoint_args_map_openai_base_url() {
        let mut spec = builtin_specs()
            .into_iter()
            .find(|s| s.base_id == "codex")
            .unwrap();
        assert!(codex_endpoint_args(&spec).is_empty());
        spec.id = std::borrow::Cow::Borrowed("my-codex");
        spec.label = std::borrow::Cow::Borrowed("My Codex");
        spec.env = std::collections::HashMap::from([
            (
                "OPENAI_BASE_URL".to_string(),
                "https://custom-relay.example.com".to_string(),
            ),
            ("OPENAI_API_KEY".to_string(), "sk-test".to_string()),
        ]);
        let joined = codex_endpoint_args(&spec).join(" ");
        assert!(
            joined.contains(r#"-c model_provider="agents-core:my-codex""#),
            "{joined}"
        );
        assert!(
            joined.contains(
                r#"-c model_providers."agents-core:my-codex".base_url="https://custom-relay.example.com/v1""#
            ),
            "{joined}"
        );
        assert!(
            joined.contains(r#"-c model_providers."agents-core:my-codex".wire_api="responses""#),
            "{joined}"
        );
        assert!(
            joined
                .contains(r#"-c model_providers."agents-core:my-codex".env_key="OPENAI_API_KEY""#),
            "{joined}"
        );
        assert!(
            joined
                .contains("-c model_providers.\"agents-core:my-codex\".requires_openai_auth=false"),
            "{joined}"
        );
    }

    #[test]
    fn builtin_specs_cover_all_named_providers() {
        let ids: Vec<String> = builtin_specs()
            .into_iter()
            .map(|s| s.id.into_owned())
            .collect();
        for id in [
            "claude",
            "codex",
            "copilot",
            "opencode",
            "pi",
            "antigravity",
            "muse",
        ] {
            assert!(ids.iter().any(|i| i == id), "missing spec for {id}");
        }
    }

    /// End-to-end Claude stream-json run against a fake `claude` binary
    /// (a shell script printing canned stream-json): verifies streaming
    /// text + tool-call events, the captured session id, and that a
    /// resume run passes `--resume <id>`.
    #[tokio::test]
    async fn claude_stream_json_run_and_resume() {
        let dir = std::env::temp_dir().join(format!("agents-claude-mock-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let argv_log = dir.join("argv.log");
        let content = format!(
            "#!/bin/sh\necho \"$@\" >> \"{}\"\ncat >> \"{}.stdin\"\nprintf '%s\\n' '{{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"sess-42\"}}' '{{\"type\":\"assistant\",\"message\":{{\"role\":\"assistant\",\"content\":[{{\"type\":\"text\",\"text\":\"Hi \"}},{{\"type\":\"tool_use\",\"id\":\"u1\",\"name\":\"Bash\",\"input\":{{\"command\":\"ls\"}}}}]}}}}' '{{\"type\":\"result\",\"subtype\":\"success\",\"session_id\":\"sess-42\",\"result\":\"Hi there\",\"is_error\":false}}'",
            argv_log.display(),
            argv_log.display()
        );
        let script = crate::write_mock_script(&dir, "claude", &content);

        let spec = ProviderSpec {
            id: std::borrow::Cow::Borrowed("claude"),
            base_id: "claude",
            extra_args: Vec::new(),
            label: std::borrow::Cow::Borrowed("Claude Code"),
            binary: std::borrow::Cow::Owned(script.to_string_lossy().into_owned()),
            one_shot_args: Some(vec!["--print"]),
            prompt_via_stdin: false,
            session_dir: None,
            modes: vec![mode("default", "Default", Some(false))],
            models: vec![],
            env: HashMap::new(),
            env_pass_through: Vec::new(),
            rpc_timeout_ms: None,
            models_configured: false,
        };
        let client = CliProviderClient::new(spec);
        assert!(client.is_available().await);
        let config = AgentSessionConfig {
            provider: "claude".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        let (tx, mut rx) = agents_core::agent_event_channel();
        let result = session.run("hello", &tx).await.unwrap();
        assert_eq!(result.final_text, "Hi there");
        assert_eq!(result.session_id, "sess-42");
        drop(tx);
        let mut saw_text = false;
        let mut saw_tool_call = false;
        let mut saw_completed = false;
        while let Some(event) = rx.recv().await {
            match event {
                AgentStreamEvent::Timeline { item, .. } => match item.kind {
                    agents_core::TimelineKind::AssistantMessage { text, .. } => {
                        assert_eq!(text, "Hi ");
                        saw_text = true;
                    }
                    agents_core::TimelineKind::ToolCall { name, .. } => {
                        assert_eq!(name, "Bash");
                        saw_tool_call = true;
                    }
                    _ => {}
                },
                AgentStreamEvent::TurnCompleted { .. } => saw_completed = true,
                _ => {}
            }
        }
        assert!(saw_text && saw_tool_call && saw_completed);

        let handle = session.describe_persistence().unwrap();
        assert_eq!(handle.session_id, "sess-42");
        let resumed = client.resume_session(&handle, &config).await.unwrap();
        let (tx, _rx) = agents_core::agent_event_channel();
        let result = resumed.run("again", &tx).await.unwrap();
        assert_eq!(result.session_id, "sess-42");
        let logged = std::fs::read_to_string(&argv_log).unwrap();
        assert!(
            logged.contains("--resume sess-42"),
            "resume run must pass --resume; argv log: {logged}"
        );
        assert!(
            !logged.contains("hello") && !logged.contains("again"),
            "prompt must not ride argv; argv log: {logged}"
        );
        let stdin_log = std::fs::read_to_string(dir.join("argv.log.stdin")).unwrap();
        assert!(stdin_log.contains("hello"), "stdin log: {stdin_log}");
        assert!(stdin_log.contains("again"), "stdin log: {stdin_log}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn close_kills_active_turn_and_refuses_later_runs() {
        // close() was a no-op: a turn in flight kept running
        // unseen and later runs spawned fresh children on the
        // torn-down session. Close latches closed+cancelled,
        // so run_one_shot group-kills the child and the turn
        // settles canceled; later runs refuse as closed.
        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join("started");
        let script = crate::write_mock_script(
            dir.path(),
            "fake-cli",
            &format!(
                "#!/bin/sh\ntouch \"{}\"\necho ready\nsleep 30\n",
                marker.display()
            ),
        );
        let spec = ProviderSpec {
            id: std::borrow::Cow::Borrowed("test-cli"),
            base_id: "test-cli",
            extra_args: Vec::new(),
            label: std::borrow::Cow::Borrowed("Test CLI"),
            binary: std::borrow::Cow::Owned(script.to_string_lossy().into_owned()),
            one_shot_args: Some(vec![]),
            prompt_via_stdin: false,
            session_dir: None,
            modes: vec![mode("default", "Default", Some(false))],
            models: vec![],
            env: HashMap::new(),
            env_pass_through: Vec::new(),
            rpc_timeout_ms: None,
            models_configured: false,
        };
        let session = std::sync::Arc::new(CliSession::new(
            spec.clone(),
            script.clone(),
            AgentSessionConfig {
                provider: "test-cli".into(),
                cwd: "/tmp".into(),
                ..Default::default()
            },
        ));
        assert!(!session.is_dead());
        let (tx, mut rx) = agents_core::agent_event_channel();
        let run_session = session.clone();
        let run = tokio::spawn(async move { run_session.run("hi", &tx).await });
        for _ in 0..100 {
            if marker.exists() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert!(marker.exists(), "one-shot child never started");
        session.close().await.unwrap();
        assert!(session.is_dead(), "closed session must read dead");
        let result = tokio::time::timeout(std::time::Duration::from_secs(10), run)
            .await
            .expect("close must settle the active turn bounded")
            .unwrap()
            .unwrap();
        assert!(result.canceled, "close settles canceled: {result:?}");
        let mut saw_canceled = false;
        let mut saw_failed = false;
        while let Some(event) = rx.recv().await {
            match event {
                AgentStreamEvent::TurnCanceled { .. } => saw_canceled = true,
                AgentStreamEvent::TurnFailed { .. } => saw_failed = true,
                _ => {}
            }
        }
        assert!(
            saw_canceled && !saw_failed,
            "canceled={saw_canceled} failed={saw_failed}"
        );
        // Later runs refuse instead of spawning again; close
        // stays idempotent.
        session.close().await.unwrap();
        let (tx, _rx) = agents_core::agent_event_channel();
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            session.run("again", &tx),
        )
        .await
        .expect("closed run must refuse bounded")
        .unwrap_err();
        assert!(err.to_string().contains("closed"), "{err}");
        // Close before any run: the run gate's cancelled reset
        // must not resurrect the session.
        let fresh = CliSession::new(
            spec,
            script,
            AgentSessionConfig {
                provider: "test-cli".into(),
                cwd: "/tmp".into(),
                ..Default::default()
            },
        );
        fresh.close().await.unwrap();
        assert!(fresh.is_dead());
        let (tx, _rx) = agents_core::agent_event_channel();
        let err = tokio::time::timeout(std::time::Duration::from_secs(10), fresh.run("hi", &tx))
            .await
            .expect("close-before-run must refuse bounded")
            .unwrap_err();
        assert!(err.to_string().contains("closed"), "{err}");
    }

    #[tokio::test]
    async fn claude_one_shot_abort_removes_mcp_config_file() {
        // Aborting the turn future mid-run used to skip the
        // post-await remove and leak the 0600 MCP config
        // (may carry secrets) until the stale sweep. The
        // TempFileGuard drop removes it on abort too.
        let dir = tempfile::tempdir().unwrap();
        let argv_log = dir.path().join("argv.log");
        let content = format!(
            "#!/bin/sh\necho \"$@\" >> \"{}\"\nsleep 30",
            argv_log.display()
        );
        let script = crate::write_mock_script(dir.path(), "claude", &content);
        let spec = ProviderSpec {
            id: std::borrow::Cow::Borrowed("claude"),
            base_id: "claude",
            extra_args: Vec::new(),
            label: std::borrow::Cow::Borrowed("Claude Code"),
            binary: std::borrow::Cow::Owned(script.to_string_lossy().into_owned()),
            one_shot_args: Some(vec!["--print"]),
            prompt_via_stdin: false,
            session_dir: None,
            modes: vec![mode("default", "Default", Some(false))],
            models: vec![],
            env: HashMap::new(),
            env_pass_through: Vec::new(),
            rpc_timeout_ms: None,
            models_configured: false,
        };
        let session = std::sync::Arc::new(CliSession::new(
            spec,
            script,
            AgentSessionConfig {
                provider: "claude".into(),
                cwd: "/tmp".into(),
                mcp_servers: Some(HashMap::from([(
                    "paseo".to_string(),
                    agents_core::provider::McpServerConfig::Stdio {
                        command: "/bin/agents-mcp".into(),
                        args: None,
                        env: None,
                        always_load: None,
                    },
                )])),
                ..Default::default()
            },
        ));
        let (tx, _rx) = agents_core::agent_event_channel();
        let run_session = session.clone();
        let task = tokio::spawn(async move { run_session.run("hello", &tx).await });
        // Wait for the fake to record argv (config written,
        // child running), then abort the turn future.
        let mut config_path = None;
        for _ in 0..100 {
            if let Ok(logged) = std::fs::read_to_string(&argv_log) {
                let parts: Vec<&str> = logged.split_whitespace().collect();
                if let Some(pos) = parts.iter().position(|part| *part == "--mcp-config") {
                    config_path = parts.get(pos + 1).map(|path| path.to_string());
                    break;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        let config_path = config_path.expect("fake claude never saw --mcp-config");
        assert!(
            std::path::Path::new(&config_path).exists(),
            "config missing while turn runs"
        );
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(
            !std::path::Path::new(&config_path).exists(),
            "mcp config leaked after abort: {config_path}"
        );
    }
}
