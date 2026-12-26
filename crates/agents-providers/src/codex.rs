//! Codex AppServer provider (`codex app-server` over stdio JSON-RPC).
//!
//! Port of `packages/server/src/server/agent/providers/codex-app-server-agent.ts`
//! (+ `codex/app-server-transport.ts`, `app-server-startup.ts`).
//!
//! The AppServer is a stable, documented-by-use protocol: the `codex`
//! CLI exposes `app-server` as its machine interface (the same one IDE
//! extensions drive), speaking newline-delimited JSON-RPC 2.0 over stdio
//! with numeric request ids. The session flow is:
//!
//! ```text
//! initialize { clientInfo, capabilities: { experimentalApi, mcpServerOpenaiFormElicitation } }
//! thread/start { model?, cwd, approvalPolicy?, sandbox? } -> { thread: { id } }
//! turn/start   { threadId, input: [{ type: "text", text }], serviceTier, cwd } -> accepted
//!   ... notifications: item/agentMessage/delta, item/reasoning/summaryTextDelta,
//!   turn/started, turn/completed, turn/plan/updated, thread/tokenUsage/updated ...
//! turn/steer    { threadId, expectedTurnId, input }
//! turn/interrupt { threadId, turnId }
//! thread/resume { threadId }   (after thread/unarchive when archived)
//! thread/read   { threadId, includeTurns } -> { thread: { turns } }
//! thread/fork   { threadId, beforeTurnId } -> { thread: { id } }
//! ```
//!
//! This module implements the transport plus the turn lifecycle above.
//! Deliberately NOT ported yet (TS surface is ~6,000 lines): background
//! terminals, subagent/child-thread tracking, thread history import
//! (`thread/list` scan; `thread/read` is used only to resolve a
//! rewind target), `thread/rollback` (removed by Codex in 0.156.0;
//! rewind forks with `thread/fork { beforeTurnId }` instead),
//! collaboration modes, compaction (`thread/compact/start`), MCP startup
//! status, rate-limit usage, and the `exec`/`fileChange` output deltas
//! (ignored here; they are command output, not assistant text).
//!
//! Modes: the mode preset (`approvalPolicy` + `sandbox`) is a
//! thread property sent on `thread/start` / `thread/resume` /
//! `thread/fork`. No `turn/start` sandbox shape is documented
//! or present in this codebase (`sandboxPolicy` appears
//! nowhere), so a live `set_mode` does not invent one: it
//! flags a respawn, and the next turn first kills the
//! AppServer child and `thread/resume`s the same thread in a
//! fresh process with the new preset (the Claude
//! respawn-on-mode-change pattern, using only wire shapes
//! already proven here). `providerOptions`
//! `sandbox_mode`/`approval_policy` still override the preset
//! at create/resume, so a live `set_mode` either option would
//! undo refuses naming the key (an option equal to the target
//! preset passes) instead of stamping the requested mode.
//!
//! This AppServer client is the registered default for `codex`
//! (and custom providers extending it): turn, steer, interrupt and
//! cross-process resume were proven against codex-cli 0.164 with a
//! custom provider endpoint on 2026-12-13 (dogfood loop 3). The
//! one-shot `codex exec` path in `cli.rs` remains as the spec /
//! catalog source and fallback code, no longer the registry entry.

use crate::cli::ProviderSpec;
use crate::jsonrpc::{JsonRpcIncoming, JsonRpcTransport};
use crate::process::find_binary;
use agents_core::provider::{
    AgentCapabilityFlags, AgentClient, AgentEventSink, AgentPermissionRequest,
    AgentPermissionResponse, AgentRunResult, AgentSession, AgentSessionConfig, AgentStreamEvent,
    AgentUsage, McpServerConfig, ProviderCatalog, RewindTarget,
};
use agents_core::{AgentMode, AgentsError, PersistenceHandle, Result, RuntimeInfo};
use async_trait::async_trait;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::time::{timeout, Duration};

/// `codex app-server` startup timeout budget (TS uses a 14-day request
/// timeout for the transport; turn acceptance is fast, the turn itself is
/// awaited via notifications).
const RECV_TICK_MS: u64 = 100;

/// Build the `initialize` params (TS `buildCodexAppServerInitializeParams`).
pub fn initialize_params() -> Value {
    json!({
        "clientInfo": { "name": "agents-core", "title": "agents-core", "version": "0.1.0" },
        "capabilities": { "experimentalApi": true, "mcpServerOpenaiFormElicitation": true },
    })
}

/// Build the `thread/start` params (TS `buildThreadStartRequest`, minimal
/// form: model + cwd; approval policy / sandbox come from the mode preset
/// in the full TS agent and are a follow-up here).
pub fn thread_start_params(model: Option<&str>, cwd: &str) -> Value {
    thread_start_params_for_mode(model, cwd, None)
}

/// Mode -> (approvalPolicy, sandbox), matching the one-shot argv
/// mapping in `cli::one_shot_extra_args`: the registered behaviour
/// before AppServer was non-interactive approval (`never`) with the
/// sandbox carrying the safety boundary, so registration does not
/// silently change what a mode permits. Server approval requests
/// are still surfaced as pending permissions when they occur
/// (e.g. elicitation), never auto-accepted.
pub fn mode_policy(mode: Option<&str>) -> (&'static str, &'static str) {
    match mode {
        Some("plan") => ("never", "read-only"),
        Some("full-access") => ("never", "danger-full-access"),
        _ => ("never", "workspace-write"),
    }
}

pub fn thread_start_params_for_mode(model: Option<&str>, cwd: &str, mode: Option<&str>) -> Value {
    let (approval, sandbox) = mode_policy(mode);
    let mut params = json!({
        "cwd": cwd,
        "approvalPolicy": approval,
        "sandbox": sandbox,
    });
    if let Some(model) = model {
        params["model"] = json!(model);
    }
    params
}

/// Resolved `service_tier` option: explicit `service_tier` wins;
/// legacy `fast_mode` converts (true -> "fast", false ->
/// "default"); `null` either way means unset.
pub fn codex_service_tier(options: Option<&HashMap<String, Value>>) -> Option<String> {
    if let Some(tier) = crate::common::option_value(options, "service_tier") {
        return tier.as_str().map(str::to_string);
    }
    match options.and_then(|o| o.get("fast_mode")) {
        Some(Value::Bool(true)) => Some("fast".to_string()),
        Some(Value::Bool(false)) => Some("default".to_string()),
        _ => None,
    }
}

/// AppServer thread `config` object from `providerOptions`
/// (config.toml keys, docs/custom-providers.md) merged with the
/// session MCP servers (`config.mcp_servers`). `fast_mode`
/// converts to `service_tier`; `plan_mode` folds into
/// `features.plan_mode` (an explicit `features.plan_mode` wins);
/// `null` values are unset and omitted. `None` when empty.
pub fn codex_thread_config(
    options: Option<&HashMap<String, Value>>,
    mcp_servers: Option<&HashMap<String, McpServerConfig>>,
) -> Option<Value> {
    codex_thread_config_with_thinking(options, mcp_servers, None)
}

/// [`codex_thread_config`] plus the thinking selection as
/// thread config `model_reasoning_effort` (the proven
/// `providerOptions.model_reasoning_effort` shape). An
/// explicit `model_reasoning_effort` option wins, matching
/// the provider-option override pattern; the selection fills
/// it only when the option is unset.
pub fn codex_thread_config_with_thinking(
    options: Option<&HashMap<String, Value>>,
    mcp_servers: Option<&HashMap<String, McpServerConfig>>,
    thinking_option_id: Option<&str>,
) -> Option<Value> {
    let mut config = serde_json::Map::new();
    if let Some(options) = options {
        for key in crate::common::CODEX_OPTION_KEYS {
            if matches!(*key, "fast_mode" | "plan_mode" | "service_tier") {
                continue;
            }
            if let Some(value) = crate::common::option_value(Some(options), key) {
                config.insert(key.to_string(), value.clone());
            }
        }
        if let Some(tier) = codex_service_tier(Some(options)) {
            config.insert("service_tier".to_string(), json!(tier));
        }
        if let Some(plan) = crate::common::option_value(Some(options), "plan_mode") {
            let features = config
                .entry("features".to_string())
                .or_insert_with(|| json!({}));
            if let Some(features) = features.as_object_mut() {
                features
                    .entry("plan_mode".to_string())
                    .or_insert(plan.clone());
            }
        }
    }
    if let Some(thinking) = thinking_option_id.filter(|id| !id.trim().is_empty()) {
        config
            .entry("model_reasoning_effort".to_string())
            .or_insert_with(|| json!(thinking));
    }
    if let Some(servers) = mcp_servers {
        if !servers.is_empty() {
            config.insert(
                "mcp_servers".to_string(),
                agents_core::provider::mcp_servers_codex_config(servers),
            );
        }
    }
    if config.is_empty() {
        None
    } else {
        Some(Value::Object(config))
    }
}

/// Apply `providerOptions` to thread/start|resume|fork params:
/// `approval_policy` / `sandbox_mode` override the mode preset's
/// top-level `approvalPolicy` / `sandbox`, and the merged thread
/// `config` (options + MCP servers) rides along.
pub fn apply_codex_options(
    params: &mut Value,
    options: Option<&HashMap<String, Value>>,
    mcp_servers: Option<&HashMap<String, McpServerConfig>>,
) {
    apply_codex_options_with_thinking(params, options, mcp_servers, None)
}

/// [`apply_codex_options`] plus the thinking selection in
/// the thread `config` (see
/// [`codex_thread_config_with_thinking`]).
pub fn apply_codex_options_with_thinking(
    params: &mut Value,
    options: Option<&HashMap<String, Value>>,
    mcp_servers: Option<&HashMap<String, McpServerConfig>>,
    thinking_option_id: Option<&str>,
) {
    if let Some(approval) = crate::common::option_value(options, "approval_policy") {
        params["approvalPolicy"] = approval.clone();
    }
    if let Some(sandbox) = crate::common::option_value(options, "sandbox_mode") {
        params["sandbox"] = sandbox.clone();
    }
    if let Some(config) =
        codex_thread_config_with_thinking(options, mcp_servers, thinking_option_id)
    {
        params["config"] = config;
    }
}

/// Effective `model_reasoning_effort` actually sent: the
/// explicit option when set, else the thinking selection.
pub fn codex_effective_reasoning_effort(
    options: Option<&HashMap<String, Value>>,
    thinking_option_id: Option<&str>,
) -> Option<String> {
    crate::common::option_value(options, "model_reasoning_effort")
        .and_then(|v| v.as_str())
        .map(str::to_string)
        .or_else(|| {
            thinking_option_id
                .filter(|id| !id.trim().is_empty())
                .map(str::to_string)
        })
}

/// Custom OpenAI-compatible endpoint from the provider `env`
/// (docs/custom-providers.md "Codex with a custom
/// OpenAI-compatible endpoint"): `OPENAI_BASE_URL` maps into
/// thread `config.model_provider` / `config.model_providers`
/// under the generated key `agents-core:<provider-id>`, because Codex
/// reads provider routing from config rather than from
/// `OPENAI_BASE_URL` alone. `base_url` gains a trailing `/v1`
/// when missing; `env_key`/`requires_openai_auth: false` are set
/// only when `OPENAI_API_KEY` is present and non-empty. `None`
/// when no (or an empty) `OPENAI_BASE_URL` is configured.
pub fn codex_endpoint_config(
    provider_id: &str,
    label: &str,
    env: &HashMap<String, String>,
) -> Option<Value> {
    let base_url = env.get("OPENAI_BASE_URL")?.trim().trim_end_matches('/');
    if base_url.is_empty() {
        return None;
    }
    let base_url = if base_url.ends_with("/v1") {
        base_url.to_string()
    } else {
        format!("{base_url}/v1")
    };
    let key = format!("agents-core:{provider_id}");
    let mut provider = serde_json::Map::new();
    provider.insert("name".to_string(), json!(label));
    provider.insert("base_url".to_string(), json!(base_url));
    provider.insert("wire_api".to_string(), json!("responses"));
    if env
        .get("OPENAI_API_KEY")
        .is_some_and(|key| !key.trim().is_empty())
    {
        provider.insert("env_key".to_string(), json!("OPENAI_API_KEY"));
        provider.insert("requires_openai_auth".to_string(), json!(false));
    }
    let mut config = serde_json::Map::new();
    config.insert("model_provider".to_string(), json!(key.clone()));
    config.insert(
        "model_providers".to_string(),
        json!({ key: Value::Object(provider) }),
    );
    Some(Value::Object(config))
}

/// Merge the endpoint config (above) into thread/start|resume|
/// fork params, preserving the `providerOptions`/MCP `config`
/// [`apply_codex_options`] already placed there.
pub fn apply_codex_endpoint(
    params: &mut Value,
    provider_id: &str,
    label: &str,
    env: &HashMap<String, String>,
) {
    let Some(endpoint) = codex_endpoint_config(provider_id, label, env) else {
        return;
    };
    let config = params
        .as_object_mut()
        .expect("thread params are an object")
        .entry("config".to_string())
        .or_insert_with(|| json!({}));
    if let (Some(config), Some(endpoint)) = (config.as_object_mut(), endpoint.as_object()) {
        for (key, value) in endpoint {
            config.insert(key.clone(), value.clone());
        }
    }
}

/// Build `thread/resume` params: the mode preset's
/// `approvalPolicy`/`sandbox` (same shape `thread/start`
/// carries, and the shape `providerOptions` overrides already
/// wrote here), then options + endpoint config. Used by
/// cross-process resume and by the mode-change respawn, so a
/// resumed thread always runs under the requested mode instead
/// of whatever the thread was created with.
pub fn thread_resume_params(
    thread_id: &str,
    mode: Option<&str>,
    options: Option<&HashMap<String, Value>>,
    mcp_servers: Option<&HashMap<String, McpServerConfig>>,
    provider_id: &str,
    label: &str,
    env: &HashMap<String, String>,
) -> Value {
    thread_resume_params_with_thinking(
        thread_id,
        mode,
        options,
        mcp_servers,
        provider_id,
        label,
        env,
        None,
    )
}

/// [`thread_resume_params`] plus the thinking selection in
/// the thread `config`, so a resumed/respawned thread keeps
/// the selected reasoning effort.
#[allow(clippy::too_many_arguments)]
pub fn thread_resume_params_with_thinking(
    thread_id: &str,
    mode: Option<&str>,
    options: Option<&HashMap<String, Value>>,
    mcp_servers: Option<&HashMap<String, McpServerConfig>>,
    provider_id: &str,
    label: &str,
    env: &HashMap<String, String>,
    thinking_option_id: Option<&str>,
) -> Value {
    let (approval, sandbox) = mode_policy(mode);
    let mut params = json!({
        "threadId": thread_id,
        "approvalPolicy": approval,
        "sandbox": sandbox,
    });
    apply_codex_options_with_thinking(&mut params, options, mcp_servers, thinking_option_id);
    apply_codex_endpoint(&mut params, provider_id, label, env);
    params
}

/// Approval-style server requests the client can surface as a
/// pending permission instead of declining outright.
pub fn is_approval_request(method: &str) -> bool {
    matches!(
        method,
        "item/commandExecution/requestApproval"
            | "item/fileChange/requestApproval"
            | "execCommandApproval"
            | "applyPatchApproval"
    )
}

/// The AppServer `decision` answering one approval request,
/// validated before the pending request is removed.
/// `selectedActionId` names no Codex approval action (the
/// response shapes generated by `codex app-server
/// generate-json-schema` carry only `decision`), so it
/// refuses. A deny `message` is deliverable only on the
/// legacy `execCommandApproval`/`applyPatchApproval`
/// requests, whose `ReviewDecision` has a
/// `denied: { rejection }` variant; the current
/// `item/*/requestApproval` decisions are the bare
/// `accept`/`decline` enum with no message field, so a
/// message there refuses instead of being acked and dropped.
/// `method` is the pending request's server-request method
/// (`None` when no pending entry proves it).
fn codex_permission_decision(
    provider: &str,
    method: Option<&str>,
    response: &AgentPermissionResponse,
) -> Result<Value> {
    let (approve, selected, message) = crate::common::permission_response_fields(response);
    if selected.is_some() {
        return Err(crate::common::undeliverable_permission_field(
            provider,
            "selectedActionId",
        ));
    }
    if approve {
        return Ok(json!("accept"));
    }
    match message {
        None => Ok(json!("decline")),
        Some(message) if matches!(method, Some("execCommandApproval" | "applyPatchApproval")) => {
            Ok(json!({ "denied": { "rejection": message } }))
        }
        Some(_) => Err(crate::common::undeliverable_permission_field(
            provider, "message",
        )),
    }
}

/// Final assistant text from a turn/completed payload's items, used
/// when no agentMessage deltas were streamed.
pub fn completed_turn_text(params: &Value) -> String {
    let mut text = String::new();
    if let Some(items) = params
        .get("turn")
        .and_then(|t| t.get("items"))
        .and_then(|i| i.as_array())
    {
        for item in items {
            if item.get("type").and_then(|v| v.as_str()) == Some("agentMessage") {
                if let Some(t) = item.get("text").and_then(|v| v.as_str()) {
                    text.push_str(t);
                }
            }
        }
    }
    text
}

/// Usage from a thread/tokenUsage/updated notification (`last`).
pub fn usage_from_token_notification(params: &Value) -> Option<AgentUsage> {
    let last = params.get("tokenUsage")?.get("last")?;
    Some(AgentUsage {
        input_tokens: last.get("inputTokens").and_then(|v| v.as_u64()),
        cached_input_tokens: last.get("cachedInputTokens").and_then(|v| v.as_u64()),
        output_tokens: last.get("outputTokens").and_then(|v| v.as_u64()),
        ..Default::default()
    })
}

/// Build the `turn/start` params (TS `buildTurnStartParams`, minimal form).
pub fn turn_start_params(
    thread_id: &str,
    prompt: &str,
    model: Option<&str>,
    effort: Option<&str>,
    cwd: &str,
) -> Value {
    turn_start_params_with_tier(thread_id, prompt, model, effort, cwd, None)
}

/// `turn/start` params with the resolved `service_tier` option
/// (`serviceTier`); unset keeps the historical "default".
pub fn turn_start_params_with_tier(
    thread_id: &str,
    prompt: &str,
    model: Option<&str>,
    effort: Option<&str>,
    cwd: &str,
    service_tier: Option<&str>,
) -> Value {
    let mut params = json!({
        "threadId": thread_id,
        "input": [{ "type": "text", "text": prompt }],
        "serviceTier": service_tier.unwrap_or("default"),
        "cwd": cwd,
    });
    if let Some(model) = model {
        params["model"] = json!(model);
    }
    if let Some(effort) = effort {
        params["effort"] = json!(effort);
    }
    params
}

/// Native turn id from a turn/start result or turn/* notification.
/// Real AppServer nests it as `{ turn: { id, status, ... } }`; the
/// flat `turnId` form is kept for older/mock shapes.
pub fn native_turn_id(params: &Value) -> Option<String> {
    // Over-cap reads as absent (no error channel here): the
    // id is retained for the turn and echoed in
    // turn/interrupt / turn/steer, so a frame-sized one must
    // never be stored; completion matching then falls back
    // to the thread check.
    params
        .get("turn")
        .and_then(|t| t.get("id"))
        .and_then(|v| v.as_str())
        .or_else(|| params.get("turnId").and_then(|v| v.as_str()))
        .or_else(|| params.get("turn_id").and_then(|v| v.as_str()))
        .filter(|id| agents_core::provider_id_within_cap(id))
        .map(str::to_string)
}

/// Does a `turn/completed` belong to this turn? A stale
/// completion from a previous (interrupted) turn must never
/// settle the next turn: when both the expected native id and
/// the completion's id are known they must match, and the
/// thread must be ours when present.
pub fn completion_matches(params: &Value, thread_id: &str, native: Option<&str>) -> bool {
    if let Some(thread) = params.get("threadId").and_then(|v| v.as_str()) {
        if thread != thread_id {
            return false;
        }
    }
    match (native, native_turn_id(params)) {
        (Some(expected), Some(actual)) => expected == actual,
        _ => true,
    }
}

/// Terminal outcome of a `turn/completed` notification,
/// mapped explicitly from `turn.status`: only `completed`
/// is success, `interrupted` cancels, `failed` fails with
/// the reported error, and a missing / non-string / unknown
/// status (including `inProgress` on a completed frame)
/// fails naming the value instead of settling as fake
/// success.
#[derive(Debug, PartialEq, Eq)]
enum TurnOutcome {
    Completed,
    Interrupted,
    Failed(String),
}

fn turn_outcome(params: &Value) -> TurnOutcome {
    let turn = params.get("turn");
    let status = turn.and_then(|t| t.get("status"));
    match status.and_then(|v| v.as_str()) {
        Some("completed") => TurnOutcome::Completed,
        Some("interrupted") => TurnOutcome::Interrupted,
        Some("failed") => TurnOutcome::Failed(
            turn.and_then(|t| t.get("error"))
                .and_then(|e| e.get("message"))
                .and_then(|v| v.as_str())
                .unwrap_or("Codex turn failed")
                .to_string(),
        ),
        Some(_) => TurnOutcome::Failed(format!(
            "turn ended with unknown status: {}",
            crate::common::bound_terminal_value(status)
        )),
        None => TurnOutcome::Failed(format!(
            "turn ended without a valid status: {}",
            crate::common::bound_terminal_value(status)
        )),
    }
}

/// Error message when a turn/completed notification reports
/// a failed (or unclassifiable) turn, else None.
pub fn turn_failure(params: &Value) -> Option<String> {
    match turn_outcome(params) {
        TurnOutcome::Failed(message) => Some(message),
        TurnOutcome::Completed | TurnOutcome::Interrupted => None,
    }
}

/// A Codex AppServer client. Built from the CLI `ProviderSpec` so
/// custom providers extending `codex` keep their id, binary,
/// extra args (global codex options, placed before `app-server`),
/// env (e.g. CODEX_HOME) and model catalog.
pub struct CodexClient {
    id: String,
    label: String,
    /// Resolved at construction; re-resolved while missing
    /// (installed since; bare-name misses negative-cached
    /// briefly) at is_available/create/resume.
    binary: crate::common::BinarySlot,
    binary_name: String,
    args: Vec<String>,
    env: HashMap<String, String>,
    models: Vec<agents_core::provider::AgentModelDefinition>,
    models_configured: bool,
    modes: Vec<AgentMode>,
}

/// Spawn one AppServer child and run the initialize handshake.
/// Shared by session create/resume and the mode-change respawn.
async fn spawn_initialized(
    binary: &std::path::Path,
    args: &[String],
    cwd: &str,
    provider_id: &str,
    env: &HashMap<String, String>,
) -> Result<(
    Arc<JsonRpcTransport>,
    crate::transport_channel::ByteBoundedReceiver<JsonRpcIncoming>,
)> {
    let (transport, mut incoming) =
        JsonRpcTransport::spawn_with_env(binary, args, cwd, provider_id, env).await?;
    // Drain setup-phase incoming so a flooding child cannot
    // fill the bounded channel and strand the response.
    let initialized = crate::jsonrpc::drain_while(
        &mut incoming,
        transport.request_timeout("initialize", initialize_params(), crate::SETUP_RPC_TIMEOUT),
    )
    .await;
    if let Err(e) = initialized {
        transport.kill_child();
        return Err(e);
    }
    // Real AppServer (verified codex-cli 0.164) expects the
    // `initialized` notification before thread/* requests.
    if let Err(e) = transport.notify("initialized", json!({})).await {
        transport.kill_child();
        return Err(e);
    }
    Ok((transport, incoming))
}

impl CodexClient {
    // new() scans PATH/env for the provider binary; Default would hide that.
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        let spec = crate::cli::builtin_specs()
            .into_iter()
            .find(|s| s.base_id == "codex")
            .expect("codex spec exists");
        Self::from_spec(spec)
    }

    pub fn from_spec(spec: ProviderSpec) -> Self {
        let mut args = spec.extra_args.clone();
        args.push("app-server".to_string());
        CodexClient {
            id: spec.id.to_string(),
            label: spec.label.to_string(),
            binary: crate::common::BinarySlot::new(find_binary(&spec.binary), &spec.binary),
            binary_name: spec.binary.to_string(),
            args,
            env: spec.env.clone(),
            models: spec.models.clone(),
            models_configured: spec.models_configured,
            modes: if spec.modes.is_empty() {
                crate::cli::builtin_modes("codex")
            } else {
                spec.modes.clone()
            },
        }
    }

    /// Build a client around an explicit command (tests use a mock script).
    pub fn with_command(binary: PathBuf, args: Vec<String>) -> Self {
        CodexClient {
            id: "codex".to_string(),
            label: "Codex".to_string(),
            binary_name: binary.to_string_lossy().to_string(),
            binary: crate::common::BinarySlot::resolved(binary),
            args,
            env: HashMap::new(),
            models: Vec::new(),
            models_configured: false,
            modes: crate::cli::builtin_modes("codex"),
        }
    }

    pub fn binary_path(&self) -> Option<PathBuf> {
        crate::common::resolve_binary(&self.binary, &self.binary_name)
    }

    async fn spawn_initialized(
        &self,
        config: &AgentSessionConfig,
    ) -> Result<(
        Arc<JsonRpcTransport>,
        crate::transport_channel::ByteBoundedReceiver<JsonRpcIncoming>,
    )> {
        let binary =
            crate::common::resolve_binary(&self.binary, &self.binary_name).ok_or_else(|| {
                AgentsError::ProviderUnavailable(format!(
                    "provider '{}' CLI binary '{}' not found on PATH",
                    self.id, self.binary_name
                ))
            })?;
        spawn_initialized(&binary, &self.args, &config.cwd, &self.id, &self.env).await
    }

    fn session(
        &self,
        config: &AgentSessionConfig,
        thread_id: String,
        transport: Arc<JsonRpcTransport>,
        incoming: crate::transport_channel::ByteBoundedReceiver<JsonRpcIncoming>,
    ) -> Arc<CodexSession> {
        Arc::new(CodexSession {
            provider_id: self.id.clone(),
            label: self.label.clone(),
            env: self.env.clone(),
            modes: self.modes.clone(),
            binary: crate::common::resolve_binary(&self.binary, &self.binary_name)
                .unwrap_or_default(),
            args: self.args.clone(),
            thread_id: Mutex::new(thread_id),
            transport: Arc::new(Mutex::new(transport)),
            respawn_needed: AtomicBool::new(false),
            incoming: Arc::new(Mutex::new(Some(incoming))),
            cancelled: AtomicBool::new(false),
            interrupt_epoch: crate::common::InterruptEpoch::new(),
            closed: Arc::new(AtomicBool::new(false)),
            active_turn_id: Arc::new(Mutex::new(None)),
            native_turn_id: Arc::new(Mutex::new(None)),
            turn_counter: AtomicU64::new(0),
            model: Mutex::new(
                config
                    .model
                    .clone()
                    .or_else(|| crate::common::default_model(&self.models)),
            ),
            default_model: crate::common::default_model(&self.models),
            mode: Mutex::new(config.mode_id.clone().unwrap_or_else(|| "auto".to_string())),
            cwd: config.cwd.clone(),
            pending_permissions: crate::common::PendingPermissions::new(),
            mcp_servers: config.mcp_servers.clone(),
            provider_options: config.provider_options.clone(),
            thinking_option_id: Mutex::new(config.thinking_option_id.clone()),
        })
    }

    async fn create_inner(&self, config: &AgentSessionConfig) -> Result<Arc<CodexSession>> {
        crate::common::validate_provider_options(
            "codex",
            &self.id,
            config.provider_options.as_ref(),
        )?;
        self.validate_system_prompt(config.system_prompt.as_deref())?;
        self.validate_mcp_servers(config.mcp_servers.as_ref())?;
        self.validate_thinking_option(
            config.thinking_option_id.as_deref(),
            config.model.as_deref(),
            Some(&crate::common::models_catalog(&self.models)),
        )?;
        crate::common::validate_mode(&self.id, &self.modes, config.mode_id.as_deref())?;
        crate::common::validate_model_not_blank(&self.id, config.model.as_deref())?;
        let (transport, mut incoming) = self.spawn_initialized(config).await?;
        let mut params = thread_start_params_for_mode(
            config.model.as_deref(),
            &config.cwd,
            config.mode_id.as_deref(),
        );
        apply_codex_options_with_thinking(
            &mut params,
            config.provider_options.as_ref(),
            config.mcp_servers.as_ref(),
            config.thinking_option_id.as_deref(),
        );
        apply_codex_endpoint(&mut params, &self.id, &self.label, &self.env);
        let started = crate::jsonrpc::drain_while(
            &mut incoming,
            transport.request_timeout("thread/start", params, crate::SETUP_RPC_TIMEOUT),
        )
        .await;
        let started = match started {
            Ok(v) => v,
            Err(e) => {
                transport.kill_child();
                return Err(e);
            }
        };
        // Byte cap beside the presence check: retained,
        // persisted, and echoed in every thread/* request.
        let thread_id = match crate::common::capped_provider_id(
            started.get("thread").and_then(|t| t.get("id")),
            &self.id,
            "AppServer thread/start thread id",
        ) {
            Ok(Some(id)) => id.to_string(),
            Ok(None) => {
                transport.kill_child();
                return Err(AgentsError::provider(
                    &self.id,
                    "AppServer thread/start gave no thread id",
                ));
            }
            Err(e) => {
                transport.kill_child();
                return Err(e);
            }
        };
        Ok(self.session(config, thread_id, transport, incoming))
    }
}

/// Single capability constructor: client and session advertise
/// the same flags (dynamic modes via respawn + thread/resume
/// on the next turn, never a turn/start field).
fn codex_caps() -> &'static AgentCapabilityFlags {
    static CAPS: std::sync::OnceLock<AgentCapabilityFlags> = std::sync::OnceLock::new();
    CAPS.get_or_init(|| AgentCapabilityFlags {
        supports_session_persistence: true,
        supports_dynamic_modes: true,
        supports_reasoning_stream: true,
        // No proven AppServer system/developer prompt shape
        // is wired in-tree: reject, never silently drop.
        supports_system_prompt: Some(false),
        // Thinking selection rides thread config
        // `model_reasoning_effort` on start/resume/fork; a
        // live change respawns + thread/resumes.
        supports_thinking_option: Some(true),
        // Known option set rides thread config / turn tier;
        // unknown/ill-typed keys reject key-specific.
        supports_provider_options: Some(true),
        // Rewind via `thread/fork { beforeTurnId }`, proven
        // against codex-cli 0.164 on 2026-12-13 (alpha kept,
        // beta cut; first-turn cut forks an empty thread).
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
    })
}

#[async_trait]
impl AgentClient for CodexClient {
    fn provider(&self) -> &str {
        &self.id
    }

    fn capabilities(&self) -> &AgentCapabilityFlags {
        codex_caps()
    }

    fn validate_provider_options(&self, options: Option<&HashMap<String, Value>>) -> Result<()> {
        crate::common::validate_provider_options("codex", &self.id, options)
    }

    fn validate_set_mode(
        &self,
        mode_id: &str,
        options: Option<&HashMap<String, Value>>,
    ) -> Result<()> {
        crate::common::validate_set_mode_overrides(&self.id, "codex", mode_id, options)
    }

    fn validate_mcp_servers(
        &self,
        servers: Option<&HashMap<String, McpServerConfig>>,
    ) -> Result<()> {
        // Thread config carries stdio + http url only; sse,
        // headers, and alwaysLoad have no proven Codex key
        // in-tree and reject key-specific, never drop.
        agents_core::provider::validate_mcp_servers_for_format(
            &self.id,
            agents_core::provider::McpServerFormat::Codex,
            servers,
        )
    }

    async fn create_session(&self, config: &AgentSessionConfig) -> Result<Arc<dyn AgentSession>> {
        Ok(self.create_inner(config).await?)
    }

    async fn resume_session(
        &self,
        handle: &PersistenceHandle,
        overrides: &AgentSessionConfig,
    ) -> Result<Arc<dyn AgentSession>> {
        // Resume must not create an orphan thread first (drift found
        // against the real CLI): spawn + initialize, then thread/resume
        // the persisted thread directly, unarchiving first when needed.
        crate::common::validate_provider_options(
            "codex",
            &self.id,
            overrides.provider_options.as_ref(),
        )?;
        self.validate_system_prompt(overrides.system_prompt.as_deref())?;
        self.validate_mcp_servers(overrides.mcp_servers.as_ref())?;
        self.validate_thinking_option(
            overrides.thinking_option_id.as_deref(),
            overrides.model.as_deref(),
            Some(&crate::common::models_catalog(&self.models)),
        )?;
        crate::common::validate_mode(&self.id, &self.modes, overrides.mode_id.as_deref())?;
        crate::common::validate_model_not_blank(&self.id, overrides.model.as_deref())?;
        // Foreign/blank handles are stale before any spawn:
        // resuming another provider's thread id (or a blank
        // one) must fall back fresh, not thread/resume it.
        let thread_id =
            crate::common::resume_handle_id(&self.id, Some("codex"), "Codex", handle, false)?;
        let (transport, mut incoming) = self.spawn_initialized(overrides).await?;
        let resume_params = thread_resume_params_with_thinking(
            &thread_id,
            overrides.mode_id.as_deref(),
            overrides.provider_options.as_ref(),
            overrides.mcp_servers.as_ref(),
            &self.id,
            &self.label,
            &self.env,
            overrides.thinking_option_id.as_deref(),
        );
        let resumed = crate::jsonrpc::drain_while(
            &mut incoming,
            transport.request_timeout(
                "thread/resume",
                resume_params.clone(),
                crate::SETUP_RPC_TIMEOUT,
            ),
        )
        .await;
        if resumed.is_err() {
            let _ = crate::jsonrpc::drain_while(
                &mut incoming,
                transport.request_timeout(
                    "thread/unarchive",
                    json!({ "threadId": thread_id }),
                    crate::SETUP_RPC_TIMEOUT,
                ),
            )
            .await;
            // Only a definitive gone-thread is stale (fresh
            // fallback); auth/config errors propagate.
            crate::jsonrpc::drain_while(
                &mut incoming,
                transport.request_raw_timeout(
                    "thread/resume",
                    resume_params,
                    crate::SETUP_RPC_TIMEOUT,
                ),
            )
            .await
            .map_err(|e| {
                transport.kill_child();
                crate::common::resume_rpc_error(&self.id, &e)
            })?;
        }
        Ok(self.session(overrides, thread_id, transport, incoming))
    }

    async fn fetch_catalog(&self) -> Result<ProviderCatalog> {
        Ok(ProviderCatalog {
            models: self.models.clone(),
            modes: self.modes.clone(),
            default_mode_id: Some("auto".into()),
            // The static list (gpt-5) is not provider-confirmed
            // complete; only explicit user-configured models are.
            incomplete: Some(!self.models_configured),
        })
    }

    async fn is_available(&self) -> bool {
        crate::common::resolve_binary(&self.binary, &self.binary_name).is_some()
    }
}

/// One Codex AppServer session (one thread).
pub struct CodexSession {
    provider_id: String,
    /// Provider label + env, for the custom-endpoint thread
    /// config re-applied on fork (see `codex_endpoint_config`).
    label: String,
    env: HashMap<String, String>,
    modes: Vec<AgentMode>,
    /// Spawn identity for the mode-change respawn.
    binary: PathBuf,
    args: Vec<String>,
    thread_id: Mutex<String>,
    /// Swapped by the mode-change respawn (next turn).
    transport: Arc<Mutex<Arc<JsonRpcTransport>>>,
    /// `set_mode`/`set_thinking_option` changed the mode or
    /// reasoning effort: respawn + `thread/resume` with the
    /// new preset/config before the next turn.
    respawn_needed: AtomicBool,
    incoming: Arc<Mutex<Option<crate::transport_channel::ByteBoundedReceiver<JsonRpcIncoming>>>>,
    cancelled: AtomicBool,
    interrupt_epoch: crate::common::InterruptEpoch,
    closed: Arc<AtomicBool>,
    active_turn_id: Arc<Mutex<Option<String>>>,
    native_turn_id: Arc<Mutex<Option<String>>>,
    turn_counter: AtomicU64,
    model: Mutex<Option<String>>,
    /// Catalog default a clear (`set_model(None)`) returns
    /// to, matching create/resume with no model; `None`
    /// means AppServer's own default (no `model` on
    /// `turn/start`).
    default_model: Option<String>,
    mode: Mutex<String>,
    cwd: String,
    /// Server approval requests awaiting respond_to_permission,
    /// keyed by the permission request id we surface.
    pending_permissions: crate::common::PendingPermissions<(Value, AgentPermissionRequest)>,
    /// Session MCP servers from creation/resume, re-applied to the
    /// forked thread on rewind (fork config inheritance is not
    /// documented, so pass them explicitly like thread/start).
    mcp_servers: Option<HashMap<String, McpServerConfig>>,
    /// Merged `providerOptions` from creation/resume, re-applied
    /// to forked threads and the turn `serviceTier`.
    provider_options: Option<HashMap<String, Value>>,
    /// Thinking selection from creation/resume or a live
    /// `set_thinking_option`, re-applied as thread config
    /// `model_reasoning_effort` on resume/fork (explicit
    /// option wins).
    thinking_option_id: Mutex<Option<String>>,
}

impl CodexSession {
    fn transport(&self) -> Arc<JsonRpcTransport> {
        self.transport.lock().unwrap().clone()
    }

    fn timeline_event(&self, turn_id: &str, kind: agents_core::TimelineKind) -> AgentStreamEvent {
        crate::common::timeline_event(&self.provider_id, turn_id, kind)
    }

    /// Idle control-plane request with a deadline: drain and
    /// discard queued incoming while awaiting, so an idle flood
    /// filling the bounded channel cannot strand the response
    /// behind it. The deadline is `request_timeout`'s
    /// response-wait deadline, never a `timeout()` around the
    /// whole request: dropping the send future mid-frame would
    /// leave a partial line in the pipe and corrupt the next
    /// frame (the send has its own no-progress deadline, which
    /// kills the child). During a turn `run` holds the receiver
    /// and drains it, so go direct. The receiver is restored on
    /// every outcome, timeout included.
    async fn request_draining(
        &self,
        method: &str,
        params: Value,
        limit: Duration,
    ) -> Result<Value> {
        let transport = self.transport();
        // Restore-posture guard: aborting the idle request
        // returns the receiver instead of wedging the session.
        let mut incoming = crate::common::ReceiverGuard::take_restore(&self.incoming);
        let result = match incoming.as_mut() {
            Some(rx) => {
                crate::jsonrpc::drain_while(rx, transport.request_timeout(method, params, limit))
                    .await
            }
            None => transport.request_timeout(method, params, limit).await,
        };
        if let Some(incoming) = incoming.as_mut() {
            incoming.restore();
        }
        result
    }

    /// Mode/thinking-change respawn (Claude pattern): kill the AppServer
    /// child first so the thread has one owner, spawn a fresh
    /// process, and `thread/resume` the same thread with the
    /// new mode preset. The caller (`run`) already holds the
    /// old incoming receiver, so no other turn can be running.
    /// On failure the old child is already gone and the new
    /// one is killed too: `is_dead` evicts the session and the
    /// orchestrator resumes the thread (with the persisted new
    /// mode) in a fresh process instead of reusing a session
    /// whose mode is fiction.
    async fn respawn_for_mode_change(
        &self,
    ) -> Result<crate::transport_channel::ByteBoundedReceiver<JsonRpcIncoming>> {
        self.transport().kill_child();
        self.pending_permissions.clear();
        *self.native_turn_id.lock().unwrap() = None;
        let (transport, mut incoming) = spawn_initialized(
            &self.binary,
            &self.args,
            &self.cwd,
            &self.provider_id,
            &self.env,
        )
        .await?;
        let thread_id = self.thread_id.lock().unwrap().clone();
        let params = thread_resume_params_with_thinking(
            &thread_id,
            Some(&self.mode.lock().unwrap().clone()),
            self.provider_options.as_ref(),
            self.mcp_servers.as_ref(),
            &self.provider_id,
            &self.label,
            &self.env,
            self.thinking_option_id.lock().unwrap().as_deref(),
        );
        let resumed = crate::jsonrpc::drain_while(
            &mut incoming,
            transport.request_timeout("thread/resume", params.clone(), crate::SETUP_RPC_TIMEOUT),
        )
        .await;
        if resumed.is_err() {
            let _ = crate::jsonrpc::drain_while(
                &mut incoming,
                transport.request_timeout(
                    "thread/unarchive",
                    json!({ "threadId": thread_id }),
                    crate::SETUP_RPC_TIMEOUT,
                ),
            )
            .await;
            if let Err(e) = crate::jsonrpc::drain_while(
                &mut incoming,
                transport.request_timeout("thread/resume", params, crate::SETUP_RPC_TIMEOUT),
            )
            .await
            {
                transport.kill_child();
                // Adopt the dead transport so is_dead reports
                // this session, not the already-killed old one
                // by accident of ordering.
                *self.transport.lock().unwrap() = transport;
                return Err(e);
            }
        }
        // Close raced the respawn (spawn/initialize/resume
        // awaits): its kill reached only the old transport,
        // so publishing now would resurrect a successor in a
        // closed session and the turn would proceed to
        // turn/start. Group-kill the successor and refuse;
        // dropping it afterwards is a second group kill on
        // the still-unreaped pid (transport Drop), which is
        // safe. `run` rechecks again before turn/start for
        // a close landing after this check.
        if self.closed.load(Ordering::SeqCst) {
            transport.kill_child();
            return Err(AgentsError::provider(
                &self.provider_id,
                "session is closed",
            ));
        }
        *self.transport.lock().unwrap() = transport;
        self.respawn_needed.store(false, Ordering::SeqCst);
        Ok(incoming)
    }
}

#[async_trait]
impl AgentSession for CodexSession {
    fn provider(&self) -> &str {
        &self.provider_id
    }

    fn id(&self) -> Option<String> {
        Some(self.thread_id.lock().unwrap().clone())
    }

    fn capabilities(&self) -> &AgentCapabilityFlags {
        codex_caps()
    }

    async fn run(&self, prompt: &str, events: &AgentEventSink) -> Result<AgentRunResult> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(AgentsError::provider(
                &self.provider_id,
                "session is closed",
            ));
        }
        // Claim the turn slot (the incoming receiver) before
        // resetting `cancelled`/ids: a concurrent run must not
        // disturb the turn in flight or its active marker.
        // Abandon-posture guard: aborting the turn future
        // marks the session dead (closed + child killed +
        // active/pending cleared) instead of dropping the
        // receiver and wedging the slot empty.
        let interrupt_epoch = self.interrupt_epoch.capture();
        let abandon_transport = self.transport.clone();
        let abandon_pending = self.pending_permissions.clone();
        let abandon_closed = self.closed.clone();
        let abandon_active = self.active_turn_id.clone();
        let abandon_native = self.native_turn_id.clone();
        let mut incoming =
            match crate::common::ReceiverGuard::take_abandon(&self.incoming, move || {
                abandon_closed.store(true, Ordering::SeqCst);
                *abandon_active
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
                *abandon_native
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
                let transport = abandon_transport
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .clone();
                for (_, (id, _)) in abandon_pending.drain() {
                    transport.respond_detached(id, json!({ "decision": "decline" }));
                }
                transport.kill_child();
            }) {
                Some(incoming) => incoming,
                None => {
                    return Err(AgentsError::provider(
                        &self.provider_id,
                        "AppServer session already has a running turn",
                    ));
                }
            };
        self.cancelled.store(false, Ordering::SeqCst);
        let turn_no = self.turn_counter.fetch_add(1, Ordering::SeqCst) + 1;
        let turn_id = crate::unique_turn_id("codex", turn_no);
        *self.active_turn_id.lock().unwrap() = Some(turn_id.clone());
        *self.native_turn_id.lock().unwrap() = None;
        let _ = events.send(AgentStreamEvent::TurnStarted {
            provider: self.provider_id.clone(),
            turn_id: Some(turn_id.clone()),
        });
        if self.respawn_needed.load(Ordering::SeqCst) {
            match self.respawn_for_mode_change().await {
                Ok(new_incoming) => incoming.replace(new_incoming),
                Err(e) => {
                    incoming.restore();
                    *self.active_turn_id.lock().unwrap() = None;
                    let _ = events.send(AgentStreamEvent::TurnFailed {
                        provider: self.provider_id.clone(),
                        error: e.to_string(),
                        code: None,
                        turn_id: Some(turn_id),
                    });
                    return Err(e);
                }
            }
        }
        // Close raced the respawn (or landed after its
        // publish recheck): never send turn/start into a
        // closed session. Group-kill the successor close's
        // own kill may have missed, restore the receiver /
        // active marker like the respawn-failure path, and
        // settle as a failed (closed) turn. The `cancelled`
        // close set is left standing.
        if self.closed.load(Ordering::SeqCst) {
            self.transport().kill_child();
            incoming.restore();
            *self.active_turn_id.lock().unwrap() = None;
            let error = AgentsError::provider(&self.provider_id, "session is closed");
            let _ = events.send(AgentStreamEvent::TurnFailed {
                provider: self.provider_id.clone(),
                error: error.to_string(),
                code: None,
                turn_id: Some(turn_id),
            });
            return Err(error);
        }
        // Interrupt landed during setup (claim / mode-change
        // respawn): settle canceled without sending
        // turn/start, instead of starting the turn and only
        // then interrupting it. Restore the receiver and
        // clear the active marker like the closed path.
        if self.interrupt_epoch.changed_since(interrupt_epoch) {
            incoming.restore();
            *self.active_turn_id.lock().unwrap() = None;
            *self.native_turn_id.lock().unwrap() = None;
            let _ = events.send(AgentStreamEvent::TurnCanceled {
                provider: self.provider_id.clone(),
                reason: "cancelled".into(),
                turn_id: Some(turn_id),
            });
            return Ok(AgentRunResult {
                session_id: self.thread_id.lock().unwrap().clone(),
                final_text: String::new(),
                usage: None,
                timeline_count: 0,
                canceled: true,
                error: None,
                code: None,
            });
        }
        let thread_id = self.thread_id.lock().unwrap().clone();
        let model = self.model.lock().unwrap().clone();
        // Turn acceptance runs concurrently with incoming
        // processing below: an idle flood fills the bounded
        // channel and the reader stops before dispatching the
        // acceptance response behind it, so awaiting acceptance
        // without consuming incoming hangs the turn before it
        // starts (loop 15 residual). Discarding pre-acceptance
        // traffic is not safe either — deltas, approvals and
        // even turn/completed may precede the response — so the
        // loop handles incoming while acceptance is pending and
        // stashes an early completion. Acceptance failure
        // restores the receiver and clears the active turn so
        // the session stays usable instead of bricking on
        // "already has a running turn" (and the reader killing
        // the child when the dropped receiver is noticed).
        let transport = self.transport();
        let mut acceptance = Some(Box::pin(transport.request(
            "turn/start",
            turn_start_params_with_tier(
                &thread_id,
                prompt,
                model.as_deref(),
                None,
                &self.cwd,
                codex_service_tier(self.provider_options.as_ref()).as_deref(),
            ),
        )));
        let mut accepted = false;
        let mut completed_before_acceptance: Option<Option<String>> = None;
        // An early `interrupted` completion only cancels once
        // acceptance proves it was this turn's (not stale).
        let mut early_interrupted = false;
        let mut interrupted = false;
        let mut cancel_seen_at: Option<tokio::time::Instant> = None;
        let mut final_text = String::new();
        let mut usage: Option<AgentUsage> = None;
        let mut outcome: Result<()> = Ok(());
        loop {
            if !accepted && self.cancelled.load(Ordering::SeqCst) {
                // Interrupt before turn/start acceptance: honour
                // it once acceptance lands (the accepted branch
                // below sends turn/interrupt), but never wait
                // forever on a wedged acceptance — kill the
                // child so the session is evicted, not reused
                // with a turn possibly starting behind us.
                let seen = *cancel_seen_at.get_or_insert_with(tokio::time::Instant::now);
                if seen.elapsed() > Duration::from_secs(10) {
                    self.transport().kill_child();
                    interrupted = true;
                    break;
                }
            }
            if accepted && self.cancelled.load(Ordering::SeqCst) {
                let native = self.native_turn_id.lock().unwrap().clone();
                // Consume incoming while awaiting the ack:
                // this loop is the only consumer, so awaiting
                // without draining strands the ack behind a
                // notification flood. A turn/completed seen
                // here satisfies the drain below instead of
                // being discarded and waited for again.
                let mut saw_completed = false;
                if let Some(native) = native {
                    let transport = self.transport();
                    let mut ack = Box::pin(transport.request_timeout(
                        "turn/interrupt",
                        json!({ "threadId": thread_id, "turnId": native.clone() }),
                        Duration::from_secs(5),
                    ));
                    loop {
                        tokio::select! {
                            biased;
                            _ = &mut ack => break,
                            msg = incoming.recv() => match msg {
                                Some(JsonRpcIncoming::Notification { method, params, .. })
                                    if method == "turn/completed"
                                        && completion_matches(
                                            &params,
                                            &thread_id,
                                            Some(native.as_str()),
                                        ) =>
                                {
                                    saw_completed = true;
                                    break;
                                }
                                Some(JsonRpcIncoming::Request { id, .. }) => {
                                    self.transport().respond_detached(id, json!({ "decision": "decline" }));
                                }
                                Some(_) => {}
                                None => break,
                            },
                        }
                    }
                }
                if saw_completed {
                    interrupted = true;
                    break;
                }
                // Drain until the interrupted turn's turn/completed
                // so it cannot terminate the *next* turn early.
                let drain_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
                let drain_native = self.native_turn_id.lock().unwrap().clone();
                loop {
                    match timeout(Duration::from_millis(RECV_TICK_MS), incoming.recv()).await {
                        Ok(Some(JsonRpcIncoming::Notification { method, params, .. }))
                            if method == "turn/completed"
                                && completion_matches(
                                    &params,
                                    &thread_id,
                                    drain_native.as_deref(),
                                ) =>
                        {
                            break;
                        }
                        Ok(Some(JsonRpcIncoming::Request { id, .. })) => {
                            self.transport()
                                .respond_detached(id, json!({ "decision": "decline" }));
                        }
                        Ok(None) => break,
                        _ if tokio::time::Instant::now() >= drain_deadline => {
                            // The interrupted turn never completed:
                            // reusing this session would let its
                            // stale completion settle the next
                            // turn. Kill; is_dead evicts/respawns.
                            self.transport().kill_child();
                            break;
                        }
                        _ => {}
                    }
                }
                interrupted = true;
                break;
            }
            let recv = tokio::select! {
                biased;
                started = async {
                    match acceptance.as_mut() {
                        Some(fut) => fut.await,
                        None => std::future::pending().await,
                    }
                }, if acceptance.is_some() => {
                    acceptance = None;
                    match started {
                        Ok(started) => {
                            accepted = true;
                            let native = native_turn_id(&started);
                            if let Some(native) = &native {
                                *self.native_turn_id.lock().unwrap() =
                                    Some(native.clone());
                            }
                            if let Some(early_id) = &completed_before_acceptance {
                                match (early_id, &native) {
                                    (Some(early), Some(native)) if early != native => {
                                        // Stale completion from a
                                        // previous turn arrived
                                        // before acceptance: it
                                        // does not settle this
                                        // turn, and its text /
                                        // failure are not ours.
                                        completed_before_acceptance = None;
                                        early_interrupted = false;
                                        final_text.clear();
                                        outcome = Ok(());
                                    }
                                    _ => {
                                        if early_interrupted {
                                            interrupted = true;
                                        }
                                        break;
                                    }
                                }
                            }
                        }
                        Err(e) => {
                            if self.cancelled.load(Ordering::SeqCst) {
                                interrupted = true;
                            } else {
                                outcome = Err(e);
                            }
                            break;
                        }
                    }
                    continue;
                }
                msg = timeout(Duration::from_millis(RECV_TICK_MS), incoming.recv()) => msg,
            };
            match recv {
                Ok(Some(JsonRpcIncoming::Notification { method, params, .. })) => {
                    // Child (collab subagent) threads share this
                    // transport: their deltas must not flatten into
                    // the parent text and their turn/completed must
                    // not terminate the parent turn. Surface them
                    // as provider-subagent events instead.
                    if let Some(child) = params
                        .get("threadId")
                        .and_then(|v| v.as_str())
                        // Over-cap child ids are not published
                        // as descriptor ids (retained/persisted
                        // downstream); the frame is dropped
                        // like an unmapped notification.
                        .filter(|t| *t != thread_id && agents_core::provider_id_within_cap(t))
                    {
                        let event = match method.as_str() {
                            "thread/started" | "turn/started" => serde_json::json!({
                                "kind": "descriptor",
                                "descriptor": {
                                    "id": child,
                                    "parentSubagentId": null,
                                    "provider": self.provider_id,
                                    "title": "Subagent",
                                    "description": "",
                                    "status": "running",
                                    "toolCallId": null,
                                },
                            }),
                            "turn/completed" => serde_json::json!({
                                "kind": "descriptor",
                                "descriptor": {
                                    "id": child,
                                    "parentSubagentId": null,
                                    "provider": self.provider_id,
                                    "title": "Subagent",
                                    "description": "",
                                    "status": match turn_outcome(&params) {
                                        TurnOutcome::Completed => "completed",
                                        TurnOutcome::Interrupted => "cancelled",
                                        TurnOutcome::Failed(_) => "failed",
                                    },
                                    "toolCallId": null,
                                },
                            }),
                            "item/agentMessage/delta" => serde_json::json!({
                                "kind": "timeline",
                                "subagentId": child,
                                "item": {
                                    "kind": "assistant_message",
                                    "messageId": params.get("itemId").and_then(|v| v.as_str()).unwrap_or(""),
                                    "text": params.get("delta").and_then(|v| v.as_str()).unwrap_or(""),
                                },
                            }),
                            _ => continue,
                        };
                        let _ = events.send(AgentStreamEvent::ProviderSubagent {
                            provider: self.provider_id.clone(),
                            event,
                        });
                        continue;
                    }
                    match method.as_str() {
                        "item/agentMessage/delta" => {
                            if let Some(delta) = params.get("delta").and_then(|v| v.as_str()) {
                                agents_core::push_bounded_final_text(&mut final_text, delta);
                                let item_id = params
                                    .get("itemId")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("")
                                    .to_string();
                                let _ = events.send(self.timeline_event(
                                    &turn_id,
                                    agents_core::TimelineKind::AssistantMessage {
                                        message_id: if item_id.is_empty() {
                                            format!("{turn_id}-msg")
                                        } else {
                                            item_id
                                        },
                                        text: delta.to_string(),
                                    },
                                ));
                            }
                        }
                        "item/reasoning/summaryTextDelta" => {
                            if let Some(delta) = params.get("delta").and_then(|v| v.as_str()) {
                                let _ = events.send(self.timeline_event(
                                    &turn_id,
                                    agents_core::TimelineKind::Reasoning {
                                        text: delta.to_string(),
                                    },
                                ));
                            }
                        }
                        "turn/started" => {
                            if let Some(native) = native_turn_id(&params) {
                                *self.native_turn_id.lock().unwrap() = Some(native);
                            }
                        }
                        "turn/completed" => {
                            // Stale completion (previous turn's
                            // id) never settles this turn.
                            let native = self.native_turn_id.lock().unwrap().clone();
                            if accepted
                                && !completion_matches(&params, &thread_id, native.as_deref())
                            {
                                continue;
                            }
                            if final_text.is_empty() {
                                final_text =
                                    agents_core::bounded_final_text(completed_turn_text(&params));
                            }
                            match turn_outcome(&params) {
                                TurnOutcome::Completed => {}
                                TurnOutcome::Interrupted => {
                                    if accepted {
                                        interrupted = true;
                                    } else {
                                        early_interrupted = true;
                                    }
                                }
                                TurnOutcome::Failed(message) => {
                                    outcome =
                                        Err(AgentsError::provider(&self.provider_id, message));
                                }
                            }
                            if accepted {
                                break;
                            }
                            completed_before_acceptance = Some(native_turn_id(&params));
                        }
                        "thread/tokenUsage/updated" => {
                            if let Some(u) = usage_from_token_notification(&params) {
                                usage = Some(u);
                            }
                        }
                        // turn/plan/updated, turn/diff/updated,
                        // thread/compacted, mcpServer/startupStatus/updated,
                        // item/commandExecution/outputDelta,
                        // item/fileChange/outputDelta: not mapped in v1.
                        _ => {}
                    }
                }
                Ok(Some(JsonRpcIncoming::Request {
                    id, method, params, ..
                })) => {
                    if is_approval_request(&method) {
                        // Surface as a pending permission; the turn
                        // waits until respond_to_permission answers
                        // with {decision: accept|decline}. Never
                        // auto-accept.
                        // Byte cap before the format!/clone: the
                        // derived id is retained x64 as map key
                        // + request copy and published, and the
                        // raw RPC id is retained as the answer
                        // target. Over-cap either way declines
                        // at once (never auto-accept, never
                        // stored/surfaced); the decline echoes
                        // the raw id once, as JSON-RPC matching
                        // requires.
                        let item_id = params
                            .get("itemId")
                            .and_then(|v| v.as_str())
                            .unwrap_or("unknown");
                        if !crate::common::rpc_request_id_within_cap(&id)
                            || "codex-approval-".len() + item_id.len()
                                > agents_core::MAX_PROVIDER_ID_BYTES
                        {
                            self.transport()
                                .respond_detached(id, json!({ "decision": "decline" }));
                            continue;
                        }
                        let request_id = format!("codex-approval-{item_id}");
                        let title = params
                            .get("command")
                            .and_then(|v| v.as_str())
                            .or_else(|| params.get("reason").and_then(|v| v.as_str()))
                            .map(crate::common::bound_permission_field);
                        let request = AgentPermissionRequest {
                            id: request_id.clone(),
                            provider: self.provider_id.clone(),
                            name: crate::common::bound_permission_field(&method),
                            kind: "tool".into(),
                            title,
                            description: None,
                            input: None,
                            detail: None,
                        };
                        // Pending cap: past the cap (or a
                        // duplicate id, which would overwrite the
                        // stored answer target and strand the
                        // first request) decline at once instead
                        // of storing/surfacing — never auto-accept,
                        // and the pending map stays bounded.
                        let admitted = self.pending_permissions.admit(
                            request_id,
                            (id.clone(), request.clone()),
                            agents_core::MAX_PENDING_PERMISSIONS,
                        );
                        if admitted {
                            let _ = events.send(AgentStreamEvent::PermissionRequested {
                                provider: self.provider_id.clone(),
                                request,
                                turn_id: Some(turn_id.clone()),
                            });
                        } else {
                            self.transport()
                                .respond_detached(id, json!({ "decision": "decline" }));
                        }
                    } else {
                        self.transport().respond_error_detached(
                            id,
                            -32601,
                            "method not supported by agents-core",
                        );
                    }
                }
                Ok(None) => {
                    outcome = Err(AgentsError::provider(
                        &self.provider_id,
                        format!(
                            "AppServer process ended mid-turn{}",
                            self.transport().stderr_suffix()
                        ),
                    ));
                    break;
                }
                Err(_) => {} // tick: re-check the cancel flag
            }
        }
        incoming.restore();
        // Turn over (completed/interrupted/dead): pending
        // approvals are stale — clear them so they cannot veto
        // idle collection or be answered into a later turn, and
        // decline outstanding server requests detached.
        for (_, (id, _)) in self.pending_permissions.drain() {
            self.transport()
                .respond_detached(id, json!({ "decision": "decline" }));
        }
        *self.active_turn_id.lock().unwrap() = None;
        *self.native_turn_id.lock().unwrap() = None;
        if interrupted {
            // Interrupt settles canceled, not as a provider error.
            let _ = events.send(AgentStreamEvent::TurnCanceled {
                provider: self.provider_id.clone(),
                reason: "cancelled".into(),
                turn_id: Some(turn_id),
            });
            return Ok(AgentRunResult {
                session_id: thread_id,
                final_text,
                usage,
                timeline_count: 0,
                canceled: true,
                error: None,
                code: None,
            });
        }
        match outcome {
            Ok(()) => {
                let _ = events.send(AgentStreamEvent::TurnCompleted {
                    provider: self.provider_id.clone(),
                    usage: usage.clone(),
                    turn_id: Some(turn_id),
                    metrics: None,
                });
                Ok(AgentRunResult {
                    session_id: thread_id,
                    final_text,
                    usage,
                    timeline_count: 0,
                    canceled: false,
                    error: None,
                    code: None,
                })
            }
            Err(e) => {
                let _ = events.send(AgentStreamEvent::TurnFailed {
                    provider: self.provider_id.clone(),
                    error: e.to_string(),
                    code: None,
                    turn_id: Some(turn_id),
                });
                Err(e)
            }
        }
    }

    async fn steer_active_turn(&self, prompt: &str, _expected_turn_id: &str) -> Result<bool> {
        // The orchestrator passes its own turn id
        // (`turn-<agent>-<gen>`), never this session's native id;
        // comparing them made steer always miss and fall back to
        // the queue (provider audit 2026-12-13). An active turn
        // here is the turn to steer.
        let active = self.active_turn_id.lock().unwrap().clone();
        let native = self.native_turn_id.lock().unwrap().clone();
        match (active, native) {
            (Some(_active), Some(native)) => {
                let thread_id = self.thread_id.lock().unwrap().clone();
                // The run loop drains incoming, so the response
                // cannot strand behind a flood; bound the wait
                // anyway so a wedged server cannot hang steer
                // (and the queue promote behind it) forever. A
                // failed/timed-out steer reports false like the
                // other providers, so promote answers queued
                // instead of erroring with the row still queued.
                match self
                    .transport()
                    .request_timeout(
                        "turn/steer",
                        json!({
                            "threadId": thread_id,
                            "expectedTurnId": native,
                            "input": [{ "type": "text", "text": prompt }],
                        }),
                        Duration::from_secs(30),
                    )
                    .await
                {
                    Ok(_) => {}
                    Err(_) => return Ok(false),
                }
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    async fn interrupt(&self) -> Result<()> {
        self.interrupt_epoch.bump();
        self.cancelled.store(true, Ordering::SeqCst);
        Ok(())
    }

    async fn close(&self) -> Result<()> {
        self.closed.store(true, Ordering::SeqCst);
        // A turn in flight (or still respawning) must settle
        // canceled, not proceed to turn/start; `run`
        // rechecks `closed` before turn/start and the loop's
        // cancelled checks cover acceptance afterwards.
        self.interrupt_epoch.bump();
        self.cancelled.store(true, Ordering::SeqCst);
        self.transport().kill_child();
        Ok(())
    }

    async fn get_runtime_info(&self) -> Result<RuntimeInfo> {
        Ok(crate::common::runtime_info(
            self.provider_id.clone(),
            Some(self.thread_id.lock().unwrap().clone()),
            self.model.lock().unwrap().clone(),
            codex_effective_reasoning_effort(
                self.provider_options.as_ref(),
                self.thinking_option_id.lock().unwrap().as_deref(),
            ),
            Some(self.mode.lock().unwrap().clone()),
        ))
    }

    async fn get_available_modes(&self) -> Result<Vec<AgentMode>> {
        Ok(self.modes.clone())
    }

    async fn get_current_mode(&self) -> Result<Option<String>> {
        Ok(Some(self.mode.lock().unwrap().clone()))
    }

    async fn set_mode(&self, mode_id: &str) -> Result<()> {
        crate::common::validate_mode(&self.provider_id, &self.modes, Some(mode_id))?;
        // `approval_policy`/`sandbox_mode` win over the
        // mode preset on thread start/resume/fork: a
        // selection either would undo refuses before the
        // stamp or respawn flag moves.
        crate::common::validate_set_mode_overrides(
            &self.provider_id,
            "codex",
            mode_id,
            self.provider_options.as_ref(),
        )?;
        let mut mode = self.mode.lock().unwrap();
        if mode.as_str() != mode_id {
            *mode = mode_id.to_string();
            // Mode is a thread property (approvalPolicy/sandbox
            // on thread/start|resume); no turn/start shape is
            // documented, so apply it by respawn + thread/resume
            // before the next turn. A turn already running
            // keeps the mode it started under.
            self.respawn_needed.store(true, Ordering::SeqCst);
        }
        Ok(())
    }

    async fn set_model(&self, model_id: Option<&str>) -> Result<()> {
        crate::common::validate_model_not_blank(&self.provider_id, model_id)?;
        // Model rides `turn/start`, so the next turn picks
        // this up live. Clear returns to the catalog
        // default, the same effective model create/resume
        // with no model stamps — never bare `None` past a
        // configured default AppServer would not pick.
        *self.model.lock().unwrap() = model_id
            .map(str::to_string)
            .or_else(|| self.default_model.clone());
        Ok(())
    }

    async fn set_thinking_option(&self, thinking_option_id: Option<&str>) -> Result<()> {
        let mut thinking = self.thinking_option_id.lock().unwrap();
        let next = thinking_option_id.map(str::to_string);
        if *thinking != next {
            *thinking = next;
            // Reasoning effort is thread config (start/
            // resume/fork), no turn/start shape is used:
            // respawn + thread/resume before the next turn,
            // like set_mode. A running turn keeps its effort.
            self.respawn_needed.store(true, Ordering::SeqCst);
        }
        Ok(())
    }

    fn get_pending_permissions(&self) -> Vec<AgentPermissionRequest> {
        self.pending_permissions
            .values()
            .into_iter()
            .map(|(_, r)| r)
            .collect()
    }

    /// Idle-collection veto from the signals this session
    /// already tracks (docs/agent-lifecycle.md): a foreground
    /// turn in flight or a server approval request awaiting an
    /// answer retains the runtime. Background terminals are
    /// not ported yet (module docs), so they cannot veto here.
    fn is_dead(&self) -> bool {
        self.closed.load(Ordering::SeqCst) || self.transport().is_closed()
    }

    fn is_turn_active(&self) -> bool {
        self.active_turn_id.lock().unwrap().is_some()
    }

    async fn can_stop_runtime(&self) -> Result<bool> {
        Ok(!self.is_turn_active() && self.pending_permissions.is_empty())
    }

    async fn respond_to_permission(
        &self,
        request_id: &str,
        response: AgentPermissionResponse,
    ) -> Result<Option<String>> {
        // Validate BEFORE removing the pending request: an
        // undeliverable `selectedActionId`/deny `message`
        // refuses with the request still answerable (the core
        // publishes nothing on this error). The pending
        // request's name is the server-request method, which
        // decides whether a deny message has a wire shape.
        // Absent entry refuses not-found before validation
        // (double-respond loser / after turn-end drain): no
        // ack, and no consuming a successor under the same id.
        let decision = match self.pending_permissions.with_entry(request_id, |pending| {
            pending.map(|(_, request)| {
                codex_permission_decision(&self.provider_id, Some(request.name.as_str()), &response)
            })
        }) {
            None => {
                return Err(AgentsError::PermissionRequestNotFound(
                    request_id.to_string(),
                ))
            }
            Some(result) => result?,
        };
        // Guard owns the removed entry across the send await:
        // abort/error restores it only in the same generation
        // (no turn-end drain, no successor). No entry means
        // already answered/cleared: refuse instead of acking,
        // so the core publishes no resolved event for a
        // response never delivered (double-respond loser).
        let mut guard = self
            .pending_permissions
            .take_for_respond(request_id)
            .ok_or_else(|| AgentsError::PermissionRequestNotFound(request_id.to_string()))?;
        let (id, _) = guard.entry();
        self.transport()
            .respond(id, json!({ "decision": decision }))
            .await?;
        guard.disarm();
        Ok(None)
    }

    fn describe_persistence(&self) -> Option<PersistenceHandle> {
        Some(crate::common::persistence_handle(
            self.provider_id.clone(),
            self.thread_id.lock().unwrap().clone(),
        ))
    }

    async fn rewind_conversation(
        &self,
        target: &RewindTarget,
    ) -> Result<Option<PersistenceHandle>> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(AgentsError::provider(
                &self.provider_id,
                "session is closed",
            ));
        }
        if self.active_turn_id.lock().unwrap().is_some() {
            return Err(AgentsError::RewindNotApplied);
        }
        let thread_id = self.thread_id.lock().unwrap().clone();
        // Resolve the target user message to its native turn.
        // `thread/read includeTurns` returns turns in order, each
        // with userMessage items whose text content is the prompt.
        let read = self
            .request_draining(
                "thread/read",
                json!({ "threadId": thread_id, "includeTurns": true }),
                Duration::from_secs(30),
            )
            .await?;
        let (cut_index, turn_id) = resolve_rewind_turn(&read, target)?;
        // Fork before the target turn: the fork keeps every turn
        // before it and drops the target and everything after
        // (proven on codex-cli 0.164, including the first turn,
        // which forks an empty thread). Unknown fields are ignored
        // by older binaries, so verify the fork history below
        // before adopting it — a fork that kept the target text
        // must never retire timeline rows.
        let (approval, sandbox) = mode_policy(Some(&self.mode.lock().unwrap().clone()));
        let mut params = json!({
            "threadId": thread_id,
            "beforeTurnId": turn_id,
            "cwd": self.cwd,
            "approvalPolicy": approval,
            "sandbox": sandbox,
            "ephemeral": false,
        });
        if let Some(model) = self.model.lock().unwrap().clone() {
            params["model"] = json!(model);
        }
        apply_codex_options_with_thinking(
            &mut params,
            self.provider_options.as_ref(),
            self.mcp_servers.as_ref(),
            self.thinking_option_id.lock().unwrap().as_deref(),
        );
        apply_codex_endpoint(&mut params, &self.provider_id, &self.label, &self.env);
        let forked = self
            .request_draining("thread/fork", params, Duration::from_secs(30))
            .await?;
        // Over-cap fork id refuses before the verify read
        // echoes it and before adoption/persistence.
        let new_thread_id = crate::common::capped_provider_id(
            forked.get("thread").and_then(|t| t.get("id")),
            &self.provider_id,
            "AppServer thread/fork thread id",
        )?
        .ok_or_else(|| {
            AgentsError::provider(&self.provider_id, "AppServer thread/fork gave no thread id")
        })?
        .to_string();
        // Verify: the fork must hold exactly the turns before the
        // cut. The fork response may omit turns; read it back.
        let verify = self
            .request_draining(
                "thread/read",
                json!({ "threadId": new_thread_id, "includeTurns": true }),
                Duration::from_secs(30),
            )
            .await?;
        if !verify_fork_history(&read, &verify, Some(cut_index)) {
            return Err(AgentsError::RewindNotApplied);
        }
        *self.thread_id.lock().unwrap() = new_thread_id.clone();
        *self.native_turn_id.lock().unwrap() = None;
        Ok(Some(crate::common::persistence_handle(
            self.provider_id.clone(),
            new_thread_id,
        )))
    }
    async fn fork_current(&self) -> Result<PersistenceHandle> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(AgentsError::provider(
                &self.provider_id,
                "session is closed",
            ));
        }
        if self.active_turn_id.lock().unwrap().is_some() {
            return Err(AgentsError::provider(
                &self.provider_id,
                "cannot fork while a turn is running",
            ));
        }
        let thread_id = self.thread_id.lock().unwrap().clone();
        let read = self
            .request_draining(
                "thread/read",
                json!({ "threadId": thread_id, "includeTurns": true }),
                Duration::from_secs(30),
            )
            .await?;
        // No `beforeTurnId`: clone the whole thread. The parent
        // session keeps its thread; verify the fork history equals
        // the full history before handing out its handle.
        let (approval, sandbox) = mode_policy(Some(&self.mode.lock().unwrap().clone()));
        let mut params = json!({
            "threadId": thread_id,
            "cwd": self.cwd,
            "approvalPolicy": approval,
            "sandbox": sandbox,
            "ephemeral": false,
        });
        if let Some(model) = self.model.lock().unwrap().clone() {
            params["model"] = json!(model);
        }
        apply_codex_options_with_thinking(
            &mut params,
            self.provider_options.as_ref(),
            self.mcp_servers.as_ref(),
            self.thinking_option_id.lock().unwrap().as_deref(),
        );
        apply_codex_endpoint(&mut params, &self.provider_id, &self.label, &self.env);
        let forked = self
            .request_draining("thread/fork", params, Duration::from_secs(30))
            .await?;
        // Over-cap fork id refuses before the verify read
        // echoes it and before adoption/persistence.
        let new_thread_id = crate::common::capped_provider_id(
            forked.get("thread").and_then(|t| t.get("id")),
            &self.provider_id,
            "AppServer thread/fork thread id",
        )?
        .ok_or_else(|| {
            AgentsError::provider(&self.provider_id, "AppServer thread/fork gave no thread id")
        })?
        .to_string();
        let verify = self
            .request_draining(
                "thread/read",
                json!({ "threadId": new_thread_id, "includeTurns": true }),
                Duration::from_secs(30),
            )
            .await?;
        if !verify_fork_history(&read, &verify, None) {
            return Err(AgentsError::provider(
                &self.provider_id,
                "thread/fork history does not match the source thread",
            ));
        }
        Ok(crate::common::persistence_handle(
            self.provider_id.clone(),
            new_thread_id,
        ))
    }
}

/// Turns of a `thread/read` result, borrowed: resolution
/// and fork verification walk the `Value` in place
/// instead of cloning every turn id and user text (a
/// long thread's history duplicated per rewind/fork).
fn thread_turns(read: &Value) -> &[Value] {
    read.get("thread")
        .and_then(|t| t.get("turns"))
        .and_then(|t| t.as_array())
        .map(Vec::as_slice)
        .unwrap_or(&[])
}

/// Id-bearing turns in thread order, with their filtered
/// index (turns without a string id are skipped, as the
/// old collecting walk skipped them).
fn id_turns(read: &Value) -> impl Iterator<Item = (usize, &str, &Value)> {
    thread_turns(read)
        .iter()
        .filter_map(|turn| Some((turn.get("id")?.as_str()?, turn)))
        .enumerate()
        .map(|(index, (id, turn))| (index, id, turn))
}

/// A turn's userMessage items in order (a turn can carry
/// several: steer; the first is the turn's prompt).
fn turn_user_items(turn: &Value) -> impl Iterator<Item = &Value> {
    turn.get("items")
        .and_then(|i| i.as_array())
        .into_iter()
        .flatten()
        .filter(|i| i.get("type").and_then(|v| v.as_str()) == Some("userMessage"))
}

/// A userMessage item's text content parts, borrowed;
/// the message text is their concatenation.
fn user_text_parts(item: &Value) -> impl Iterator<Item = &str> {
    item.get("content")
        .and_then(|c| c.as_array())
        .into_iter()
        .flatten()
        .filter(|p| p.get("type").and_then(|v| v.as_str()) == Some("text"))
        .filter_map(|p| p.get("text").and_then(|v| v.as_str()))
}

/// Streaming concatenation equality: the item's parts
/// joined equal `target`, without materializing the join.
fn user_text_eq(item: &Value, target: &str) -> bool {
    let mut offset = 0usize;
    for part in user_text_parts(item) {
        if target.as_bytes().get(offset..offset + part.len()) != Some(part.as_bytes()) {
            return false;
        }
        offset += part.len();
    }
    offset == target.len()
}

fn user_text_has_newline(item: &Value) -> bool {
    user_text_parts(item).any(|part| part.contains('\n'))
}

/// Two items' concatenated texts are equal, streamed
/// byte-wise (`None` reads as the empty text, matching
/// a turn with no user message).
fn user_texts_equal(a: Option<&Value>, b: Option<&Value>) -> bool {
    fn bytes(item: Option<&Value>) -> impl Iterator<Item = u8> + '_ {
        item.into_iter()
            .flat_map(user_text_parts)
            .flat_map(|part| part.bytes())
    }
    bytes(a).eq(bytes(b))
}

/// Fork verification shared by rewind and fork_current:
/// the fork holds exactly the source turns before `cut`
/// (all of them when `cut` is `None`), first user text
/// per turn, compared borrowed.
fn verify_fork_history(source: &Value, fork: &Value, cut: Option<usize>) -> bool {
    let expected: Vec<Option<&Value>> = id_turns(source)
        .take(cut.unwrap_or(usize::MAX))
        .map(|(_, _, turn)| turn_user_items(turn).next())
        .collect();
    let actual: Vec<Option<&Value>> = id_turns(fork)
        .map(|(_, _, turn)| turn_user_items(turn).next())
        .collect();
    expected.len() == actual.len()
        && expected
            .iter()
            .zip(&actual)
            .all(|(a, b)| user_texts_equal(*a, *b))
}

/// Resolve a rewind target to `(turn_index, turn_id)`:
/// the turn whose first user message is the target.
/// Ordinal + exact text first (Pi's algorithm), unique
/// exact match as fallback. A target that is a steered
/// (non-first) user message inside a turn, or a
/// component of a batch-joined prompt at its ordinal,
/// cannot be cut at turn granularity without also
/// dropping prompts the timeline keeps, so it refuses
/// instead of falling back to a later unique exact
/// match. Borrowed: the turn id is a slice of `read`,
/// and an over-cap matched id refuses
/// (`RewindNotApplied`) instead of being echoed into
/// the fork request.
pub fn resolve_rewind_turn<'a>(read: &'a Value, target: &RewindTarget) -> Result<(usize, &'a str)> {
    // User-message ordinal counts every user message,
    // steered ones included, matching the timeline
    // ordinal.
    let mut ordinal = 0usize;
    let mut first_matches: Vec<(usize, &str)> = Vec::new();
    let mut steered_match = false;
    // The message sitting at the target ordinal is not
    // the target but is batch-joined / non-first: the
    // ordinal identity diverged from the provider
    // history, so a later unique exact match is not
    // evidence this is the same prompt.
    let mut ordinal_mismatch = false;
    // The target rode inside a batch-joined prompt whose
    // ordinal span covers the target ordinal: it cannot
    // be cut at turn granularity, and a later exact
    // match is a different prompt with the same text.
    let mut batch_match = false;
    let matched = |index: usize, id: &'a str| -> Result<(usize, &'a str)> {
        if agents_core::provider_id_within_cap(id) {
            Ok((index, id))
        } else {
            Err(AgentsError::RewindNotApplied)
        }
    };
    for (index, turn_id, turn) in id_turns(read) {
        for (position, item) in turn_user_items(turn).enumerate() {
            if let Some(span) =
                crate::common::joined_component_span_parts(user_text_parts(item), &target.text)
            {
                if target
                    .ordinal
                    .is_some_and(|o| (ordinal..ordinal + span).contains(&o))
                {
                    batch_match = true;
                }
            }
            if user_text_eq(item, &target.text) {
                if target.ordinal == Some(ordinal) {
                    if position == 0 && !batch_match {
                        return matched(index, turn_id);
                    }
                    steered_match = true;
                } else if position == 0 {
                    first_matches.push((index, turn_id));
                }
            } else if target.ordinal == Some(ordinal)
                && (position > 0 || user_text_has_newline(item))
            {
                ordinal_mismatch = true;
            }
            ordinal += 1;
        }
    }
    if steered_match || batch_match || ordinal_mismatch {
        return Err(AgentsError::RewindNotApplied);
    }
    match first_matches.len() {
        1 => matched(first_matches[0].0, first_matches[0].1),
        0 => Err(AgentsError::RewindMessageNotFound {
            message_id: target.message_id.clone(),
        }),
        n => Err(AgentsError::RewindAmbiguous { matches: n }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_session(
        transport: Arc<JsonRpcTransport>,
        incoming: crate::transport_channel::ByteBoundedReceiver<JsonRpcIncoming>,
    ) -> CodexSession {
        CodexSession {
            provider_id: "codex".into(),
            label: "Codex".into(),
            env: HashMap::new(),
            modes: crate::cli::builtin_modes("codex"),
            binary: PathBuf::from("/bin/cat"),
            args: Vec::new(),
            thread_id: Mutex::new("thread-1".into()),
            transport: Arc::new(Mutex::new(transport)),
            respawn_needed: AtomicBool::new(false),
            incoming: Arc::new(Mutex::new(Some(incoming))),
            cancelled: AtomicBool::new(false),
            interrupt_epoch: crate::common::InterruptEpoch::new(),
            closed: Arc::new(AtomicBool::new(false)),
            active_turn_id: Arc::new(Mutex::new(None)),
            native_turn_id: Arc::new(Mutex::new(None)),
            turn_counter: AtomicU64::new(0),
            model: Mutex::new(None),
            default_model: None,
            mode: Mutex::new("auto".into()),
            cwd: "/tmp".into(),
            pending_permissions: crate::common::PendingPermissions::new(),
            mcp_servers: None,
            provider_options: None,
            thinking_option_id: Mutex::new(None),
        }
    }

    #[tokio::test]
    async fn close_during_delayed_respawn_kills_successor_and_never_starts_turn() {
        // Mode-change respawn is delayed in `initialize`
        // when close lands: close's kill reaches only the
        // old transport, so the respawn must recheck closed
        // before publishing (and run before turn/start),
        // group-kill the successor + its grandchild, leave
        // `cancelled` standing, and never send turn/start.
        let dir = tempfile::tempdir().unwrap();
        let count = dir.path().join("spawns");
        let pidfile = dir.path().join("grandchild.pid");
        let turns = dir.path().join("turns.log");
        let script = crate::write_mock_script(
            dir.path(),
            "mock.sh",
            &format!(
                r#"#!/bin/sh
n=0
[ -f {count} ] && n=$(cat {count})
n=$((n+1))
echo $n > {count}
if [ $n -ge 2 ]; then sleep 30 & echo $! > {pidfile}; fi
while IFS= read -r line; do
  id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
  case "$line" in
    *'"method":"initialize"'*)
      if [ $n -ge 2 ]; then sleep 1; fi
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{}}}}"
      ;;
    *'"method":"thread/resume"'*)
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{}}}}"
      ;;
    *'"method":"turn/start"'*)
      echo turn >> {turns}
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"turn\":{{\"id\":\"t1\"}}}}}}"
      printf '%s\n' '{{"jsonrpc":"2.0","method":"turn/completed","params":{{"threadId":"thread-1","turn":{{"id":"t1","status":"completed","items":[]}}}}}}'
      ;;
  esac
done
"#,
                count = count.display(),
                pidfile = pidfile.display(),
                turns = turns.display()
            ),
        );
        let (transport, incoming) = JsonRpcTransport::spawn(&script, &[], "/tmp", "codex-test")
            .await
            .unwrap();
        // The successor must observe spawn count 1 (its own
        // spawn is the delayed one); wait for the initial
        // child to record itself before starting the turn.
        for _ in 0..100 {
            if std::fs::read_to_string(&count).is_ok_and(|n| n.trim() == "1") {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(std::fs::read_to_string(&count).unwrap().trim(), "1");
        let mut session = test_session(transport, incoming);
        session.binary = script;
        session.respawn_needed.store(true, Ordering::SeqCst);
        let session = Arc::new(session);
        let (tx, _rx) = agents_core::agent_event_channel();
        let run_session = session.clone();
        let run = tokio::spawn(async move { run_session.run("hi", &tx).await });
        // Respawn successor is inside its delayed initialize
        // once its grandchild pidfile lands.
        use crate::process::grandchild_tests::{assert_pid_dead, wait_pidfile};
        let grandchild = wait_pidfile(&pidfile).await;
        session.close().await.unwrap();
        assert!(
            session.cancelled.load(Ordering::SeqCst),
            "close sets cancelled"
        );
        let err = tokio::time::timeout(std::time::Duration::from_secs(10), run)
            .await
            .expect("closed respawn turn must not hang")
            .unwrap()
            .unwrap_err();
        assert!(err.to_string().contains("session is closed"), "{err}");
        assert!(session.cancelled.load(Ordering::SeqCst));
        assert!(!turns.exists(), "turn/start sent into closed session");
        assert_pid_dead(grandchild, "close during delayed respawn").await;
    }

    #[tokio::test]
    async fn interrupt_during_respawn_settles_canceled_without_turn_start() {
        // Mode-change respawn is delayed in `initialize`
        // when interrupt lands: the turn must settle
        // canceled without sending turn/start (not start
        // the turn and then interrupt it), and an idle
        // interrupt afterwards must not cancel the next
        // turn.
        let dir = tempfile::tempdir().unwrap();
        let count = dir.path().join("spawns");
        let turns = dir.path().join("turns.log");
        let script = crate::write_mock_script(
            dir.path(),
            "mock.sh",
            &format!(
                r#"#!/bin/sh
n=0
[ -f {count} ] && n=$(cat {count})
n=$((n+1))
echo $n > {count}
while IFS= read -r line; do
  id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
  case "$line" in
    *'"method":"initialize"'*)
      if [ $n -ge 2 ]; then sleep 1; fi
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{}}}}"
      ;;
    *'"method":"thread/resume"'*)
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{}}}}"
      ;;
    *'"method":"turn/start"'*)
      echo turn >> {turns}
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"turn\":{{\"id\":\"t1\"}}}}}}"
      printf '%s\n' '{{"jsonrpc":"2.0","method":"turn/completed","params":{{"threadId":"thread-1","turn":{{"id":"t1","status":"completed","items":[]}}}}}}'
      ;;
  esac
done
"#,
                count = count.display(),
                turns = turns.display()
            ),
        );
        let (transport, incoming) = JsonRpcTransport::spawn(&script, &[], "/tmp", "codex-test")
            .await
            .unwrap();
        crate::wait_until(
            || std::fs::read_to_string(&count).is_ok_and(|n| n.trim() == "1"),
            "initial child never recorded itself",
        )
        .await;
        let mut session = test_session(transport, incoming);
        session.binary = script;
        session.respawn_needed.store(true, Ordering::SeqCst);
        let session = Arc::new(session);
        let (tx, _rx) = agents_core::agent_event_channel();
        let run_session = session.clone();
        let run_tx = tx.clone();
        let run = tokio::spawn(async move { run_session.run("hi", &run_tx).await });
        // Respawn successor spawned and inside its delayed
        // initialize.
        crate::wait_until(
            || std::fs::read_to_string(&count).is_ok_and(|n| n.trim() == "2"),
            "respawn successor never spawned",
        )
        .await;
        session.interrupt().await.unwrap();
        let result = tokio::time::timeout(Duration::from_secs(10), run)
            .await
            .expect("setup-interrupted turn must settle")
            .unwrap()
            .unwrap();
        assert!(result.canceled, "{result:?}");
        assert!(!turns.exists(), "turn/start sent after setup interrupt");
        // Idle interrupt does not cancel the next turn.
        session.interrupt().await.unwrap();
        let result = tokio::time::timeout(Duration::from_secs(10), session.run("hi", &tx))
            .await
            .expect("next turn must settle")
            .unwrap();
        assert!(!result.canceled, "{result:?}");
        assert_eq!(
            std::fs::read_to_string(&turns).unwrap().lines().count(),
            1,
            "exactly the next turn started"
        );
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn request_draining_timeout_keeps_transport_usable() {
        // The deadline is the response-wait deadline
        // (`request_timeout`), not a timeout around the whole
        // request: a silent method times out, its pending entry
        // is removed, the incoming receiver is restored, and
        // the next frame is not appended to a partial one.
        const SCRIPT: &str = r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"echo"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"echoed\":true}}"
      ;;
  esac
done
"#;
        let dir = std::env::temp_dir().join(format!("agents-codex-drain-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "mock.sh", SCRIPT);
        let (transport, incoming) = JsonRpcTransport::spawn(&script, &[], "/tmp", "codex-test")
            .await
            .unwrap();
        let session = test_session(transport.clone(), incoming);
        let err = session
            .request_draining("thread/read", json!({}), Duration::from_millis(150))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("timed out"), "{err}");
        assert!(session.incoming.lock().unwrap().is_some());
        let result = session
            .request_draining("echo", json!({}), Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(result, json!({ "echoed": true }));
        transport.kill_child();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn can_stop_vetoes_active_turn_and_pending_permission() {
        let (transport, incoming) =
            JsonRpcTransport::spawn(std::path::Path::new("/bin/cat"), &[], "/tmp", "codex-test")
                .await
                .unwrap();
        let session = test_session(transport, incoming);
        assert!(session.can_stop_runtime().await.unwrap());
        *session.active_turn_id.lock().unwrap() = Some("turn-1".into());
        assert!(!session.can_stop_runtime().await.unwrap());
        *session.active_turn_id.lock().unwrap() = None;
        session.pending_permissions.insert(
            "perm-1".into(),
            (
                json!(1),
                AgentPermissionRequest {
                    id: "perm-1".into(),
                    provider: "codex".into(),
                    name: "Bash".into(),
                    kind: "tool".into(),
                    title: None,
                    description: None,
                    input: None,
                    detail: None,
                },
            ),
        );
        assert!(!session.can_stop_runtime().await.unwrap());
    }

    #[tokio::test]
    async fn permission_response_refusals_keep_request_pending() {
        // selectedActionId names no Codex approval action and
        // a deny message has no field on current
        // item/*/requestApproval decisions: both refuse BEFORE
        // the pending request is consumed. Legacy approvals
        // deliver the message as denied.rejection.
        let (transport, incoming) =
            JsonRpcTransport::spawn(std::path::Path::new("/bin/cat"), &[], "/tmp", "codex-test")
                .await
                .unwrap();
        let session = test_session(transport, incoming);
        let insert = |id: &str, method: &str| {
            session.pending_permissions.insert(
                id.into(),
                (
                    json!(1),
                    AgentPermissionRequest {
                        id: id.into(),
                        provider: "codex".into(),
                        name: method.into(),
                        kind: "tool".into(),
                        title: None,
                        description: None,
                        input: None,
                        detail: None,
                    },
                ),
            );
        };
        insert("perm-1", "item/commandExecution/requestApproval");
        let allow_selected = AgentPermissionResponse::Allow {
            selected_action_id: Some("once".into()),
            updated_input: None,
        };
        let deny_message = AgentPermissionResponse::Deny {
            selected_action_id: None,
            message: Some("use the safe path".into()),
            interrupt: None,
        };
        for (response, needle) in [
            (allow_selected, "selectedActionId is not supported"),
            (deny_message.clone(), "message is not supported"),
        ] {
            let err = session
                .respond_to_permission("perm-1", response)
                .await
                .unwrap_err();
            assert!(
                matches!(err, AgentsError::InvalidConfig(_)) && err.to_string().contains(needle),
                "{err:?}"
            );
            assert_eq!(session.get_pending_permissions().len(), 1, "{needle}");
        }
        // Still answerable plainly; only then consumed.
        session
            .respond_to_permission(
                "perm-1",
                AgentPermissionResponse::Deny {
                    selected_action_id: None,
                    message: None,
                    interrupt: None,
                },
            )
            .await
            .unwrap();
        assert!(session.get_pending_permissions().is_empty());
        // Double-respond loser: refuses instead of acking, so
        // the core publishes no resolved event for it.
        let err = session
            .respond_to_permission(
                "perm-1",
                AgentPermissionResponse::Deny {
                    selected_action_id: None,
                    message: None,
                    interrupt: None,
                },
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, AgentsError::PermissionRequestNotFound(_)),
            "{err:?}"
        );

        // Legacy approval: the deny message is deliverable
        // in the ReviewDecision shape, selectedActionId is
        // still refused with the request pending.
        assert_eq!(
            codex_permission_decision("codex", Some("execCommandApproval"), &deny_message,)
                .unwrap(),
            json!({ "denied": { "rejection": "use the safe path" } })
        );
        insert("perm-2", "applyPatchApproval");
        let err = session
            .respond_to_permission(
                "perm-2",
                AgentPermissionResponse::Deny {
                    selected_action_id: Some("never".into()),
                    message: None,
                    interrupt: None,
                },
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("selectedActionId"), "{err:?}");
        assert_eq!(session.get_pending_permissions().len(), 1);
        session
            .respond_to_permission("perm-2", deny_message)
            .await
            .unwrap();
        assert!(session.get_pending_permissions().is_empty());
    }

    #[test]
    fn param_builders_match_ts_shapes() {
        let init = initialize_params();
        assert_eq!(init["clientInfo"]["name"], "agents-core");
        assert_eq!(init["capabilities"]["experimentalApi"], true);
        let thread = thread_start_params(Some("gpt-5"), "/work");
        assert_eq!(thread["model"], "gpt-5");
        assert_eq!(thread["cwd"], "/work");
        let turn = turn_start_params("thread-1", "hi", None, Some("high"), "/work");
        assert_eq!(turn["threadId"], "thread-1");
        assert_eq!(turn["input"][0]["text"], "hi");
        assert_eq!(turn["effort"], "high");
        assert_eq!(turn["serviceTier"], "default");
    }

    #[tokio::test]
    async fn clear_model_returns_to_catalog_default() {
        // Model rides turn/start: live clear stamps the
        // catalog default the next turn carries, matching
        // create/resume with no model; no catalog default
        // clears to AppServer's own default (None).
        let (transport, incoming) =
            JsonRpcTransport::spawn(std::path::Path::new("/bin/cat"), &[], "/tmp", "codex-test")
                .await
                .unwrap();
        let mut session = test_session(transport, incoming);
        session.default_model = Some("xxx".into());
        *session.model.lock().unwrap() = Some("yyy".into());
        session.set_model(None).await.unwrap();
        assert_eq!(
            session.get_runtime_info().await.unwrap().model.as_deref(),
            Some("xxx")
        );
        session.default_model = None;
        session.set_model(None).await.unwrap();
        assert_eq!(session.get_runtime_info().await.unwrap().model, None);
        // Blank model rejects on the setter, stamp untouched.
        let err = session.set_model(Some(" ")).await.unwrap_err();
        assert!(matches!(err, AgentsError::InvalidConfig(_)), "{err:?}");
        assert_eq!(session.get_runtime_info().await.unwrap().model, None);
        session.close().await.unwrap();
        // Blank model at create and foreign/blank resume
        // handles reject before any AppServer spawn.
        let client = CodexClient::with_command(PathBuf::from("/bin/true"), vec![]);
        let config = AgentSessionConfig {
            provider: "codex".into(),
            cwd: "/tmp".into(),
            model: Some("".into()),
            ..Default::default()
        };
        let err = client.create_session(&config).await.err().unwrap();
        assert!(matches!(err, AgentsError::InvalidConfig(_)), "{err:?}");
        let config = AgentSessionConfig {
            model: None,
            ..config
        };
        for handle in [
            PersistenceHandle {
                provider: "claude".into(),
                session_id: "thread-1".into(),
                native_handle: None,
                metadata: None,
            },
            PersistenceHandle {
                provider: "codex".into(),
                session_id: " ".into(),
                native_handle: None,
                metadata: None,
            },
        ] {
            let err = client.resume_session(&handle, &config).await.err().unwrap();
            assert!(err.is_stale_session_handle(), "{handle:?}: {err:?}");
        }
    }

    #[tokio::test]
    async fn thinking_option_rides_thread_config_and_respawns_live() {
        // thinkingOptionId -> config.model_reasoning_effort
        // on start/resume; explicit option wins.
        let mut params = thread_start_params_for_mode(None, "/work", None);
        apply_codex_options_with_thinking(&mut params, None, None, Some("high"));
        assert_eq!(params["config"]["model_reasoning_effort"], "high");
        let options: HashMap<String, Value> =
            serde_json::from_value(json!({ "model_reasoning_effort": "low" })).unwrap();
        let mut params = thread_start_params_for_mode(None, "/work", None);
        apply_codex_options_with_thinking(&mut params, Some(&options), None, Some("high"));
        assert_eq!(params["config"]["model_reasoning_effort"], "low");
        assert_eq!(
            codex_effective_reasoning_effort(Some(&options), Some("high")).as_deref(),
            Some("low")
        );
        let resume = thread_resume_params_with_thinking(
            "thread-1",
            None,
            None,
            None,
            "codex",
            "Codex",
            &HashMap::new(),
            Some("medium"),
        );
        assert_eq!(resume["config"]["model_reasoning_effort"], "medium");
        // Live change flags respawn+resume; same value does not.
        let dir = tempfile::tempdir().unwrap();
        let script = crate::write_mock_script(dir.path(), "mock.sh", "#!/bin/sh\ncat\n");
        let (transport, incoming) = JsonRpcTransport::spawn(&script, &[], "/tmp", "codex-test")
            .await
            .unwrap();
        let session = test_session(transport, incoming);
        session.set_thinking_option(Some("high")).await.unwrap();
        assert!(session.respawn_needed.load(Ordering::SeqCst));
        assert_eq!(
            session
                .get_runtime_info()
                .await
                .unwrap()
                .thinking_option_id
                .as_deref(),
            Some("high")
        );
        session.respawn_needed.store(false, Ordering::SeqCst);
        session.set_thinking_option(Some("high")).await.unwrap();
        assert!(!session.respawn_needed.load(Ordering::SeqCst));
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn set_mode_refuses_approval_and_sandbox_overrides() {
        // `approval_policy`/`sandbox_mode` win over the
        // mode preset on thread start/resume/fork, so a
        // live selection either would undo refuses naming
        // each mismatching key instead of stamping the
        // requested mode (full-access would claim
        // isUnattended while read-only actually runs).
        // Options equal to the target preset pass:
        // `approval_policy: "never"` matches every mode,
        // the sandbox half must match its mode.
        let (transport, incoming) =
            JsonRpcTransport::spawn(std::path::Path::new("/bin/cat"), &[], "/tmp", "codex-test")
                .await
                .unwrap();
        let mut session = test_session(transport, incoming);
        let options =
            |value: Value| -> HashMap<String, Value> { serde_json::from_value(value).unwrap() };
        session.provider_options = Some(options(json!({
            "sandbox_mode": "read-only",
            "approval_policy": "on-request"
        })));
        let err = session.set_mode("full-access").await.unwrap_err();
        assert!(
            matches!(err, AgentsError::InvalidConfig(_))
                && err.to_string().contains("providerOptions.approval_policy")
                && err.to_string().contains("providerOptions.sandbox_mode"),
            "{err:?}"
        );
        assert_eq!(
            session.get_current_mode().await.unwrap().as_deref(),
            Some("auto")
        );
        assert_eq!(
            session.get_runtime_info().await.unwrap().mode_id.as_deref(),
            Some("auto"),
            "runtime stamp unchanged on refusal"
        );
        assert!(!session.respawn_needed.load(Ordering::SeqCst));
        // Plan matches the sandbox half; only approval refuses.
        let err = session.set_mode("plan").await.unwrap_err();
        assert!(
            err.to_string().contains("providerOptions.approval_policy")
                && !err.to_string().contains("providerOptions.sandbox_mode"),
            "{err}"
        );
        // Both halves equal to plan's preset: passes.
        session.provider_options = Some(options(json!({
            "sandbox_mode": "read-only",
            "approval_policy": "never"
        })));
        session.set_mode("plan").await.unwrap();
        assert!(session.respawn_needed.load(Ordering::SeqCst));
        session.respawn_needed.store(false, Ordering::SeqCst);
        let err = session.set_mode("auto").await.unwrap_err();
        assert!(
            err.to_string().contains("providerOptions.sandbox_mode")
                && !err.to_string().contains("providerOptions.approval_policy"),
            "{err}"
        );
        assert_eq!(
            session.get_current_mode().await.unwrap().as_deref(),
            Some("plan")
        );
        assert!(!session.respawn_needed.load(Ordering::SeqCst));
        // Approval alone at the preset value blocks nothing:
        // the sandbox half still moves with the mode.
        session.provider_options = Some(options(json!({ "approval_policy": "never" })));
        session.set_mode("full-access").await.unwrap();
        // A granular approval object equals no preset.
        session.provider_options = Some(options(json!({
            "approval_policy": { "granular": { "sandbox_approval": true } }
        })));
        assert!(session.set_mode("full-access").await.is_err());
        assert_eq!(
            session.get_current_mode().await.unwrap().as_deref(),
            Some("full-access")
        );
        // Nulls are unset; the offline client check agrees.
        session.provider_options = Some(options(json!({
            "sandbox_mode": null,
            "approval_policy": null
        })));
        session.set_mode("auto").await.unwrap();
        let client = CodexClient::with_command(PathBuf::from("/bin/true"), vec![]);
        let overriding = options(json!({ "sandbox_mode": "read-only" }));
        assert!(client
            .validate_set_mode("full-access", Some(&overriding))
            .is_err());
        assert!(client.validate_set_mode("plan", Some(&overriding)).is_ok());
        session.close().await.unwrap();
    }

    #[test]
    fn provider_options_reach_thread_config_and_turn_tier() {
        let options: HashMap<String, Value> = serde_json::from_value(json!({
            "sandbox_mode": "read-only",
            "approval_policy": "on-request",
            "fast_mode": true,
            "plan_mode": true,
            "model_reasoning_effort": "high",
            "web_search": null
        }))
        .unwrap();
        let servers = HashMap::from([(
            "paseo".to_string(),
            McpServerConfig::Stdio {
                command: "/bin/agents-mcp".into(),
                args: None,
                env: None,
                always_load: None,
            },
        )]);
        // Mode preset is full-access; options override it.
        let mut params = thread_start_params_for_mode(None, "/work", Some("full-access"));
        apply_codex_options(&mut params, Some(&options), Some(&servers));
        assert_eq!(params["sandbox"], "read-only");
        assert_eq!(params["approvalPolicy"], "on-request");
        assert_eq!(params["config"]["sandbox_mode"], "read-only");
        assert_eq!(params["config"]["approval_policy"], "on-request");
        assert_eq!(params["config"]["service_tier"], "fast");
        assert_eq!(params["config"]["features"]["plan_mode"], true);
        assert_eq!(params["config"]["model_reasoning_effort"], "high");
        assert_eq!(
            params["config"]["mcp_servers"]["paseo"]["command"],
            "/bin/agents-mcp"
        );
        assert!(
            params["config"].get("web_search").is_none(),
            "null is unset"
        );
        assert!(params["config"].get("fast_mode").is_none());
        // Explicit service_tier wins over fast_mode.
        let explicit: HashMap<String, Value> =
            serde_json::from_value(json!({ "service_tier": "flex", "fast_mode": true })).unwrap();
        assert_eq!(codex_service_tier(Some(&explicit)).as_deref(), Some("flex"));
        let turn = turn_start_params_with_tier("t", "hi", None, None, "/work", Some("fast"));
        assert_eq!(turn["serviceTier"], "fast");
    }

    #[test]
    fn openai_base_url_maps_to_model_providers_config() {
        // docs/custom-providers.md: OPENAI_BASE_URL (+ /v1 when
        // missing) under model_providers."agents-core:<id>".
        let env = HashMap::from([
            (
                "OPENAI_BASE_URL".to_string(),
                "https://custom-relay.example.com/".to_string(),
            ),
            ("OPENAI_API_KEY".to_string(), "sk-test".to_string()),
        ]);
        let config = codex_endpoint_config("my-codex", "My Codex", &env).unwrap();
        assert_eq!(config["model_provider"], "agents-core:my-codex");
        let provider = &config["model_providers"]["agents-core:my-codex"];
        assert_eq!(provider["name"], "My Codex");
        assert_eq!(provider["base_url"], "https://custom-relay.example.com/v1");
        assert_eq!(provider["wire_api"], "responses");
        assert_eq!(provider["env_key"], "OPENAI_API_KEY");
        assert_eq!(provider["requires_openai_auth"], false);
        // Already-/v1 stays; no key means no env_key/auth override.
        let env = HashMap::from([(
            "OPENAI_BASE_URL".to_string(),
            "http://127.0.0.1:11434/v1".to_string(),
        )]);
        let config = codex_endpoint_config("ollama", "Ollama", &env).unwrap();
        let provider = &config["model_providers"]["agents-core:ollama"];
        assert_eq!(provider["base_url"], "http://127.0.0.1:11434/v1");
        assert!(provider.get("env_key").is_none());
        assert!(provider.get("requires_openai_auth").is_none());
        // Absent/empty base URL: no endpoint config at all.
        assert!(codex_endpoint_config("codex", "Codex", &HashMap::new()).is_none());
        let env = HashMap::from([("OPENAI_BASE_URL".to_string(), "  ".to_string())]);
        assert!(codex_endpoint_config("codex", "Codex", &env).is_none());
        // Merging preserves providerOptions/MCP config keys.
        let mut params = json!({ "config": { "sandbox_mode": "read-only" } });
        let env = HashMap::from([
            (
                "OPENAI_BASE_URL".to_string(),
                "https://relay.example.com".to_string(),
            ),
            ("OPENAI_API_KEY".to_string(), "sk-test".to_string()),
        ]);
        apply_codex_endpoint(&mut params, "my-codex", "My Codex", &env);
        assert_eq!(params["config"]["sandbox_mode"], "read-only");
        assert_eq!(params["config"]["model_provider"], "agents-core:my-codex");
    }

    /// Mock AppServer wire: a custom Codex provider's
    /// OPENAI_BASE_URL/OPENAI_API_KEY env reaches thread/start
    /// and thread/resume as model_provider/model_providers
    /// config (the documented mapping), alongside options/MCP.
    #[tokio::test]
    async fn openai_base_url_on_mock_wire_start_and_resume() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("wire.log");
        let script_text = format!(
            r#"#!/bin/sh
while IFS= read -r line; do
  printf '%s\n' "$line" >> '{}'
  case "$line" in
    *'"method":"initialize"'*|*'"method":"thread/resume"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{}}}}"
      ;;
    *'"method":"thread/start"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"thread\":{{\"id\":\"thread-9\"}}}}}}"
      ;;
  esac
done
"#,
            log.display()
        );
        let script = crate::write_mock_script(dir.path(), "mock-codex.sh", &script_text);
        let mut spec = crate::cli::builtin_specs()
            .into_iter()
            .find(|s| s.base_id == "codex")
            .unwrap();
        spec.id = std::borrow::Cow::Borrowed("my-codex");
        spec.label = std::borrow::Cow::Borrowed("My Codex");
        spec.binary = std::borrow::Cow::Owned(script.to_string_lossy().into_owned());
        spec.env = HashMap::from([
            (
                "OPENAI_BASE_URL".to_string(),
                "https://custom-relay.example.com".to_string(),
            ),
            ("OPENAI_API_KEY".to_string(), "sk-test".to_string()),
        ]);
        let config = AgentSessionConfig {
            provider: "my-codex".into(),
            cwd: "/tmp".into(),
            model: Some("custom-model".into()),
            mcp_servers: Some(HashMap::from([(
                "paseo".to_string(),
                McpServerConfig::Stdio {
                    command: "/bin/agents-mcp".into(),
                    args: None,
                    env: None,
                    always_load: None,
                },
            )])),
            ..Default::default()
        };
        let client = CodexClient::from_spec(spec.clone());
        let session = client.create_session(&config).await.unwrap();
        let handle = session.describe_persistence().unwrap();
        session.close().await.unwrap();
        let client2 = CodexClient::from_spec(spec);
        let resumed = client2.resume_session(&handle, &config).await.unwrap();
        resumed.close().await.unwrap();

        let wire: Vec<Value> = std::fs::read_to_string(&log)
            .unwrap()
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect();
        for method in ["thread/start", "thread/resume"] {
            let params = wire
                .iter()
                .find(|msg| msg["method"] == method)
                .map(|msg| msg["params"].clone())
                .unwrap_or_else(|| panic!("no {method} on wire: {wire:?}"));
            let config = &params["config"];
            assert_eq!(config["model_provider"], "agents-core:my-codex", "{method}");
            let provider = &config["model_providers"]["agents-core:my-codex"];
            assert_eq!(provider["name"], "My Codex", "{method}");
            assert_eq!(
                provider["base_url"], "https://custom-relay.example.com/v1",
                "{method}"
            );
            assert_eq!(provider["wire_api"], "responses", "{method}");
            assert_eq!(provider["env_key"], "OPENAI_API_KEY", "{method}");
            assert_eq!(provider["requires_openai_auth"], false, "{method}");
            // MCP config rides alongside, not replaced.
            assert_eq!(
                config["mcp_servers"]["paseo"]["command"], "/bin/agents-mcp",
                "{method}"
            );
        }
    }

    #[test]
    fn provider_options_validation_is_key_specific() {
        let client = CodexClient::with_command(PathBuf::from("/bin/true"), vec![]);
        let unknown: HashMap<String, Value> =
            serde_json::from_value(json!({ "bogus": 1 })).unwrap();
        let err = client
            .validate_provider_options(Some(&unknown))
            .unwrap_err();
        assert!(err.to_string().contains("providerOptions.bogus"), "{err}");
        let bad_enum: HashMap<String, Value> =
            serde_json::from_value(json!({ "sandbox_mode": "yolo" })).unwrap();
        let err = client
            .validate_provider_options(Some(&bad_enum))
            .unwrap_err();
        assert!(
            err.to_string().contains("providerOptions.sandbox_mode"),
            "{err}"
        );
        let bad_fast: HashMap<String, Value> =
            serde_json::from_value(json!({ "fast_mode": "yes" })).unwrap();
        let err = client
            .validate_provider_options(Some(&bad_fast))
            .unwrap_err();
        assert!(
            err.to_string().contains("providerOptions.fast_mode"),
            "{err}"
        );
    }

    /// Mock AppServer captures wire params: thread/start and
    /// thread/resume carry the option config, turn/start the tier.
    #[tokio::test]
    async fn provider_options_on_mock_wire_start_resume_and_turn() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("wire.log");
        let script_text = format!(
            r#"#!/bin/sh
while IFS= read -r line; do
  printf '%s\n' "$line" >> '{}'
  case "$line" in
    *'"method":"initialize"'*|*'"method":"thread/resume"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{}}}}"
      ;;
    *'"method":"thread/start"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"thread\":{{\"id\":\"thread-9\"}}}}}}"
      ;;
    *'"method":"turn/start"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{}}}}"
      printf '%s\n' '{{"jsonrpc":"2.0","method":"item/agentMessage/delta","params":{{"itemId":"i1","delta":"ok","threadId":"thread-9"}}}}'
      printf '%s\n' '{{"jsonrpc":"2.0","method":"turn/completed","params":{{"turnId":"n1","threadId":"thread-9","turn":{{"id":"n1","status":"completed"}}}}}}'
      ;;
  esac
done
"#,
            log.display()
        );
        let script = crate::write_mock_script(dir.path(), "mock-codex.sh", &script_text);
        let options: HashMap<String, Value> = serde_json::from_value(json!({
            "sandbox_mode": "read-only",
            "approval_policy": "never",
            "service_tier": "fast"
        }))
        .unwrap();
        let config = AgentSessionConfig {
            provider: "codex".into(),
            cwd: "/tmp".into(),
            provider_options: Some(options),
            mcp_servers: Some(HashMap::from([(
                "paseo".to_string(),
                McpServerConfig::Stdio {
                    command: "/bin/agents-mcp".into(),
                    args: None,
                    env: None,
                    always_load: None,
                },
            )])),
            ..Default::default()
        };
        let client = CodexClient::with_command(script.clone(), vec![]);
        let session = client.create_session(&config).await.unwrap();
        let (tx, _rx) = agents_core::agent_event_channel();
        session.run("hi", &tx).await.unwrap();
        let handle = session.describe_persistence().unwrap();
        session.close().await.unwrap();
        // Resume in a fresh client/process with the same options.
        let client2 = CodexClient::with_command(script, vec![]);
        let resumed = client2.resume_session(&handle, &config).await.unwrap();
        resumed.close().await.unwrap();

        let wire: Vec<Value> = std::fs::read_to_string(&log)
            .unwrap()
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect();
        let params_for = |method: &str| {
            wire.iter()
                .find(|msg| msg["method"] == method)
                .map(|msg| msg["params"].clone())
                .unwrap_or_else(|| panic!("no {method} on wire: {wire:?}"))
        };
        let start = params_for("thread/start");
        assert_eq!(start["sandbox"], "read-only");
        assert_eq!(start["approvalPolicy"], "never");
        assert_eq!(start["config"]["service_tier"], "fast");
        assert_eq!(
            start["config"]["mcp_servers"]["paseo"]["command"],
            "/bin/agents-mcp"
        );
        let resume = params_for("thread/resume");
        assert_eq!(resume["sandbox"], "read-only");
        assert_eq!(resume["config"]["sandbox_mode"], "read-only");
        assert_eq!(
            resume["config"]["mcp_servers"]["paseo"]["command"],
            "/bin/agents-mcp"
        );
        assert_eq!(params_for("turn/start")["serviceTier"], "fast");
    }

    /// Mode change respawns: set_mode to a different mode kills
    /// the AppServer child and the next turn runs in a fresh
    /// process that `thread/resume`s the same thread with the
    /// new preset. Same-mode set_mode does not respawn, and no
    /// `sandboxPolicy`/sandbox field is invented on turn/start.
    #[tokio::test]
    async fn mode_change_respawns_and_resumes_with_new_preset() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("wire.log");
        let script_text = format!(
            r#"#!/bin/sh
while IFS= read -r line; do
  printf '%s\n' "$line" >> '{}'
  id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
  case "$line" in
    *'"method":"initialize"'*|*'"method":"thread/resume"'*)
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{}}}}"
      ;;
    *'"method":"thread/start"'*)
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"thread\":{{\"id\":\"thread-9\"}}}}}}"
      ;;
    *'"method":"turn/start"'*)
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{}}}}"
      printf '%s\n' '{{"jsonrpc":"2.0","method":"item/agentMessage/delta","params":{{"itemId":"i1","delta":"ok","threadId":"thread-9"}}}}'
      printf '%s\n' '{{"jsonrpc":"2.0","method":"turn/completed","params":{{"turnId":"n1","threadId":"thread-9","turn":{{"id":"n1","status":"completed"}}}}}}'
      ;;
  esac
done
"#,
            log.display()
        );
        let script = crate::write_mock_script(dir.path(), "mock-codex.sh", &script_text);
        let client = CodexClient::with_command(script.clone(), vec![]);
        assert!(client.capabilities().supports_dynamic_modes);
        let config = AgentSessionConfig {
            provider: "codex".into(),
            cwd: "/tmp".into(),
            mode_id: Some("auto".into()),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        assert!(session.capabilities().supports_dynamic_modes);
        assert_eq!(client.capabilities(), session.capabilities());
        assert!(!session.is_turn_active());
        assert!(session.can_stop_runtime().await.unwrap());
        let (tx, _rx) = agents_core::agent_event_channel();
        session.run("hi", &tx).await.unwrap();
        // Same mode: no respawn.
        session.set_mode("auto").await.unwrap();
        session.run("hi again", &tx).await.unwrap();
        // Different mode: respawn + resume with read-only.
        session.set_mode("plan").await.unwrap();
        assert_eq!(
            session.get_current_mode().await.unwrap().as_deref(),
            Some("plan")
        );
        session.run("plan it", &tx).await.unwrap();
        // Unknown mode refuses, current mode unchanged (no
        // silent workspace-write under a stamped typo).
        let err = session.set_mode("paln").await.unwrap_err();
        assert!(
            matches!(err, AgentsError::InvalidConfig(_))
                && err
                    .to_string()
                    .contains("unknown mode 'paln' for provider 'codex'"),
            "{err:?}"
        );
        assert_eq!(
            session.get_current_mode().await.unwrap().as_deref(),
            Some("plan")
        );
        // And back out to full-access.
        session.set_mode("full-access").await.unwrap();
        session.run("go", &tx).await.unwrap();
        let handle = session.describe_persistence().unwrap();
        session.close().await.unwrap();
        // Cross-process resume also carries the requested preset.
        let client2 = CodexClient::with_command(script, vec![]);
        let resume_config = AgentSessionConfig {
            mode_id: Some("plan".into()),
            ..config.clone()
        };
        let resumed = client2
            .resume_session(&handle, &resume_config)
            .await
            .unwrap();
        resumed.close().await.unwrap();

        let wire: Vec<Value> = std::fs::read_to_string(&log)
            .unwrap()
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect();
        let methods: Vec<&str> = wire
            .iter()
            .filter_map(|msg| msg["method"].as_str())
            .collect();
        assert_eq!(
            methods,
            vec![
                "initialize",
                "initialized",
                "thread/start",
                "turn/start",
                "turn/start",
                "initialize",
                "initialized",
                "thread/resume",
                "turn/start",
                "initialize",
                "initialized",
                "thread/resume",
                "turn/start",
                "initialize",
                "initialized",
                "thread/resume",
            ],
            "{wire:?}"
        );
        let params_for = |method: &str| -> Vec<Value> {
            wire.iter()
                .filter(|msg| msg["method"] == method)
                .map(|msg| msg["params"].clone())
                .collect()
        };
        assert_eq!(params_for("thread/start")[0]["sandbox"], "workspace-write");
        let resumes = params_for("thread/resume");
        assert_eq!(resumes.len(), 3);
        for (resume, sandbox) in
            resumes
                .iter()
                .zip(["read-only", "danger-full-access", "read-only"])
        {
            assert_eq!(resume["threadId"], "thread-9");
            assert_eq!(resume["sandbox"], sandbox);
            assert_eq!(resume["approvalPolicy"], "never");
        }
        for turn in params_for("turn/start") {
            assert!(turn.get("sandbox").is_none(), "{turn}");
            assert!(turn.get("sandboxPolicy").is_none(), "{turn}");
            assert!(turn.get("approvalPolicy").is_none(), "{turn}");
        }
        assert!(
            !std::fs::read_to_string(&log)
                .unwrap()
                .contains("sandboxPolicy"),
            "no invented turn/start sandbox shape"
        );
    }

    #[test]
    fn native_turn_id_and_failure_match_real_shapes() {
        // Shapes verified against codex-cli 0.164 app-server.
        assert_eq!(
            native_turn_id(&json!({"turn": {"id": "t1", "status": "inProgress"}})).as_deref(),
            Some("t1")
        );
        assert_eq!(
            native_turn_id(&json!({"turnId": "t2"})).as_deref(),
            Some("t2")
        );
        assert_eq!(native_turn_id(&json!({})), None);
        // Over-cap native turn ids read as absent, never retained/echoed.
        let over = "x".repeat(agents_core::MAX_PROVIDER_ID_BYTES + 1);
        assert_eq!(native_turn_id(&json!({"turn": {"id": over}})), None);
        // Stale completion from a previous turn never matches.
        assert!(completion_matches(
            &json!({"threadId":"th","turn":{"id":"t1"}}),
            "th",
            Some("t1")
        ));
        assert!(!completion_matches(
            &json!({"threadId":"th","turn":{"id":"old"}}),
            "th",
            Some("t1")
        ));
        assert!(!completion_matches(
            &json!({"threadId":"other","turn":{"id":"t1"}}),
            "th",
            Some("t1")
        ));
        assert!(completion_matches(
            &json!({"threadId":"th"}),
            "th",
            Some("t1")
        ));
        assert_eq!(
            turn_failure(&json!({"turn": {"id": "t1", "status": "completed"}})),
            None
        );
        assert_eq!(
            turn_failure(&json!({"turn": {"id": "t1", "status": "failed",
                "error": {"message": "not logged in"}}}))
            .as_deref(),
            Some("not logged in")
        );
        // Explicit terminal mapping: interrupted cancels,
        // unknown / missing / non-string status fails naming
        // the value (never fake success).
        assert_eq!(
            turn_outcome(&json!({"turn": {"id": "t1", "status": "interrupted"}})),
            TurnOutcome::Interrupted
        );
        assert_eq!(
            turn_outcome(&json!({"turn": {"id": "t1", "status": "completed"}})),
            TurnOutcome::Completed
        );
        for (params, needle) in [
            (
                json!({"turn": {"id": "t1", "status": "mystery"}}),
                "mystery",
            ),
            (
                json!({"turn": {"id": "t1", "status": "inProgress"}}),
                "inProgress",
            ),
            (json!({"turn": {"id": "t1"}}), "<missing>"),
            (json!({"turnId": "t1"}), "<missing>"),
            (json!({"turn": {"id": "t1", "status": 42}}), "42"),
        ] {
            match turn_outcome(&params) {
                TurnOutcome::Failed(message) => {
                    assert!(message.contains(needle), "{params}: {message}")
                }
                other => panic!("{params} must fail, got {other:?}"),
            }
        }
    }

    #[test]
    fn mode_policy_and_approval_helpers() {
        assert_eq!(mode_policy(Some("plan")), ("never", "read-only"));
        assert_eq!(
            mode_policy(Some("full-access")),
            ("never", "danger-full-access")
        );
        assert_eq!(mode_policy(Some("auto")), ("never", "workspace-write"));
        assert_eq!(mode_policy(None), ("never", "workspace-write"));
        let params = thread_start_params_for_mode(Some("xxx"), "/w", Some("plan"));
        assert_eq!(params["approvalPolicy"], "never");
        assert_eq!(params["sandbox"], "read-only");
        assert!(is_approval_request("item/commandExecution/requestApproval"));
        assert!(is_approval_request("applyPatchApproval"));
        assert!(!is_approval_request("item/tool/requestUserInput"));
        assert_eq!(
            completed_turn_text(&json!({"turn":{"items":[
                {"type":"agentMessage","text":"A"},
                {"type":"commandExecution","text":"x"},
                {"type":"agentMessage","text":"B"}]}})),
            "AB"
        );
        let usage = usage_from_token_notification(&json!({"tokenUsage":{"last":{
            "inputTokens":10,"cachedInputTokens":4,"outputTokens":2}}}))
        .unwrap();
        assert_eq!(usage.input_tokens, Some(10));
        assert_eq!(usage.output_tokens, Some(2));
    }

    #[test]
    fn rewind_turn_resolution_matches_real_shapes() {
        // thread/read includeTurns shape verified on codex-cli 0.164.
        // Multi-part content concatenates ("al"+"pha").
        let read = json!({ "thread": { "turns": [
            { "id": "turn-1", "items": [
                { "type": "userMessage", "content": [
                    { "type": "text", "text": "al" },
                    { "type": "text", "text": "pha" } ] },
                { "type": "agentMessage", "text": "stored" } ] },
            { "id": "turn-2", "items": [
                { "type": "userMessage", "content": [{ "type": "text", "text": "beta" }] },
                { "type": "userMessage", "content": [{ "type": "text", "text": "steered" }] } ] },
            { "id": "turn-3", "items": [
                { "type": "userMessage", "content": [{ "type": "text", "text": "beta" }] } ] },
        ] } });
        let target = |text: &str, ordinal: Option<usize>| RewindTarget {
            message_id: "m".into(),
            text: text.into(),
            ordinal,
        };
        assert_eq!(
            resolve_rewind_turn(&read, &target("alpha", Some(0))).unwrap(),
            (0, "turn-1")
        );
        // Duplicate text disambiguated by ordinal (steered counts).
        assert_eq!(
            resolve_rewind_turn(&read, &target("beta", Some(3))).unwrap(),
            (2, "turn-3")
        );
        assert!(matches!(
            resolve_rewind_turn(&read, &target("beta", None)),
            Err(AgentsError::RewindAmbiguous { matches: 2 })
        ));
        // Steered message cannot be cut at turn granularity.
        assert!(matches!(
            resolve_rewind_turn(&read, &target("steered", Some(2))),
            Err(AgentsError::RewindNotApplied)
        ));
        assert!(matches!(
            resolve_rewind_turn(&read, &target("nope", Some(9))),
            Err(AgentsError::RewindMessageNotFound { .. })
        ));
        // Ordinal out of range with no batch/steer divergence
        // still falls back to the unique exact match.
        assert_eq!(
            resolve_rewind_turn(&read, &target("alpha", Some(9))).unwrap(),
            (0, "turn-1")
        );
        // Batch-joined first turn (parts split across the
        // join): `b` rode inside `a\nb` at ordinal 0; the
        // later unique `b` turn is a different prompt and
        // must not be cut instead.
        let batch = json!({ "thread": { "turns": [
            { "id": "turn-1", "items": [
                { "type": "userMessage", "content": [
                    { "type": "text", "text": "a\n" },
                    { "type": "text", "text": "b" } ] } ] },
            { "id": "turn-2", "items": [
                { "type": "userMessage", "content": [{ "type": "text", "text": "b" }] } ] },
        ] } });
        assert!(matches!(
            resolve_rewind_turn(&batch, &target("b", Some(0))),
            Err(AgentsError::RewindNotApplied)
        ));
        // Component ordinal inside the batch span (b is the
        // second queued row) refuses the same way.
        assert!(matches!(
            resolve_rewind_turn(&batch, &target("b", Some(1))),
            Err(AgentsError::RewindNotApplied)
        ));
        // The later `b` itself (ordinal past the span)
        // still resolves by unique exact match.
        assert_eq!(
            resolve_rewind_turn(&batch, &target("b", Some(2))).unwrap(),
            (1, "turn-2")
        );
        // Over-cap matched turn id refuses instead of
        // being echoed into the fork request.
        let over = "x".repeat(agents_core::MAX_PROVIDER_ID_BYTES + 1);
        let huge = json!({ "thread": { "turns": [
            { "id": over, "items": [
                { "type": "userMessage", "content": [{ "type": "text", "text": "alpha" }] } ] },
        ] } });
        assert!(matches!(
            resolve_rewind_turn(&huge, &target("alpha", Some(0))),
            Err(AgentsError::RewindNotApplied)
        ));
        // Fork verification is borrowed and shared: exact
        // prefix for a cut, full history for fork_current.
        let fork_prefix = json!({ "thread": { "turns": [
            { "id": "f1", "items": [
                { "type": "userMessage", "content": [
                    { "type": "text", "text": "alpha" } ] } ] },
        ] } });
        assert!(verify_fork_history(&read, &fork_prefix, Some(1)));
        assert!(!verify_fork_history(&read, &fork_prefix, Some(2)));
        assert!(!verify_fork_history(&read, &fork_prefix, None));
        assert!(verify_fork_history(&read, &read, None));
    }

    #[tokio::test]
    async fn oversize_thread_and_approval_ids_refused() {
        // Byte cap beside the count cap: a 100 KiB thread id
        // refuses creation instead of being retained/persisted
        // and echoed in every thread/* request, and an
        // approval whose itemId makes the derived permission
        // id over-cap is declined at once instead of being
        // stored/surfaced x64.
        let config = AgentSessionConfig {
            provider: "codex".into(),
            cwd: "/tmp".into(),
            model: Some("gpt-5".into()),
            ..Default::default()
        };
        let dir = tempfile::tempdir().unwrap();
        let script = crate::write_mock_script(
            dir.path(),
            "mock-codex.sh",
            r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{}}"
      ;;
    *'"method":"thread/start"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      awk -v id="$id" 'BEGIN { printf "{\"jsonrpc\":\"2.0\",\"id\":%s,\"result\":{\"thread\":{\"id\":\"", id; for (i = 0; i < 102400; i++) printf "x"; printf "\"}}}\n" }'
      ;;
  esac
done
"#,
        );
        let client = CodexClient::with_command(script, vec![]);
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(15),
            client.create_session(&config),
        )
        .await
        .expect("oversize create must settle bounded")
        .err()
        .expect("oversize thread id created a session");
        assert!(
            err.to_string()
                .contains("AppServer thread/start thread id exceeds the 8192 byte provider id cap"),
            "{err}"
        );
        assert!(err.to_string().len() < 256, "value echoed: {err}");
        // Oversize approval itemId.
        let dir = tempfile::tempdir().unwrap();
        let answers = dir.path().join("answers.log");
        let script_body = format!(
            r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{}}}}"
      ;;
    *'"method":"thread/start"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"thread\":{{\"id\":\"thread-1\"}}}}}}"
      ;;
    *'"method":"turn/start"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"turn\":{{\"id\":\"native-1\"}}}}}}"
      awk 'BEGIN {{ printf "{{\"jsonrpc\":\"2.0\",\"id\":99,\"method\":\"item/commandExecution/requestApproval\",\"params\":{{\"threadId\":\"thread-1\",\"itemId\":\""; for (i = 0; i < 102400; i++) printf "x"; printf "\",\"command\":\"ls\"}}}}\n" }}'
      printf '%s\n' '{{"jsonrpc":"2.0","method":"turn/completed","params":{{"threadId":"thread-1","turn":{{"id":"native-1","status":"completed"}}}}}}'
      ;;
    *'"decision":"decline"'*)
      echo decline >> '{}'
      ;;
  esac
done
"#,
            answers.display()
        );
        let script = crate::write_mock_script(dir.path(), "mock-codex.sh", &script_body);
        let client = CodexClient::with_command(script, vec![]);
        let session = client.create_session(&config).await.unwrap();
        let (tx, mut rx) = agents_core::agent_event_channel();
        let result =
            tokio::time::timeout(std::time::Duration::from_secs(15), session.run("hi", &tx))
                .await
                .expect("turn must complete")
                .unwrap();
        assert!(!result.canceled);
        drop(tx);
        let mut requested = 0usize;
        while let Some(event) = rx.recv().await {
            if matches!(event, AgentStreamEvent::PermissionRequested { .. }) {
                requested += 1;
            }
        }
        assert_eq!(requested, 0, "oversize approval id surfaced");
        assert!(session.get_pending_permissions().is_empty());
        let mut declined = 0usize;
        for _ in 0..50 {
            declined = std::fs::read_to_string(&answers)
                .map(|text| text.lines().count())
                .unwrap_or(0);
            if declined >= 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert_eq!(declined, 1, "oversize approval not declined at once");
        session.close().await.unwrap();
    }

    /// Full AppServer loop against a mock `codex` (shell script speaking
    /// the AppServer protocol): initialize → thread/start → turn/start
    /// with streamed deltas → turn/completed.
    #[tokio::test]
    async fn app_server_run_against_mock() {
        const MOCK_SCRIPT: &str = r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"userAgent\":\"codex-test/1.0\"}}"
      ;;
    *'"method":"thread/start"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"thread\":{\"id\":\"thread-1\"}}}"
      ;;
    *'"method":"turn/start"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{}}"
      printf '%s\n' '{"jsonrpc":"2.0","method":"turn/started","params":{"turnId":"child-turn","threadId":"child-1","turn":{"id":"child-turn","status":"inProgress"}}}'
      printf '%s\n' '{"jsonrpc":"2.0","method":"item/agentMessage/delta","params":{"itemId":"ci1","delta":"CHILD","threadId":"child-1"}}'
      printf '%s\n' '{"jsonrpc":"2.0","method":"turn/completed","params":{"turnId":"child-turn","threadId":"child-1","turn":{"id":"child-turn","status":"completed"}}}'
      printf '%s\n' '{"jsonrpc":"2.0","method":"item/agentMessage/delta","params":{"itemId":"i1","delta":"Hello ","threadId":"thread-1"}}'
      printf '%s\n' '{"jsonrpc":"2.0","method":"turn/started","params":{"turnId":"native-turn-1","threadId":"thread-1","turn":{"id":"native-turn-1","status":"inProgress"}}}'
      printf '%s\n' '{"jsonrpc":"2.0","method":"turn/completed","params":{"turnId":"native-turn-1","threadId":"thread-1","turn":{"id":"native-turn-1","status":"completed"}}}'
      ;;
    *'"method":"turn/interrupt"'*|*'"method":"thread/resume"'*|*'"method":"thread/unarchive"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{}}"
      ;;
  esac
done
"#;
        let dir = std::env::temp_dir().join(format!("agents-codex-mock-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "mock-codex.sh", MOCK_SCRIPT);

        let client = CodexClient::with_command(script.clone(), vec![]);
        assert!(client.is_available().await);
        let config = AgentSessionConfig {
            provider: "codex".into(),
            cwd: "/tmp".into(),
            model: Some("gpt-5".into()),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        let (tx, mut rx) = agents_core::agent_event_channel();
        let result = session.run("hi", &tx).await.unwrap();
        assert_eq!(result.final_text, "Hello ");
        assert_eq!(result.session_id, "thread-1");
        drop(tx);
        let mut saw_text = false;
        let mut saw_completed = false;
        let mut saw_child = false;
        while let Some(event) = rx.recv().await {
            match event {
                AgentStreamEvent::Timeline { item, .. } => {
                    if let agents_core::TimelineKind::AssistantMessage { text, .. } = item.kind {
                        assert_eq!(text, "Hello ");
                        saw_text = true;
                    }
                }
                AgentStreamEvent::TurnCompleted { .. } => saw_completed = true,
                AgentStreamEvent::ProviderSubagent { event, .. }
                    if event["descriptor"]["id"] == "child-1"
                        || event["subagentId"] == "child-1" =>
                {
                    saw_child = true;
                }
                _ => {}
            }
        }
        assert!(saw_text && saw_completed && saw_child);
        // No active turn now: steering must report false.
        assert!(!session
            .steer_active_turn("more", "codex-turn-1")
            .await
            .unwrap());
        let handle = session.describe_persistence().unwrap();
        assert_eq!(handle.session_id, "thread-1");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn interrupt_settles_canceled_and_stale_completion_ignored() {
        // Turn 1 is interrupted (completed arrives in the drain);
        // turn 2 first receives a stale completion for turn 1's
        // native id, which must not settle it, then its own
        // delta + completion. Interrupt settles canceled.
        const MOCK: &str = r#"#!/usr/bin/env python3
import sys, json
turns = 0
for line in sys.stdin:
    msg = json.loads(line)
    method = msg.get("method")
    mid = msg.get("id")
    def send(obj):
        print(json.dumps(obj), flush=True)
    if method == "initialize":
        send({"jsonrpc":"2.0","id":mid,"result":{}})
    elif method == "thread/start":
        send({"jsonrpc":"2.0","id":mid,"result":{"thread":{"id":"thread-1"}}})
    elif method == "turn/start":
        turns += 1
        send({"jsonrpc":"2.0","id":mid,"result":{"turn":{"id":f"native-{turns}"}}})
        send({"jsonrpc":"2.0","method":"turn/started","params":{"threadId":"thread-1","turn":{"id":f"native-{turns}"}}})
        if turns == 2:
            send({"jsonrpc":"2.0","method":"turn/completed","params":{"threadId":"thread-1","turn":{"id":"native-1","status":"completed"}}})
            send({"jsonrpc":"2.0","method":"item/agentMessage/delta","params":{"threadId":"thread-1","itemId":"m2","delta":"second"}})
            send({"jsonrpc":"2.0","method":"turn/completed","params":{"threadId":"thread-1","turn":{"id":"native-2","status":"completed"}}})
    elif method == "turn/interrupt":
        send({"jsonrpc":"2.0","id":mid,"result":{}})
        send({"jsonrpc":"2.0","method":"turn/completed","params":{"threadId":"thread-1","turn":{"id":"native-1","status":"interrupted"}}})
"#;
        let dir = std::env::temp_dir().join(format!("agents-codex-int-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "mock.py", MOCK);
        let client = CodexClient::with_command(script, vec![]);
        let config = AgentSessionConfig {
            provider: "codex".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        let (tx, _rx) = agents_core::agent_event_channel();
        let run_session = session.clone();
        let run = tokio::spawn(async move { run_session.run("hi", &tx).await });
        crate::wait_until(|| session.is_turn_active(), "turn never became active").await;
        session.interrupt().await.unwrap();
        let result = tokio::time::timeout(std::time::Duration::from_secs(10), run)
            .await
            .expect("interrupt hung")
            .unwrap()
            .unwrap();
        assert!(result.canceled, "interrupt must settle canceled");
        let (tx, _rx) = agents_core::agent_event_channel();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            session.run("again", &tx),
        )
        .await
        .expect("second turn hung")
        .unwrap();
        assert!(!result.canceled);
        assert_eq!(result.final_text, "second");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn terminal_status_mapping_on_mock_wire() {
        // turn/completed status mapping on the wire:
        // interrupted (incl. before acceptance) settles
        // canceled, unknown/missing status fails naming the
        // value, and the session stays usable afterwards.
        const MOCK: &str = r#"#!/usr/bin/env python3
import sys, json
turns = 0
for line in sys.stdin:
    msg = json.loads(line)
    method = msg.get("method")
    mid = msg.get("id")
    def send(obj):
        print(json.dumps(obj), flush=True)
    if method == "initialize":
        send({"jsonrpc":"2.0","id":mid,"result":{}})
    elif method == "thread/start":
        send({"jsonrpc":"2.0","id":mid,"result":{"thread":{"id":"thread-1"}}})
    elif method == "turn/start":
        turns += 1
        prompt = msg["params"]["input"][0]["text"]
        turn = {"id": f"native-{turns}"}
        if "missing-status" not in prompt:
            turn["status"] = (
                "interrupted" if "interrupted" in prompt
                else "mystery" if "unknown-status" in prompt
                else "completed"
            )
        completed = {"jsonrpc":"2.0","method":"turn/completed",
                     "params":{"threadId":"thread-1","turn":turn}}
        if "early-interrupted" in prompt:
            send(completed)
        send({"jsonrpc":"2.0","id":mid,"result":{"turn":{"id":f"native-{turns}"}}})
        send({"jsonrpc":"2.0","method":"item/agentMessage/delta",
              "params":{"threadId":"thread-1","itemId":"m","delta":"partial"}})
        if "early-interrupted" not in prompt:
            send(completed)
"#;
        let dir = tempfile::tempdir().unwrap();
        let script = crate::write_mock_script(dir.path(), "mock.py", MOCK);
        let client = CodexClient::with_command(script, vec![]);
        let config = AgentSessionConfig {
            provider: "codex".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        for prompt in ["interrupted", "early-interrupted"] {
            let (tx, mut rx) = agents_core::agent_event_channel();
            let result = session.run(prompt, &tx).await.unwrap();
            assert!(result.canceled, "{prompt}: {result:?}");
            drop(tx);
            let mut canceled = false;
            while let Some(event) = rx.recv().await {
                match event {
                    AgentStreamEvent::TurnCanceled { .. } => canceled = true,
                    AgentStreamEvent::TurnCompleted { .. } => {
                        panic!("{prompt} must not complete the turn")
                    }
                    _ => {}
                }
            }
            assert!(canceled, "{prompt} must emit TurnCanceled");
        }
        for (prompt, needle) in [
            ("unknown-status", "mystery"),
            ("missing-status", "<missing>"),
        ] {
            let (tx, mut rx) = agents_core::agent_event_channel();
            let err = session.run(prompt, &tx).await.unwrap_err();
            assert!(err.to_string().contains(needle), "{prompt}: {err}");
            drop(tx);
            let mut failed = false;
            while let Some(event) = rx.recv().await {
                match event {
                    AgentStreamEvent::TurnFailed { error, .. } => {
                        assert!(error.contains(needle), "{prompt}: {error}");
                        failed = true;
                    }
                    AgentStreamEvent::TurnCompleted { .. } => {
                        panic!("{prompt} must not complete the turn")
                    }
                    _ => {}
                }
            }
            assert!(failed, "{prompt} must emit TurnFailed");
        }
        // Session stays usable: explicit completed succeeds.
        let (tx, _rx) = agents_core::agent_event_channel();
        let result = session.run("hello", &tx).await.unwrap();
        assert!(!result.canceled);
        assert_eq!(result.final_text, "partial");
    }

    #[tokio::test]
    async fn idle_flood_does_not_strand_turn_acceptance() {
        // After thread/start the server floods idle notifications
        // past the bounded incoming capacity, then blocks on its
        // stdout pipe. The turn/start acceptance response sits
        // behind the flood: run() must drain while awaiting it
        // instead of hanging, and the turn's own delta/completed
        // (after the response in stream order) must survive.
        const MOCK_SCRIPT: &str = r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{}}"
      ;;
    *'"method":"thread/start"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"thread\":{\"id\":\"thread-1\"}}}"
      i=0
      while [ $i -lt 3000 ]; do
        printf '%s\n' '{"jsonrpc":"2.0","method":"mcpServer/startupStatus/updated","params":{"threadId":"thread-1"}}'
        i=$((i+1))
      done
      ;;
    *'"method":"turn/start"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"turn\":{\"id\":\"native-turn-1\"}}}"
      printf '%s\n' '{"jsonrpc":"2.0","method":"item/agentMessage/delta","params":{"threadId":"thread-1","itemId":"m1","delta":"done"}}'
      printf '%s\n' '{"jsonrpc":"2.0","method":"turn/completed","params":{"threadId":"thread-1","turn":{"id":"native-turn-1","status":"completed"}}}'
      ;;
  esac
done
"#;
        let dir = std::env::temp_dir().join(format!("agents-codex-flood-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "mock-codex.sh", MOCK_SCRIPT);
        let client = CodexClient::with_command(script, vec![]);
        let config = AgentSessionConfig {
            provider: "codex".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.create_inner(&config).await.unwrap();
        // Idle flood fills the bounded incoming queue.
        crate::wait_until(
            || {
                session
                    .incoming
                    .lock()
                    .unwrap()
                    .as_ref()
                    .map(|rx| rx.len() >= crate::TRANSPORT_INCOMING_CAPACITY)
                    .unwrap_or(false)
            },
            "idle flood never filled the incoming queue",
        )
        .await;
        let (tx, _rx) = agents_core::agent_event_channel();
        let result = timeout(Duration::from_secs(15), session.run("hi", &tx))
            .await
            .expect("turn acceptance behind idle flood must not hang")
            .unwrap();
        assert_eq!(result.final_text, "done");
        session.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn pre_response_flood_and_acceptance_error_recover() {
        // Turn 1: acceptance fails with a JSON-RPC error — the
        // session must stay usable (receiver restored, active
        // cleared), not brick on "already has a running turn".
        // Turn 2: 3000 deltas + turn/completed arrive BEFORE the
        // acceptance response; they must be processed, not
        // discarded, and the early completion stashed.
        const MOCK_SCRIPT: &str = r#"#!/bin/sh
count=0
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{}}"
      ;;
    *'"method":"thread/start"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"thread\":{\"id\":\"thread-1\"}}}"
      ;;
    *'"method":"turn/start"'*)
      count=$((count+1))
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      if [ $count -eq 1 ]; then
        printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"error\":{\"code\":-32000,\"message\":\"busy\"}}"
        printf '%s\n' '{"jsonrpc":"2.0","method":"mcpServer/startupStatus/updated","params":{"threadId":"thread-1"}}'
      else
        i=0
        while [ $i -lt 3000 ]; do
          printf '%s\n' '{"jsonrpc":"2.0","method":"item/agentMessage/delta","params":{"threadId":"thread-1","itemId":"m1","delta":"x"}}'
          i=$((i+1))
        done
        printf '%s\n' '{"jsonrpc":"2.0","method":"turn/completed","params":{"threadId":"thread-1","turn":{"id":"native-turn-2","status":"completed"}}}'
        printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"turn\":{\"id\":\"native-turn-2\"}}}"
      fi
      ;;
  esac
done
"#;
        let dir = std::env::temp_dir().join(format!("agents-codex-preresp-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "mock-codex.sh", MOCK_SCRIPT);
        let client = CodexClient::with_command(script, vec![]);
        let config = AgentSessionConfig {
            provider: "codex".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        let (tx, mut rx) = agents_core::agent_event_channel();
        let drain = tokio::spawn(async move {
            let mut failed = 0;
            while let Some(event) = rx.recv().await {
                if matches!(event, AgentStreamEvent::TurnFailed { .. }) {
                    failed += 1;
                }
            }
            failed
        });
        let first = timeout(Duration::from_secs(15), session.run("hi", &tx))
            .await
            .expect("acceptance error must not hang");
        assert!(first.is_err(), "{first:?}");
        let second = timeout(Duration::from_secs(15), session.run("again", &tx))
            .await
            .expect("pre-response flood must not hang")
            .unwrap();
        assert_eq!(second.final_text.len(), 3000);
        drop(tx);
        assert_eq!(drain.await.unwrap(), 1);
        session.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn abort_run_marks_session_dead_and_clears_active() {
        // Aborting the turn future dropped the incoming
        // receiver and left active_turn_id stale. The
        // receiver guard marks the session dead instead.
        let dir = tempfile::tempdir().unwrap();
        let script = crate::write_mock_script(dir.path(), "fake", "#!/bin/sh\ncat >/dev/null\n");
        let (transport, incoming) = JsonRpcTransport::spawn(&script, &[], "/tmp", "codex-test")
            .await
            .unwrap();
        let session = Arc::new(test_session(transport, incoming));
        session.pending_permissions.insert(
            "perm-1".into(),
            (
                json!(1),
                AgentPermissionRequest {
                    id: "perm-1".into(),
                    provider: "codex".into(),
                    name: "Bash".into(),
                    kind: "tool".into(),
                    title: None,
                    description: None,
                    input: None,
                    detail: None,
                },
            ),
        );
        let (tx, _rx) = agents_core::agent_event_channel();
        let run_session = session.clone();
        let task = tokio::spawn(async move { run_session.run("hi", &tx).await });
        crate::wait_until(|| session.is_turn_active(), "turn never became active").await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(session.is_dead(), "aborted session not marked dead");
        assert!(!session.is_turn_active(), "stale active turn id");
        assert!(session.get_pending_permissions().is_empty());
        let (tx, _rx) = agents_core::agent_event_channel();
        let err = session.run("again", &tx).await.unwrap_err();
        assert!(err.to_string().contains("closed"), "{err}");
    }
}
