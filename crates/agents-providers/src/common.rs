//! Shared session boilerplate for provider adapters.
//!
//! Every adapter implements the same `AgentSession` surface with
//! small per-provider deltas; the identical pieces (timeline event
//! shape, turn-id minting, runtime info, persistence handle) live
//! here so a shape change lands once. Per-provider quirks stay at
//! the call sites: turn-id prefixes are NOT always the provider id
//! (custom-provider sessions keep the base prefix), and cancel /
//! error epilogues differ per provider, so those are not unified.

use agents_core::provider::AgentPermissionResponse;
use agents_core::{
    AgentMode, AgentModelDefinition, AgentStreamEvent, AgentsError, PersistenceHandle, Result,
    RuntimeInfo, TimelineItem, TimelineKind,
};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

pub(crate) fn timeline_event(
    provider: &str,
    turn_id: &str,
    kind: TimelineKind,
) -> AgentStreamEvent {
    AgentStreamEvent::Timeline {
        item: TimelineItem::new(Some(turn_id.to_string()), kind),
        provider: provider.to_string(),
        turn_id: Some(turn_id.to_string()),
        timestamp: None,
        turn_metrics: None,
    }
}

/// Mint the next turn id. `prefix` is the base provider prefix,
/// which for custom-provider sessions deliberately differs from
/// the session's provider id.
pub(crate) fn mint_turn(counter: &AtomicU64, prefix: &str) -> String {
    let turn_no = counter.fetch_add(1, Ordering::SeqCst) + 1;
    crate::unique_turn_id(prefix, turn_no)
}

pub(crate) fn runtime_info(
    provider: String,
    session_id: Option<String>,
    model: Option<String>,
    thinking_option_id: Option<String>,
    mode_id: Option<String>,
) -> RuntimeInfo {
    RuntimeInfo {
        provider,
        session_id,
        model,
        thinking_option_id,
        mode_id,
        extra: None,
    }
}

pub(crate) fn persistence_handle(provider: String, session_id: String) -> PersistenceHandle {
    PersistenceHandle {
        provider,
        session_id,
        native_handle: None,
        metadata: None,
    }
}

/// The deliverable-or-refuse fields of a permission
/// response: `(approve, selected_action_id, deny_message)`,
/// with empty strings normalized to `None` (an empty value
/// carries nothing to deliver, like empty `updatedInput`).
/// Drivers validate these against their own wire shape
/// BEFORE removing the pending request: a field the driver
/// cannot deliver is refused with the request still
/// answerable, never acked and silently dropped.
pub(crate) fn permission_response_fields(
    response: &AgentPermissionResponse,
) -> (bool, Option<&str>, Option<&str>) {
    fn nonempty(value: &Option<String>) -> Option<&str> {
        value.as_deref().filter(|v| !v.is_empty())
    }
    match response {
        AgentPermissionResponse::Allow {
            selected_action_id, ..
        } => (true, nonempty(selected_action_id), None),
        AgentPermissionResponse::Deny {
            selected_action_id,
            message,
            ..
        } => (false, nonempty(selected_action_id), nonempty(message)),
    }
}

/// Refusal for a permission-response field this driver has
/// no proven wire shape to deliver.
pub(crate) fn undeliverable_permission_field(provider: &str, field: &str) -> AgentsError {
    AgentsError::InvalidConfig(format!(
        "{field} is not supported by provider '{provider}' permission responses; answer without it (the request is still pending)"
    ))
}

/// One catalog mode. `is_unattended` is explicit at every
/// call site: `Some(true)` only for a mode proven to run
/// without human approval (Claude `bypassPermissions`,
/// Codex/OpenCode `full-access`), `Some(false)` for a known
/// attended mode, and `None` when the semantics are unknown
/// (ACP-advertised and MSP modes) — absent on the wire, never
/// a guessed `false` a consumer could read as attended.
pub(crate) fn mode(id: &str, label: &str, is_unattended: Option<bool>) -> AgentMode {
    AgentMode {
        id: id.to_string(),
        label: label.to_string(),
        description: None,
        icon: None,
        color_tier: None,
        is_unattended,
    }
}

/// Validate a requested mode against the driver's own mode
/// spec (the static `ProviderSpec` modes, MSP/mock catalog
/// modes, or — for ACP — the values the agent advertised).
/// Absent means the driver default; a present-but-blank id
/// and an id outside the spec reject as
/// [`AgentsError::InvalidConfig`] with the core's
/// known-mode message, instead of the driver silently
/// landing on its default (Claude no `--permission-mode`,
/// Codex `workspace-write`, OpenCode `build`, Pi ignoring
/// the selection) while runtime info stamps the requested
/// typo. Every driver runs this at session create/resume
/// (a legacy record carrying a bad mode fails explicitly
/// there) and in `set_mode` before any state moves.
pub(crate) fn validate_mode(
    provider: &str,
    modes: &[AgentMode],
    mode_id: Option<&str>,
) -> Result<()> {
    let Some(mode_id) = mode_id else {
        return Ok(());
    };
    if mode_id.trim().is_empty() {
        return Err(AgentsError::InvalidConfig(
            "modeId must not be empty".into(),
        ));
    }
    if modes.iter().any(|mode| mode.id == mode_id) {
        return Ok(());
    }
    let known = if modes.is_empty() {
        "none".to_string()
    } else {
        modes
            .iter()
            .map(|mode| mode.id.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    };
    Err(AgentsError::InvalidConfig(format!(
        "unknown mode '{mode_id}' for provider '{provider}' (known: {known})"
    )))
}

/// Refuse a `set_mode` that a mode-overriding
/// `providerOptions` value would silently undo. At
/// create/resume the option wins over the mode preset
/// (docs/custom-providers.md): Claude `permissionMode`
/// over `--permission-mode`, Codex `approval_policy` /
/// `sandbox_mode` over the thread preset, OpenCode
/// `agent` over the mode's serve/`run` agent. Stamping
/// the requested mode anyway would report a mode (and
/// its catalog `isUnattended`) the session does not run
/// under, so the setter refuses before any state moves,
/// naming each mismatching key. An option equal to the
/// target mode's preset is the same effective value and
/// passes: `permissionMode: "plan"` allows `plan`,
/// `approval_policy: "never"` matches every Codex mode
/// (its sandbox half must still match), and
/// `agent: "build"` allows `build` and `full-access`
/// (both run the `build` agent; `full-access` differs
/// only in permission auto-reply / `--auto`, which the
/// mode itself controls). A value no mode preset equals
/// (Claude `auto`/`dontAsk`, a granular Codex
/// `approval_policy` object, a custom OpenCode agent)
/// refuses every mode. `null` is unset and passes.
/// `provider` is the registered id named in the error;
/// `base_id` selects the preset table, so custom
/// providers extending a base inherit its rule.
pub(crate) fn validate_set_mode_overrides(
    provider: &str,
    base_id: &str,
    mode_id: &str,
    options: Option<&ProviderOptions>,
) -> Result<()> {
    // (key, target mode's preset value for that key);
    // `None` preset: no mode runs that value, so any
    // non-null option mismatches.
    let presets: &[(&str, Option<&str>)] = match base_id {
        "claude" => &[(
            "permissionMode",
            match mode_id {
                "default" | "plan" | "acceptEdits" | "bypassPermissions" => Some(mode_id),
                _ => None,
            },
        )],
        "codex" => &[
            (
                "approval_policy",
                match mode_id {
                    "auto" | "plan" | "full-access" => Some("never"),
                    _ => None,
                },
            ),
            (
                "sandbox_mode",
                match mode_id {
                    "auto" => Some("workspace-write"),
                    "plan" => Some("read-only"),
                    "full-access" => Some("danger-full-access"),
                    _ => None,
                },
            ),
        ],
        "opencode" => &[(
            "agent",
            match mode_id {
                "build" | "full-access" => Some("build"),
                "plan" => Some("plan"),
                _ => None,
            },
        )],
        _ => return Ok(()),
    };
    let mismatched: Vec<&str> = presets
        .iter()
        .filter(|(key, preset)| {
            option_value(options, key).is_some_and(|value| value.as_str() != *preset)
        })
        .map(|(key, _)| *key)
        .collect();
    if mismatched.is_empty() {
        return Ok(());
    }
    let keys = mismatched
        .iter()
        .map(|key| format!("providerOptions.{key}"))
        .collect::<Vec<_>>()
        .join(", ");
    Err(AgentsError::InvalidConfig(format!(
        "set_mode '{mode_id}' for provider '{provider}' would not take \
         effect: {keys} overrides the mode preset (providerOptions win \
         over the mode at create/resume); mode unchanged — choose the \
         mode matching {keys} if one exists, or create a new agent \
         without the overriding option (or clear the provider default) \
         to switch modes"
    )))
}

pub(crate) fn model(provider: &str, id: &str, label: &str) -> AgentModelDefinition {
    AgentModelDefinition {
        provider: provider.to_string(),
        id: id.to_string(),
        aliases: None,
        is_selectable: Some(true),
        label: label.to_string(),
        description: None,
        is_default: Some(false),
        context_window_max_tokens: None,
        thinking_options: None,
        default_thinking_option_id: None,
        legacy: None,
    }
}

/// The catalog model flagged default, if any. Custom providers
/// flag their first configured model (registry), so a session
/// created without an explicit model uses it instead of falling
/// through to the CLI's own default — which for a custom endpoint
/// is usually a model the endpoint does not serve (dogfood
/// loop 8: claude-ultra without --model asked the endpoint for
/// the CLI-default model and failed). Built-in catalogs flag no
/// default, preserving CLI-default behaviour there.
pub(crate) fn default_model(models: &[AgentModelDefinition]) -> Option<String> {
    models
        .iter()
        .find(|m| m.is_default == Some(true))
        .map(|m| m.id.clone())
}

/// Catalog view over an adapter's own model list, for
/// `validate_thinking_option` at session creation: the
/// selected model's declared `thinkingOptions` (configured
/// models carry them; static lists declare none) bound the
/// accepted ids, exactly as the core's fetched-catalog check
/// does at agent creation.
pub(crate) fn models_catalog(
    models: &[AgentModelDefinition],
) -> agents_core::provider::ProviderCatalog {
    agents_core::provider::ProviderCatalog {
        models: models.to_vec(),
        ..Default::default()
    }
}

// -- providerOptions validation (docs/custom-providers.md) -------
//
// Claude, Codex, and OpenCode own a known option set and reject
// unknown keys (and ill-typed values) with a key-specific error;
// every other provider rejects any non-`null` value key-specific
// (the trait default, capability `supportsProviderOptions`).
// A `null` value means "unset" for every key: deep-merging agent
// options over provider defaults uses `null` to clear a default,
// so a `null`-only record passes non-consuming drivers (and
// consuming drivers for their known keys). The known sets
// below are the documented contract; consumption lives in each
// adapter (codex.rs thread config, claude.rs argv, opencode.rs
// prompt body, cli.rs one-shot argv).

use agents_core::provider::{provider_option_error, validate_known_provider_options};
use serde_json::Value;
use std::collections::HashMap;

pub(crate) type ProviderOptions = HashMap<String, Value>;

/// Codex options are `config.toml` keys (snake_case), passed in
/// the AppServer thread `config` object; `sandbox_mode` /
/// `approval_policy` also override the mode preset's top-level
/// `sandbox` / `approvalPolicy`, `service_tier` (or legacy
/// `fast_mode`) sets the turn `serviceTier`, and `plan_mode`
/// folds into `config.features.plan_mode`.
pub(crate) const CODEX_OPTION_KEYS: &[&str] = &[
    "approval_policy",
    "fast_mode",
    "features",
    "model_reasoning_effort",
    "model_verbosity",
    "personality",
    "plan_mode",
    "sandbox_mode",
    "sandbox_workspace_write",
    "service_tier",
    "shell_environment_policy",
    "web_search",
];

/// Claude options map onto launch argv (claude.rs).
pub(crate) const CLAUDE_OPTION_KEYS: &[&str] = &[
    "allowedTools",
    "appendSystemPrompt",
    "disallowedTools",
    "effort",
    "maxTurns",
    "permissionMode",
    "settings",
    "ultracode",
];

/// OpenCode options map onto the serve prompt body (`agent`,
/// `variant`, `system`, `tools`) and session-create `title`.
pub(crate) const OPENCODE_OPTION_KEYS: &[&str] = &["agent", "system", "title", "tools", "variant"];

/// Merge the composed session system prompt with a
/// provider-option prompt (Claude `appendSystemPrompt`,
/// OpenCode `system`): non-blank parts trimmed and joined
/// blank-line separated, composed prompt first and the
/// provider option after it, so neither silently replaces
/// the other. `None` when both are absent/blank.
pub(crate) fn merge_system_prompt(
    system_prompt: Option<&str>,
    option_prompt: Option<&str>,
) -> Option<String> {
    let parts: Vec<&str> = [system_prompt, option_prompt]
        .into_iter()
        .flatten()
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .collect();
    if parts.is_empty() {
        None
    } else {
        Some(parts.join("\n\n"))
    }
}

/// The option value for `key`, treating `null` as unset.
pub(crate) fn option_value<'a>(
    options: Option<&'a ProviderOptions>,
    key: &str,
) -> Option<&'a Value> {
    options
        .and_then(|options| options.get(key))
        .filter(|value| !value.is_null())
}

fn err(key: &str, message: &str) -> AgentsError {
    provider_option_error(key, message)
}

fn check_string(options: &ProviderOptions, key: &str, allowed: Option<&[&str]>) -> Result<()> {
    match option_value(Some(options), key) {
        None => Ok(()),
        Some(Value::String(value)) if !value.trim().is_empty() => match allowed {
            Some(allowed) if !allowed.contains(&value.as_str()) => {
                Err(err(key, &format!("must be one of {}", allowed.join(", "))))
            }
            _ => Ok(()),
        },
        Some(_) => Err(err(key, "must be a non-empty string")),
    }
}

fn check_bool(options: &ProviderOptions, key: &str) -> Result<()> {
    match option_value(Some(options), key) {
        None | Some(Value::Bool(_)) => Ok(()),
        Some(_) => Err(err(key, "must be a boolean")),
    }
}

fn check_object(options: &ProviderOptions, key: &str) -> Result<()> {
    match option_value(Some(options), key) {
        None | Some(Value::Object(_)) => Ok(()),
        Some(_) => Err(err(key, "must be an object")),
    }
}

fn check_string_list(options: &ProviderOptions, key: &str) -> Result<()> {
    match option_value(Some(options), key) {
        None => Ok(()),
        Some(Value::Array(items))
            if items
                .iter()
                .all(|item| item.as_str().is_some_and(|s| !s.trim().is_empty())) =>
        {
            Ok(())
        }
        Some(_) => Err(err(key, "must be an array of non-empty strings")),
    }
}

fn validate_codex_options(provider: &str, options: &ProviderOptions) -> Result<()> {
    validate_known_provider_options(provider, Some(options), CODEX_OPTION_KEYS)?;
    check_string(
        options,
        "sandbox_mode",
        Some(&["read-only", "workspace-write", "danger-full-access"]),
    )?;
    // approval_policy is an enum string or a granular object.
    match option_value(Some(options), "approval_policy") {
        None | Some(Value::Object(_)) => {}
        Some(_) => check_string(
            options,
            "approval_policy",
            Some(&["untrusted", "on-failure", "on-request", "never"]),
        )?,
    }
    check_string(options, "service_tier", None)?;
    // Legacy fast_mode converts to service_tier (kernel contract
    // message kept verbatim).
    match options.get("fast_mode") {
        None | Some(Value::Null) | Some(Value::Bool(_)) => {}
        Some(_) => return Err(err("fast_mode", "must be true, false or null")),
    }
    check_bool(options, "plan_mode")?;
    check_string(options, "model_reasoning_effort", None)?;
    check_string(options, "model_verbosity", Some(&["low", "medium", "high"]))?;
    check_string(
        options,
        "personality",
        Some(&["none", "friendly", "pragmatic"]),
    )?;
    match option_value(Some(options), "web_search") {
        None | Some(Value::Bool(_)) => {}
        Some(_) => check_string(options, "web_search", Some(&["disabled", "cached", "live"]))?,
    }
    check_object(options, "sandbox_workspace_write")?;
    check_object(options, "features")?;
    check_object(options, "shell_environment_policy")?;
    Ok(())
}

fn validate_claude_options(provider: &str, options: &ProviderOptions) -> Result<()> {
    validate_known_provider_options(provider, Some(options), CLAUDE_OPTION_KEYS)?;
    check_bool(options, "ultracode")?;
    check_string(
        options,
        "effort",
        Some(&["low", "medium", "high", "xhigh", "max"]),
    )?;
    check_string(
        options,
        "permissionMode",
        Some(&[
            "default",
            "acceptEdits",
            "plan",
            "auto",
            "dontAsk",
            "bypassPermissions",
        ]),
    )?;
    check_string_list(options, "allowedTools")?;
    check_string_list(options, "disallowedTools")?;
    check_string(options, "appendSystemPrompt", None)?;
    match option_value(Some(options), "maxTurns") {
        None => {}
        Some(value) if value.as_u64().is_some_and(|n| n > 0) => {}
        Some(_) => return Err(err("maxTurns", "must be a positive integer")),
    }
    match option_value(Some(options), "settings") {
        None | Some(Value::Object(_)) => {}
        Some(_) => check_string(options, "settings", None)?,
    }
    Ok(())
}

fn validate_opencode_options(provider: &str, options: &ProviderOptions) -> Result<()> {
    validate_known_provider_options(provider, Some(options), OPENCODE_OPTION_KEYS)?;
    check_string(options, "agent", None)?;
    check_string(options, "variant", None)?;
    check_string(options, "system", None)?;
    check_string(options, "title", None)?;
    match option_value(Some(options), "tools") {
        None => {}
        Some(Value::Object(map)) if map.values().all(Value::is_boolean) => {}
        Some(_) => return Err(err("tools", "must be an object of booleans")),
    }
    Ok(())
}

/// Validate `providerOptions` for the registered adapter behind
/// `base_id` (`provider` is the registered id named in errors, so
/// a custom profile extending codex reports its own id). Bases
/// without option handling reject any non-`null` value
/// key-specific instead of ignoring the record.
pub(crate) fn validate_provider_options(
    base_id: &str,
    provider: &str,
    options: Option<&ProviderOptions>,
) -> Result<()> {
    let Some(options) = options else {
        return Ok(());
    };
    match base_id {
        "codex" => validate_codex_options(provider, options),
        "claude" => validate_claude_options(provider, options),
        "opencode" => validate_opencode_options(provider, options),
        _ => agents_core::provider::validate_provider_options(
            provider,
            &agents_core::AgentCapabilityFlags {
                supports_provider_options: Some(false),
                ..Default::default()
            },
            Some(options),
        ),
    }
}

/// Validate `providerOptions` for the one-shot CLI fallback
/// (`cli.rs`), which is not the registered interactive driver:
/// Claude/Codex argv carries their full known set, but OpenCode
/// `run` argv carries only `agent`/`variant`/`title` — `system`
/// and `tools` exist only on the serve driver's prompt body, so
/// a non-`null` value for either rejects key-specific here
/// instead of being dropped by the fallback. Other bases
/// (pi/muse/copilot/antigravity specs) consume nothing.
pub(crate) fn validate_cli_provider_options(
    base_id: &str,
    provider: &str,
    options: Option<&ProviderOptions>,
) -> Result<()> {
    validate_provider_options(base_id, provider, options)?;
    if base_id == "opencode" {
        if let Some(options) = options {
            for key in ["system", "tools"] {
                if option_value(Some(options), key).is_some() {
                    return Err(err(
                        key,
                        &format!(
                            "not supported by provider '{provider}' in the \
                             one-shot CLI fallback (no `opencode run` argv \
                             carries it; it applies only on the registered \
                             OpenCode serve driver): remove the key or set \
                             it to null (docs/custom-providers.md)"
                        ),
                    ));
                }
            }
        }
    }
    Ok(())
}

/// Claim on a session's single turn slot. Claiming happens
/// BEFORE any shared per-turn state (`cancelled`, active ids,
/// part tracking) is reset, so a concurrent `run()` that loses
/// the claim errors without disturbing the turn in flight.
/// Dropping the guard releases the slot on every exit path.
pub(crate) struct TurnClaim<'a>(&'a AtomicBool);

impl Drop for TurnClaim<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

pub(crate) fn claim_turn<'a>(
    active: &'a AtomicBool,
    provider: &str,
    label: &str,
) -> Result<TurnClaim<'a>> {
    if active.swap(true, Ordering::SeqCst) {
        return Err(AgentsError::provider(
            provider.to_string(),
            format!("{label} session already has a running turn"),
        ));
    }
    Ok(TurnClaim(active))
}

/// Classify a raw JSON-RPC error from a resume/load call:
/// only a definitive "that session/thread is gone" (or the
/// load method itself unsupported) is a stale handle the
/// orchestrator may fall back from. Auth, config, and
/// transport errors stay plain provider errors and propagate.
pub(crate) fn resume_rpc_error(provider: &str, error: &Value) -> AgentsError {
    let message = crate::jsonrpc::json_rpc_error_message(error);
    let code = error.get("code").and_then(Value::as_i64);
    let lower = message.to_ascii_lowercase();
    let gone = code == Some(-32601) // method not found: no load/resume support
        || [
            "not found",
            "no such session",
            "no such thread",
            "unknown session",
            "unknown thread",
            "session does not exist",
            "thread does not exist",
            "does not exist",
            "no rollout found",
        ]
        .iter()
        .any(|needle| lower.contains(needle));
    if gone {
        AgentsError::stale_session_handle(provider.to_string(), message)
    } else {
        AgentsError::provider(provider.to_string(), message)
    }
}

/// Same classification for a resume failure already flattened
/// to an [`AgentsError`] (MSP command path): only the message
/// survives, so only a definitive gone-session message is stale.
pub(crate) fn resume_error(provider: &str, error: AgentsError) -> AgentsError {
    match error {
        AgentsError::Provider { message, .. } => {
            resume_rpc_error(provider, &Value::String(message))
        }
        other => other,
    }
}

pub(crate) fn bound_permission_field(value: &str) -> String {
    agents_core::bound_permission_field(value)
}

#[cfg(test)]
mod turn_claim_tests {
    use super::*;

    #[test]
    fn second_claim_refused_until_guard_drops() {
        let active = AtomicBool::new(false);
        let claim = claim_turn(&active, "p", "P").unwrap();
        assert!(claim_turn(&active, "p", "P").is_err());
        drop(claim);
        assert!(claim_turn(&active, "p", "P").is_ok());
    }

    #[test]
    fn resume_rpc_error_only_gone_is_stale() {
        let gone = serde_json::json!({"code": -32602, "message": "thread not found: x"});
        assert!(resume_rpc_error("codex", &gone).is_stale_session_handle());
        let unsupported = serde_json::json!({"code": -32601, "message": "method not found"});
        assert!(resume_rpc_error("acp", &unsupported).is_stale_session_handle());
        let auth = serde_json::json!({"code": -32000, "message": "unauthorized: bad api key"});
        assert!(!resume_rpc_error("codex", &auth).is_stale_session_handle());
        let transport = Value::String("codex process ended".into());
        assert!(!resume_rpc_error("codex", &transport).is_stale_session_handle());
    }
}
