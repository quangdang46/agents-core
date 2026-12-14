//! Shared session boilerplate for provider adapters.
//!
//! Every adapter implements the same `AgentSession` surface with
//! small per-provider deltas; the identical pieces (timeline event
//! shape, turn-id minting, runtime info, persistence handle) live
//! here so a shape change lands once. Per-provider quirks stay at
//! the call sites: turn-id prefixes are NOT always the provider id
//! (custom-provider sessions keep the base prefix), and cancel /
//! error epilogues differ per provider, so those are not unified.

use agents_core::{
    AgentMode, AgentModelDefinition, AgentStreamEvent, PersistenceHandle, RuntimeInfo,
    TimelineItem, TimelineKind,
};
use std::sync::atomic::{AtomicU64, Ordering};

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

pub(crate) fn mode(id: &str, label: &str) -> AgentMode {
    AgentMode {
        id: id.to_string(),
        label: label.to_string(),
        description: None,
        icon: None,
        color_tier: None,
        is_unattended: Some(false),
    }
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

// -- providerOptions validation (docs/custom-providers.md) -------
//
// Claude, Codex, and OpenCode own a known option set and reject
// unknown keys (and ill-typed values) with a key-specific error;
// every other provider ignores the record (the trait default).
// A `null` value means "unset" for every key: deep-merging agent
// options over provider defaults uses `null` to clear a default.
// The known sets below are the documented contract; consumption
// lives in each adapter (codex.rs thread config, claude.rs argv,
// opencode.rs prompt body, cli.rs one-shot argv).

use agents_core::provider::{provider_option_error, validate_known_provider_options};
use agents_core::{AgentsError, Result};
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

/// Validate `providerOptions` for the adapter behind `base_id`
/// (`provider` is the registered id named in errors, so a custom
/// profile extending codex reports its own id). Providers without
/// option handling accept everything and ignore the record.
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
        _ => Ok(()),
    }
}
