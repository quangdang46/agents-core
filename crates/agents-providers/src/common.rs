//! Shared session boilerplate for provider adapters.
//!
//! Every adapter implements the same `AgentSession` surface with
//! small per-provider deltas; the identical pieces (timeline event
//! shape, runtime info, persistence handle, resume/binary/model
//! validation) live here so a shape change lands once.
//! Per-provider quirks stay at the call sites: turn-id prefixes
//! are NOT always the provider id (custom-provider sessions keep
//! the base prefix), and cancel / error epilogues differ per
//! provider, so those are not unified.

use agents_core::provider::{AgentPermissionRequest, AgentPermissionResponse};
use agents_core::{
    AgentMode, AgentModelDefinition, AgentStreamEvent, AgentsError, PersistenceHandle, Result,
    RuntimeInfo, TimelineItem, TimelineKind,
};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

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

/// Consecutive malformed stdout lines tolerated from one
/// provider child before the transport is treated as broken.
/// Occasional banner/warning lines interleaved with valid
/// protocol frames stay tolerated (a valid frame resets the
/// streak); an unbroken flood is a wedged or wrong-protocol
/// child, and silently discarding it forever left pending
/// requests / turns hanging while the reader burned CPU.
pub(crate) const MAX_CONSECUTIVE_MALFORMED_LINES: u64 = 100;

/// Counter for malformed provider stdout lines (unparseable
/// JSON, or a JSON value that cannot be a protocol frame).
/// The warning logs once per tracker (per child / mapper),
/// at the threshold, and never echoes line content — a
/// malformed line can carry secrets.
#[derive(Debug, Default)]
pub(crate) struct MalformedLineTracker {
    consecutive: u64,
    total: u64,
    logged: bool,
}

impl MalformedLineTracker {
    /// Record one malformed line; returns true once the
    /// consecutive threshold is reached (caller kills /
    /// fails the transport instead of discarding forever).
    pub(crate) fn record_malformed(&mut self, label: &str) -> bool {
        self.consecutive = self.consecutive.saturating_add(1);
        self.total = self.total.saturating_add(1);
        if self.exceeded() && !self.logged {
            self.logged = true;
            eprintln!(
                "warning: {label} emitted {} consecutive malformed stdout lines ({} total); treating the provider process as broken",
                self.consecutive, self.total
            );
        }
        self.exceeded()
    }

    /// A valid protocol frame ends the streak; the total
    /// keeps counting for the life of the tracker.
    pub(crate) fn record_valid(&mut self) {
        self.consecutive = 0;
    }

    pub(crate) fn exceeded(&self) -> bool {
        self.consecutive >= MAX_CONSECUTIVE_MALFORMED_LINES
    }

    pub(crate) fn total(&self) -> u64 {
        self.total
    }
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

/// Extract one provider-supplied id field under
/// `agents_core::MAX_PROVIDER_ID_BYTES` (the MSP 8 KiB
/// precedent, generalized): `Ok(Some(_))` for a string within
/// the cap, `Ok(None)` for an absent/non-string value (the
/// caller's existing missing-field rule applies), `Err` for
/// an over-cap string. Borrowed, so an over-cap string is
/// never cloned into retained state; the error names the
/// field and the cap, never the value.
pub(crate) fn capped_provider_id<'a>(
    value: Option<&'a serde_json::Value>,
    provider: &str,
    field: &str,
) -> Result<Option<&'a str>> {
    match value.and_then(serde_json::Value::as_str) {
        Some(id) if !agents_core::provider_id_within_cap(id) => Err(AgentsError::provider(
            provider,
            format!(
                "{field} exceeds the {} byte provider id cap",
                agents_core::MAX_PROVIDER_ID_BYTES
            ),
        )),
        other => Ok(other),
    }
}

/// True when a raw JSON-RPC request id may be retained as a
/// permission answer target: a string within the provider id
/// cap, or a scalar (number/bool/null, whose rendering is
/// short). A composite id (array/object) or an over-cap
/// string is refused at admission and answered
/// cancelled/declined at once instead of being stored in the
/// pending map and echoed on respond.
pub(crate) fn rpc_request_id_within_cap(id: &serde_json::Value) -> bool {
    match id {
        serde_json::Value::String(text) => agents_core::provider_id_within_cap(text),
        serde_json::Value::Array(_) | serde_json::Value::Object(_) => false,
        _ => true,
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
    // Bound the echo (catalog mode ids can be numerous and
    // long, the requested id is caller data); small lists
    // render exactly as before.
    let known = if modes.is_empty() {
        "none".to_string()
    } else {
        agents_core::provider::bound_echo_keys(
            modes.iter().map(|mode| mode.id.as_str()),
            modes.len(),
        )
    };
    Err(AgentsError::InvalidConfig(format!(
        "unknown mode '{}' for provider '{provider}' (known: {known})",
        agents_core::provider::bound_echo_key(mode_id)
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
        "set_mode '{}' for provider '{provider}' would not take \
         effect: {keys} overrides the mode preset (providerOptions win \
         over the mode at create/resume); mode unchanged — choose the \
         mode matching {keys} if one exists, or create a new agent \
         without the overriding option (or clear the provider default) \
         to switch modes",
        agents_core::provider::bound_echo_key(mode_id)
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

/// Interrupt epoch for one session: bumped by every
/// `interrupt()` / `close()`, captured by `run()` at the
/// turn claim, and rechecked after provider setup
/// (process spawn/respawn, server-alive, event-stream
/// open) before the prompt is dispatched.
///
/// The `cancelled` bool alone cannot carry this: `run`
/// resets it for the new turn, so an interrupt landing
/// during setup — after the claim, before the reset or
/// before the prompt send — was cleared by the reset and
/// the prompt ran anyway. The epoch is never reset: an
/// interrupt after the previous turn settled is captured
/// by the next run and does not cancel it, while one
/// landing after the capture changes the epoch and the
/// run settles canceled without sending the prompt.
#[derive(Default)]
pub(crate) struct InterruptEpoch(AtomicU64);

impl InterruptEpoch {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn bump(&self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }

    pub(crate) fn capture(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }

    pub(crate) fn changed_since(&self, captured: u64) -> bool {
        self.capture() != captured
    }
}

/// Steer phase for one session turn (loop 80). `active` /
/// `running` claim flags flip at turn claim, long before
/// the prompt reaches the wire, and stay set while the
/// turn settles: a steer admitted on the flag alone could
/// land during setup (queued ahead of / instead of the
/// prompt), after interrupt/close, or after the result
/// that was supposed to fold it. The gate names the
/// windows explicitly:
///
/// * `Idle` — no turn; steer refuses.
/// * `Setup` — turn claimed, prompt not yet dispatched;
///   steer refuses (the caller queues instead).
/// * `Active` — prompt dispatched, turn live; steer may
///   send, holding the gate lock across check + wire so
///   the settle flip cannot interleave.
/// * `Closing` — interrupt/close landed or the run loop
///   is settling; steer refuses.
///
/// The run loop flips `Active -> Closing` through
/// [`SteerGate::begin_closing`], which waits out an
/// in-flight steer wire; interrupt/close flip
/// synchronously via [`SteerGate::close`] so new steers
/// refuse at once. The turn guard returns the gate to
/// `Idle` on every run exit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SteerPhase {
    Idle,
    Setup,
    Active,
    Closing,
}

#[derive(Debug)]
pub(crate) struct SteerGate {
    lock: tokio::sync::Mutex<()>,
    phase: Mutex<SteerPhase>,
}

impl Default for SteerGate {
    fn default() -> Self {
        Self::new()
    }
}

impl SteerGate {
    pub(crate) fn new() -> Self {
        SteerGate {
            lock: tokio::sync::Mutex::new(()),
            phase: Mutex::new(SteerPhase::Idle),
        }
    }

    pub(crate) fn phase(&self) -> SteerPhase {
        *self.phase.lock().unwrap()
    }

    fn set(&self, phase: SteerPhase) {
        *self.phase.lock().unwrap() = phase;
    }

    /// Claim the gate for a new turn (`Idle -> Setup`).
    /// Declare the guard after the turn claim so it drops
    /// (back to `Idle`) before the claim releases.
    pub(crate) fn begin_setup(&self) -> SteerTurnGuard<'_> {
        self.set(SteerPhase::Setup);
        SteerTurnGuard(self)
    }

    /// Prompt dispatched: `Setup -> Active`. A gate an
    /// interrupt/close already flipped to `Closing` stays
    /// closing — the turn settles canceled instead.
    pub(crate) fn mark_active(&self) {
        let mut phase = self.phase.lock().unwrap();
        if *phase == SteerPhase::Setup {
            *phase = SteerPhase::Active;
        }
    }

    /// Interrupt/close: refuse new steers synchronously.
    /// An in-flight steer already holding the lock keeps
    /// its wire; the settle flip orders after it.
    pub(crate) fn close(&self) {
        let mut phase = self.phase.lock().unwrap();
        if matches!(*phase, SteerPhase::Setup | SteerPhase::Active) {
            *phase = SteerPhase::Closing;
        }
    }

    /// Settle flip: wait out an in-flight steer wire,
    /// then `Active|Setup -> Closing` so no steer can
    /// start after the run loop stopped folding them.
    pub(crate) async fn begin_closing(&self) {
        let _guard = self.lock.lock().await;
        self.close();
    }

    /// Hold the gate across a steer check + wire send.
    /// `None` unless the turn is `Active`.
    pub(crate) async fn lock_active(&self) -> Option<tokio::sync::MutexGuard<'_, ()>> {
        let guard = self.lock.lock().await;
        (self.phase() == SteerPhase::Active).then_some(guard)
    }

    /// Hold the gate for a settle-side decision that must
    /// not interleave a steer (Claude's pending-steer
    /// result swap): the caller reads/swaps its counter
    /// and calls [`SteerGate::close`] under the lock when
    /// no steer is outstanding.
    pub(crate) async fn lock(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.lock.lock().await
    }
}

/// Returns the gate to `Idle` when the run exits, on
/// every path (early setup errors included).
pub(crate) struct SteerTurnGuard<'a>(&'a SteerGate);

impl Drop for SteerTurnGuard<'_> {
    fn drop(&mut self) {
        self.0.set(SteerPhase::Idle);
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

/// Whether `target` is one component of a batch-joined
/// prompt (`"a\nb"` dispatched as one turn for queued
/// rows a and b): the joined text is not the target, but
/// a newline-separated component is. Rewind resolution
/// uses this to refuse instead of falling back to a
/// later unique exact match — cutting that later turn
/// would keep the batch turn the target actually rode
/// in. Returns the component count (the timeline
/// ordinal span the joined message covers) when it
/// matches.
pub(crate) fn joined_component_span(text: &str, target: &str) -> Option<usize> {
    joined_component_span_parts([text], target)
}

/// [`joined_component_span`] over streamed text parts
/// (a user message's content parts concatenate): no
/// joined string is materialized, however large the
/// parts are.
pub(crate) fn joined_component_span_parts<'a>(
    parts: impl IntoIterator<Item = &'a str>,
    target: &str,
) -> Option<usize> {
    let target = target.as_bytes();
    let mut components = 1usize;
    let mut found = false;
    let mut has_newline = false;
    // Current component's prefix match against the target.
    let mut comp_offset = 0usize;
    let mut comp_match = true;
    // Whole concatenated text's match against the target.
    let mut whole_offset = 0usize;
    let mut whole_match = true;
    for part in parts {
        for &byte in part.as_bytes() {
            if byte == b'\n' {
                has_newline = true;
                if comp_match && comp_offset == target.len() {
                    found = true;
                }
                components += 1;
                comp_offset = 0;
                comp_match = true;
            } else if comp_match {
                if target.get(comp_offset) == Some(&byte) {
                    comp_offset += 1;
                } else {
                    comp_match = false;
                }
            }
            if whole_match {
                if target.get(whole_offset) == Some(&byte) {
                    whole_offset += 1;
                } else {
                    whole_match = false;
                }
            }
        }
    }
    if comp_match && comp_offset == target.len() {
        found = true;
    }
    let whole_eq = whole_match && whole_offset == target.len();
    (has_newline && !whole_eq && found).then_some(components)
}

/// Classify a raw JSON-RPC error from a resume/load call:
/// only a definitive "that session/thread is gone" (or the
/// load method itself unsupported) is a stale handle the
/// orchestrator may fall back from. Auth, config, and
/// transport errors stay plain provider errors and propagate.
///
/// A bare "not found" / "does not exist" is NOT enough: a
/// resume can fail because the configured model, provider,
/// or config file is missing, and classifying that as stale
/// masked the config error behind a fresh session with no
/// history. The gone phrase must name its subject —
/// session, thread, rollout, or conversation — adjacent to
/// the phrase ("thread not found: x", "no such session",
/// "session config file not found" does not qualify).
/// Anything unrecognized propagates as a provider error:
/// the safe direction is surfacing the failure, never
/// silently starting over.
pub(crate) fn resume_rpc_error(provider: &str, error: &Value) -> AgentsError {
    let message = crate::jsonrpc::json_rpc_error_message(error);
    let code = error.get("code").and_then(Value::as_i64);
    let lower = message.to_ascii_lowercase();
    let gone = code == Some(-32601) // method not found: no load/resume support
        || ["session", "thread", "rollout", "conversation"]
            .iter()
            .any(|subject| {
                [
                    format!("{subject} not found"),
                    format!("{subject} was not found"),
                    format!("{subject} could not be found"),
                    format!("{subject} cannot be found"),
                    format!("{subject} does not exist"),
                    format!("{subject} doesn't exist"),
                    format!("no such {subject}"),
                    format!("unknown {subject}"),
                    format!("no {subject} found"),
                ]
                .iter()
                .any(|needle| lower.contains(needle.as_str()))
            });
    if gone {
        AgentsError::stale_session_handle(provider.to_string(), message)
    } else {
        AgentsError::provider(provider.to_string(), message)
    }
}

/// How long a missing bare-name binary stays negative-cached
/// before the next resolve re-scans `PATH`. Long enough that
/// catalog/`is_available` polling for an uninstalled provider
/// does not pay a full `PATH` scan (one stat per entry, slow
/// on network/overlay filesystems) on every call; short
/// enough that installing the CLI becomes visible without a
/// daemon restart. Explicit slash paths are exempt: checking
/// one configured path is a single stat, so an install there
/// is picked up immediately.
pub(crate) const MISSING_BINARY_NEGATIVE_TTL: std::time::Duration =
    std::time::Duration::from_secs(10);

/// A client's provider-binary slot: the resolved path once
/// found, plus when a bare-name lookup last came up missing
/// (the negative cache above). The scan itself runs outside
/// the lock (see [`resolve_binary`]), so a slow filesystem
/// never serializes `is_available`/create/resume behind it.
#[derive(Debug, Default)]
pub(crate) struct BinarySlot {
    state: Mutex<BinarySlotState>,
}

#[derive(Debug, Default)]
struct BinarySlotState {
    path: Option<std::path::PathBuf>,
    /// Negative cache: the bare name that missed and when.
    /// Keyed by name so a miss for one binary never answers
    /// for another.
    missing: Option<(String, std::time::Instant)>,
}

impl BinarySlot {
    /// Slot seeded with a construction-time lookup: a `None`
    /// seed stamps the negative cache (the scan just ran), a
    /// resolved path is kept as is.
    pub(crate) fn new(path: Option<std::path::PathBuf>, binary_name: &str) -> Self {
        BinarySlot {
            state: Mutex::new(BinarySlotState {
                missing: path
                    .is_none()
                    .then(|| (binary_name.to_string(), std::time::Instant::now())),
                path,
            }),
        }
    }

    /// Slot for a caller-supplied resolved path.
    pub(crate) fn resolved(path: std::path::PathBuf) -> Self {
        BinarySlot {
            state: Mutex::new(BinarySlotState {
                path: Some(path),
                missing: None,
            }),
        }
    }

    /// Install a freshly resolved path (OpenCode's stale-path
    /// re-resolve after a spawn failure).
    pub(crate) fn set(&self, path: std::path::PathBuf) {
        let mut state = self.lock();
        state.path = Some(path);
        state.missing = None;
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BinarySlotState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// Resolve a client's provider binary, re-resolving when the
/// slot is still missing: a binary installed after the client
/// was constructed (daemon start, registry build) must become
/// available without a restart instead of the cached miss
/// reading unavailable forever. A resolved path is kept as
/// is — only the missing case retries, matching OpenCode's
/// serve client. Callers: `is_available`, create, and resume.
///
/// A missing bare name is negative-cached for
/// [`MISSING_BINARY_NEGATIVE_TTL`]: repeat resolves inside
/// the window answer `None` without re-scanning `PATH`, and
/// the first resolve after it re-scans, so a later install
/// is picked up. The scan runs outside the slot lock and
/// the result is installed under a double-check, so
/// concurrent resolves never queue behind a slow scan and a
/// path another thread resolved meanwhile wins.
pub(crate) fn resolve_binary(slot: &BinarySlot, binary_name: &str) -> Option<std::path::PathBuf> {
    resolve_binary_at(slot, binary_name, std::time::Instant::now(), |name| {
        crate::process::find_binary(name)
    })
}

fn resolve_binary_at(
    slot: &BinarySlot,
    binary_name: &str,
    now: std::time::Instant,
    scan: impl FnOnce(&str) -> Option<std::path::PathBuf>,
) -> Option<std::path::PathBuf> {
    {
        let state = slot.lock();
        if let Some(path) = &state.path {
            return Some(path.clone());
        }
        // Negative cache, bare names only (a slash path is
        // one stat — see the TTL docs). `checked_duration_since`
        // guards a stamp from a later clock reading than `now`
        // (test-injected times): that reads as still-fresh.
        if !binary_name.contains('/')
            && state.missing.as_ref().is_some_and(|(name, since)| {
                name == binary_name
                    && now
                        .checked_duration_since(*since)
                        .is_none_or(|age| age < MISSING_BINARY_NEGATIVE_TTL)
            })
        {
            return None;
        }
    }
    // Scan outside the lock: `PATH` entries can sit on slow
    // filesystems, and holding the slot across the scan
    // serialized every availability/create/resume caller
    // behind it.
    let found = scan(binary_name);
    let mut state = slot.lock();
    // Double-check: a concurrent resolve may have installed
    // a path while this scan ran; it wins over this result.
    if let Some(path) = &state.path {
        return Some(path.clone());
    }
    match found {
        Some(path) => {
            state.path = Some(path.clone());
            state.missing = None;
            Some(path)
        }
        None => {
            state.missing = Some((binary_name.to_string(), now));
            None
        }
    }
}

/// Validate a resume handle before any spawn: a handle
/// minted by another provider (foreign) or carrying no id
/// (blank) is a stale handle the orchestrator may fall back
/// from to a fresh session, never a session this driver
/// silently adopts or resumes under a blank id. `provider`
/// is the registered id; `base` is the built-in the driver
/// extends, whose handles a custom profile may also resume
/// (`None` when the registered id is the only owner).
/// `label` names the driver in the message. Returns the id
/// to resume: the native handle when `native_fallback` (the
/// drivers whose resume key is the native handle — Claude,
/// Pi, ACP) and it is non-blank, else the session id.
pub(crate) fn resume_handle_id(
    provider: &str,
    base: Option<&str>,
    label: &str,
    handle: &PersistenceHandle,
    native_fallback: bool,
) -> Result<String> {
    if handle.provider != provider && Some(handle.provider.as_str()) != base {
        return Err(AgentsError::stale_session_handle(
            provider.to_string(),
            format!(
                "{label} cannot resume a '{}' session handle",
                handle.provider
            ),
        ));
    }
    // An over-cap persisted id (minted before the cap, or by
    // a driver that missed it) is stale like a blank one:
    // resuming it would retain and re-echo a frame-sized
    // string, so the core falls back to a fresh session.
    // Both fields are checked, not just the selected resume
    // key — some drivers retain the whole handle.
    if !agents_core::provider_id_within_cap(&handle.session_id)
        || handle
            .native_handle
            .as_deref()
            .is_some_and(|native| !agents_core::provider_id_within_cap(native))
    {
        return Err(AgentsError::stale_session_handle(
            provider.to_string(),
            format!(
                "{label} resume handle exceeds the {} byte provider id cap; \
                 start a fresh session",
                agents_core::MAX_PROVIDER_ID_BYTES
            ),
        ));
    }
    let id = if native_fallback {
        handle
            .native_handle
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| handle.session_id.clone())
    } else {
        handle.session_id.clone()
    };
    if id.trim().is_empty() {
        return Err(AgentsError::stale_session_handle(
            provider.to_string(),
            format!("{label} resume handle is empty; start a fresh session"),
        ));
    }
    Ok(id)
}

/// Reject a present-but-blank model selection. `None` is the
/// catalog/CLI default; `Some("")` stamped as the session
/// model would ride argv / turn params as an empty model
/// (or be silently omitted for the default while runtime
/// info claims it). Drivers with a model shape gate
/// (Pi/OpenCode/ACP) already reject blank inside it; this
/// is the same refusal for the drivers without one.
pub(crate) fn validate_model_not_blank(provider: &str, model: Option<&str>) -> Result<()> {
    if model.is_some_and(|model| model.trim().is_empty()) {
        return Err(AgentsError::InvalidConfig(format!(
            "modelId must not be empty for provider '{provider}': \
             omit the model to use the default"
        )));
    }
    Ok(())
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

/// Name a provider terminal value (`stopReason`, turn
/// `status`) in a failure message: missing, non-string, and
/// unknown values fail the turn instead of settling as fake
/// success, and the message must say what actually arrived.
/// Strings are redacted and bounded (provider-controlled
/// text); non-strings name only their JSON type / scalar, so
/// an object/array payload is never dumped into the error.
pub(crate) fn bound_terminal_value(value: Option<&serde_json::Value>) -> String {
    use serde_json::Value;
    match value {
        None => "<missing>".to_string(),
        Some(Value::Null) => "null".to_string(),
        Some(Value::Bool(b)) => b.to_string(),
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::String(text)) => {
            let prefix: String = text.chars().take(1024).collect();
            let redacted = agents_core::subprocess::redact_cli_stderr(prefix.trim());
            if redacted.chars().count() > 128 {
                let head: String = redacted.chars().take(125).collect();
                format!("{head}...")
            } else if redacted.is_empty() {
                "<empty>".to_string()
            } else {
                redacted
            }
        }
        Some(Value::Array(_)) => "<array>".to_string(),
        Some(Value::Object(_)) => "<object>".to_string(),
    }
}

/// Pending permission answer targets (ACP `server_requests`,
/// Codex approvals) with a generation token. `respond` removes
/// the entry before the send await; a bare local lost it on
/// abort (request wedged unanswerable, turn hangs), and
/// restore-on-error resurrected it after a turn-end clear or
/// overwrote a successor admitted under the same id. The
/// generation lives under the same lock as the entries:
/// every clear/drain bumps it atomically with emptying the
/// map, and [`PendingRespondGuard`] captures it atomically
/// with the removal, so restore-on-drop can tell "still the
/// same pending epoch" from "cleared meanwhile".
pub(crate) struct PendingPermissions<V> {
    inner: Arc<Mutex<PendingInner<V>>>,
}

impl<V> Clone for PendingPermissions<V> {
    fn clone(&self) -> Self {
        PendingPermissions {
            inner: self.inner.clone(),
        }
    }
}

struct PendingInner<V> {
    generation: u64,
    entries: HashMap<String, V>,
}

impl<V> PendingPermissions<V> {
    pub(crate) fn new() -> Self {
        Self::from_map(HashMap::new())
    }

    pub(crate) fn from_map(entries: HashMap<String, V>) -> Self {
        PendingPermissions {
            inner: Arc::new(Mutex::new(PendingInner {
                generation: 0,
                entries,
            })),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, PendingInner<V>> {
        // Poison-safe: guard Drop paths restore through here
        // and must never panic.
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn insert(&self, request_id: String, entry: V) {
        self.lock().entries.insert(request_id, entry);
    }

    /// Admit under the pending cap: duplicate id or cap
    /// reached refuses without storing (the caller answers
    /// the request cancelled/declined at once instead).
    pub(crate) fn admit(&self, request_id: String, entry: V, cap: usize) -> bool {
        // Byte cap beside the count cap: an over-cap id is
        // refused like a duplicate/cap excess (the caller
        // answers cancelled/declined at once), never stored
        // as a frame-sized map key.
        if !agents_core::provider_id_within_cap(&request_id) {
            return false;
        }
        let mut inner = self.lock();
        if inner.entries.len() >= cap || inner.entries.contains_key(&request_id) {
            false
        } else {
            inner.entries.insert(request_id, entry);
            true
        }
    }

    #[cfg(test)]
    pub(crate) fn contains_key(&self, request_id: &str) -> bool {
        self.lock().entries.contains_key(request_id)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.lock().entries.is_empty()
    }

    pub(crate) fn with_entry<R>(&self, request_id: &str, f: impl FnOnce(Option<&V>) -> R) -> R {
        f(self.lock().entries.get(request_id))
    }

    /// Turn-end / interrupt / respawn clear: bump the
    /// generation atomically with emptying, so an in-flight
    /// respond guard cannot restore into the next epoch.
    pub(crate) fn clear(&self) {
        let mut inner = self.lock();
        inner.generation = inner.generation.wrapping_add(1);
        inner.entries.clear();
    }

    /// Like [`PendingPermissions::clear`], returning the
    /// drained entries for detached cancelled/decline answers.
    pub(crate) fn drain(&self) -> Vec<(String, V)> {
        let mut inner = self.lock();
        inner.generation = inner.generation.wrapping_add(1);
        inner.entries.drain().collect()
    }

    /// Remove the entry for a respond send, capturing the
    /// generation atomically. `None` means no such pending
    /// request (already answered/cleared): the caller must
    /// refuse, not ack — acking lets the core publish a
    /// resolved event for a response never delivered, and a
    /// double-respond loser must not publish resolved.
    pub(crate) fn take_for_respond(&self, request_id: &str) -> Option<PendingRespondGuard<V>> {
        let mut inner = self.lock();
        let entry = inner.entries.remove(request_id)?;
        Some(PendingRespondGuard {
            map: self.clone(),
            token: inner.generation,
            request_id: request_id.to_string(),
            entry: Some(entry),
        })
    }
}

impl<V: Clone> PendingPermissions<V> {
    pub(crate) fn values(&self) -> Vec<V> {
        self.lock().entries.values().cloned().collect()
    }
}

/// RAII for one permission respond send. Armed on removal:
/// drop (send error return, abort mid-send, panic) restores
/// the entry only if the generation is unchanged (no
/// turn-end/interrupt/respawn clear meanwhile) and no
/// successor was admitted under the same id. [`disarm`] on
/// a delivered answer.
pub(crate) struct PendingRespondGuard<V> {
    map: PendingPermissions<V>,
    token: u64,
    request_id: String,
    entry: Option<V>,
}

impl<V> PendingRespondGuard<V> {
    pub(crate) fn entry(&self) -> &V {
        self.entry.as_ref().expect("respond guard entry present")
    }

    /// Answer delivered: drop restores nothing.
    pub(crate) fn disarm(&mut self) {
        self.entry = None;
    }
}

impl<V> Drop for PendingRespondGuard<V> {
    fn drop(&mut self) {
        if let Some(entry) = self.entry.take() {
            let mut inner = self.map.lock();
            if inner.generation == self.token {
                inner
                    .entries
                    .entry(self.request_id.clone())
                    .or_insert(entry);
            }
        }
    }
}

/// RAII for OpenCode `set_mode("full-access")`: the pending
/// list is drained, then each request is auto-replied over
/// HTTP. A bare drained Vec lost every unreplied request on
/// abort (including the one whose reply was in flight).
/// The guard holds the remainder — front is the in-flight
/// request until its reply succeeds — and drop re-queues
/// whatever is left, skipping ids a successor was admitted
/// under meanwhile.
pub(crate) struct PermissionRequeueGuard {
    pending: Arc<Mutex<Vec<AgentPermissionRequest>>>,
    remaining: VecDeque<AgentPermissionRequest>,
}

impl PermissionRequeueGuard {
    pub(crate) fn drain(pending: Arc<Mutex<Vec<AgentPermissionRequest>>>) -> Self {
        let remaining = pending
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .drain(..)
            .collect();
        PermissionRequeueGuard { pending, remaining }
    }

    pub(crate) fn front(&self) -> Option<&AgentPermissionRequest> {
        self.remaining.front()
    }

    /// The front request's reply landed (or was re-queued by
    /// the caller after a failed reply): drop restores it
    /// no longer.
    pub(crate) fn pop_front(&mut self) {
        self.remaining.pop_front();
    }
}

impl Drop for PermissionRequeueGuard {
    fn drop(&mut self) {
        if self.remaining.is_empty() {
            return;
        }
        let mut pending = self
            .pending
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for request in self.remaining.drain(..) {
            if !pending.iter().any(|r| r.id == request.id) {
                pending.push(request);
            }
        }
    }
}

/// RAII owner for a session receiver taken out of its slot
/// (ACP/Codex/MSP `incoming`, Pi `events`, Claude `lines`).
/// `run` held it as a bare local and restored only on normal
/// exit: aborting the turn future dropped the receiver,
/// leaving the slot empty forever — stale `active_turn_id`,
/// reader parked on a silent child (or sending into a dead
/// channel), every later turn refused as "already running"
/// if core cleanup lost the race to reuse the session.
///
/// Two drop postures, chosen at take time:
/// - [`ReceiverGuard::take_abandon`] for `run`: armed drop
///   runs the mark-dead closure (kill child, set
///   closed/dead/respawn, clear active + pending) and drops
///   the receiver. Restoring it instead would let the next
///   turn consume the aborted turn's stale traffic.
///   Normal exit calls [`ReceiverGuard::restore`], which
///   returns the receiver to an empty slot and disarms.
/// - [`ReceiverGuard::take_restore`] for idle control-plane
///   drains: armed drop restores the receiver (the request
///   waiter's own guard cleans up; a late response resolves
///   into the void), so an aborted idle RPC does not wedge
///   or kill the session.
pub(crate) struct ReceiverGuard<R> {
    slot: Arc<Mutex<Option<R>>>,
    receiver: Option<R>,
    on_abandon: Option<Box<dyn FnOnce() + Send>>,
}

impl<R> ReceiverGuard<R> {
    pub(crate) fn take_abandon(
        slot: &Arc<Mutex<Option<R>>>,
        on_abandon: impl FnOnce() + Send + 'static,
    ) -> Option<Self> {
        let receiver = slot
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()?;
        Some(ReceiverGuard {
            slot: slot.clone(),
            receiver: Some(receiver),
            on_abandon: Some(Box::new(on_abandon)),
        })
    }

    pub(crate) fn take_restore(slot: &Arc<Mutex<Option<R>>>) -> Option<Self> {
        let receiver = slot
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()?;
        Some(ReceiverGuard {
            slot: slot.clone(),
            receiver: Some(receiver),
            on_abandon: None,
        })
    }

    /// Swap in a successor receiver (Codex mode-change
    /// respawn): the old one drops, the guard stays armed.
    pub(crate) fn replace(&mut self, receiver: R) {
        self.receiver = Some(receiver);
    }

    /// Normal exit: return the receiver to its slot (only
    /// if still empty — a successor published meanwhile is
    /// never overwritten) and disarm the abandon closure.
    pub(crate) fn restore(&mut self) {
        self.on_abandon = None;
        if let Some(receiver) = self.receiver.take() {
            let mut slot = self
                .slot
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if slot.is_none() {
                *slot = Some(receiver);
            }
        }
    }
}

impl<R> std::ops::Deref for ReceiverGuard<R> {
    type Target = R;
    fn deref(&self) -> &R {
        self.receiver.as_ref().expect("receiver guard present")
    }
}

impl<R> std::ops::DerefMut for ReceiverGuard<R> {
    fn deref_mut(&mut self) -> &mut R {
        self.receiver.as_mut().expect("receiver guard present")
    }
}

impl<R> Drop for ReceiverGuard<R> {
    fn drop(&mut self) {
        if self.receiver.is_none() {
            return; // restored: disarmed
        }
        match self.on_abandon.take() {
            // Mark-dead: closure first (kill/clear), then
            // the receiver drops with the guard.
            Some(on_abandon) => on_abandon(),
            // Restore posture: put it back if the slot is
            // still empty.
            None => self.restore(),
        }
    }
}

#[cfg(test)]
mod turn_claim_tests {
    use super::*;

    /// Known-mode echo bound: 512 long mode ids collapse to
    /// the capped list plus `and N more`; a small list
    /// keeps the exact historical message.
    #[test]
    fn validate_mode_bounds_512_known_values() {
        let modes: Vec<AgentMode> = (0..512)
            .map(|i| mode(&format!("mode-{i}-{}", "x".repeat(200)), "M", None))
            .collect();
        let err = validate_mode("acp", &modes, Some("nope"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("and 496 more"), "{err}");
        assert!(!err.contains("mode-511"), "{err}");
        assert!(err.len() < 4096, "echo bounded: {} bytes", err.len());
        let small = vec![mode("default", "Default", None), mode("plan", "Plan", None)];
        let err = validate_mode("mock", &small, Some("paln"))
            .unwrap_err()
            .to_string();
        assert_eq!(
            err,
            "invalid agent config: unknown mode 'paln' for provider 'mock' (known: default, plan)"
        );
        let err = validate_mode("mock", &[], Some("paln"))
            .unwrap_err()
            .to_string();
        assert_eq!(
            err,
            "invalid agent config: unknown mode 'paln' for provider 'mock' (known: none)"
        );
    }

    #[test]
    fn second_claim_refused_until_guard_drops() {
        let active = AtomicBool::new(false);
        let claim = claim_turn(&active, "p", "P").unwrap();
        assert!(claim_turn(&active, "p", "P").is_err());
        drop(claim);
        assert!(claim_turn(&active, "p", "P").is_ok());
    }

    #[test]
    fn interrupt_epoch_only_post_capture_bump_counts() {
        let epoch = InterruptEpoch::new();
        // Interrupt before the run captures (e.g. after the
        // previous turn settled): captured, not a cancel.
        epoch.bump();
        let captured = epoch.capture();
        assert!(!epoch.changed_since(captured));
        // Interrupt after the capture (during setup): the
        // run must settle canceled before dispatch.
        epoch.bump();
        assert!(epoch.changed_since(captured));
        // The next run captures the new epoch and proceeds.
        assert!(!epoch.changed_since(epoch.capture()));
    }

    #[tokio::test]
    async fn steer_gate_phases_and_settle_flip() {
        let gate = Arc::new(SteerGate::new());
        assert_eq!(gate.phase(), SteerPhase::Idle);
        assert!(gate.lock_active().await.is_none());
        let turn = gate.begin_setup();
        assert_eq!(gate.phase(), SteerPhase::Setup);
        assert!(gate.lock_active().await.is_none(), "setup steer refused");
        gate.mark_active();
        let steer = gate.lock_active().await.expect("active steer admitted");
        // The settle flip waits out the in-flight steer wire.
        let closing = tokio::spawn({
            let gate = gate.clone();
            async move { gate.begin_closing().await }
        });
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(50),
                &mut Box::pin(async { closing.is_finished() })
            )
            .await
            .map(|finished| !finished)
            .unwrap_or(true),
            "settle flip must wait for the steer wire"
        );
        drop(steer);
        closing.await.unwrap();
        assert_eq!(gate.phase(), SteerPhase::Closing);
        assert!(gate.lock_active().await.is_none(), "closing steer refused");
        drop(turn);
        assert_eq!(gate.phase(), SteerPhase::Idle);
        // Interrupt during setup: mark_active must not
        // resurrect a closing gate.
        let turn = gate.begin_setup();
        gate.close();
        gate.mark_active();
        assert_eq!(gate.phase(), SteerPhase::Closing);
        assert!(gate.lock_active().await.is_none());
        drop(turn);
        assert_eq!(gate.phase(), SteerPhase::Idle);
        // Close while idle is a no-op for the next turn.
        gate.close();
        assert_eq!(gate.phase(), SteerPhase::Idle);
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
        // A gone phrase naming its subject is stale, for
        // every subject a driver resumes by.
        for message in [
            "session not found",
            "Session does not exist",
            "no such thread",
            "unknown conversation",
            "no rollout found for thread id x",
            "conversation was not found",
        ] {
            let error = serde_json::json!({"code": -32602, "message": message});
            assert!(
                resume_rpc_error("codex", &error).is_stale_session_handle(),
                "{message}"
            );
        }
        // A bare gone phrase is a config/auth failure until
        // proven otherwise: classifying it stale masked the
        // error behind a fresh session with no history.
        for message in [
            "model not found",
            "config file does not exist",
            "provider 'ultra' not found",
            "session config file not found",
            "api key does not exist",
            "not found",
            "does not exist",
        ] {
            let error = serde_json::json!({"code": -32602, "message": message});
            assert!(
                !resume_rpc_error("codex", &error).is_stale_session_handle(),
                "{message}"
            );
        }
    }

    #[test]
    fn resume_handle_id_rejects_foreign_and_blank() {
        let handle = |provider: &str, session_id: &str, native: Option<&str>| PersistenceHandle {
            provider: provider.into(),
            session_id: session_id.into(),
            native_handle: native.map(str::to_string),
            metadata: None,
        };
        // Own and base-provider handles resume; the native
        // handle is the resume key only where asked for.
        assert_eq!(
            resume_handle_id(
                "claude-plus",
                Some("claude"),
                "Claude",
                &handle("claude", "s1", Some("n1")),
                true
            )
            .unwrap(),
            "n1"
        );
        assert_eq!(
            resume_handle_id(
                "claude-plus",
                Some("claude"),
                "Claude",
                &handle("claude-plus", "s1", Some("n1")),
                false
            )
            .unwrap(),
            "s1"
        );
        // Blank native falls back to the session id.
        assert_eq!(
            resume_handle_id(
                "pi",
                Some("pi"),
                "Pi",
                &handle("pi", "s1", Some("  ")),
                true
            )
            .unwrap(),
            "s1"
        );
        for foreign in [
            handle("codex", "s1", None),
            handle("", "s1", None),
            handle("claude", "", None),
            handle("claude", "  ", Some("")),
        ] {
            let err =
                resume_handle_id("claude", Some("claude"), "Claude", &foreign, true).unwrap_err();
            assert!(err.is_stale_session_handle(), "{foreign:?}: {err:?}");
        }
        assert!(validate_model_not_blank("claude", None).is_ok());
        assert!(validate_model_not_blank("claude", Some("xxx")).is_ok());
        assert!(matches!(
            validate_model_not_blank("claude", Some(" ")),
            Err(AgentsError::InvalidConfig(_))
        ));
    }

    #[test]
    fn resolve_binary_retries_only_while_missing() {
        // A missing binary stays missing (and retryable after
        // the negative-cache TTL); a resolved slot is returned
        // as cached.
        let slot = BinarySlot::default();
        assert!(resolve_binary(&slot, "definitely-not-a-real-binary-xyz").is_none());
        assert!(resolve_binary(&slot, "definitely-not-a-real-binary-xyz").is_none());
        let sh = crate::process::find_binary("sh").expect("sh on PATH");
        let slot = BinarySlot::default();
        assert_eq!(resolve_binary(&slot, "sh"), Some(sh.clone()));
        assert_eq!(
            resolve_binary(&slot, "definitely-not-a-real-binary-xyz"),
            Some(sh)
        );
    }

    #[test]
    fn missing_binary_negative_cached_until_ttl_then_late_install_resolves() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let slot = BinarySlot::default();
        let scans = AtomicUsize::new(0);
        let installed: Mutex<Option<std::path::PathBuf>> = Mutex::new(None);
        let scan = |_: &str| {
            scans.fetch_add(1, Ordering::SeqCst);
            installed.lock().unwrap().clone()
        };
        let t0 = std::time::Instant::now();
        assert!(resolve_binary_at(&slot, "late-cli", t0, scan).is_none());
        assert_eq!(scans.load(Ordering::SeqCst), 1);
        // Installed during the TTL window: repeat resolves
        // answer from the negative cache, no re-scan.
        *installed.lock().unwrap() = Some("/usr/bin/late-cli".into());
        let within = t0 + MISSING_BINARY_NEGATIVE_TTL / 2;
        assert!(resolve_binary_at(&slot, "late-cli", within, scan).is_none());
        assert_eq!(scans.load(Ordering::SeqCst), 1, "negative cache re-scanned");
        // First resolve at/after the TTL re-scans and picks
        // the late install up without a restart.
        let after = t0 + MISSING_BINARY_NEGATIVE_TTL;
        assert_eq!(
            resolve_binary_at(&slot, "late-cli", after, scan),
            Some("/usr/bin/late-cli".into())
        );
        assert_eq!(scans.load(Ordering::SeqCst), 2);
        // A miss for one name never answers for another.
        let slot = BinarySlot::default();
        *installed.lock().unwrap() = None;
        assert!(resolve_binary_at(&slot, "missing-a", t0, scan).is_none());
        assert!(resolve_binary_at(&slot, "missing-b", within, scan).is_none());
        assert_eq!(scans.load(Ordering::SeqCst), 4, "miss leaked across names");
        // Explicit slash paths are exempt (one stat): an
        // install there resolves immediately, inside the TTL.
        let slot = BinarySlot::default();
        assert!(resolve_binary_at(&slot, "/opt/late/cli", t0, scan).is_none());
        *installed.lock().unwrap() = Some("/opt/late/cli".into());
        assert_eq!(
            resolve_binary_at(&slot, "/opt/late/cli", within, scan),
            Some("/opt/late/cli".into())
        );
    }

    #[test]
    fn binary_scan_runs_outside_slot_lock_and_double_checks() {
        let slot = BinarySlot::default();
        let t0 = std::time::Instant::now();
        // The scan observes the slot unlocked, and a path a
        // concurrent resolve installed meanwhile wins over
        // this scan's own result.
        let winner = std::path::PathBuf::from("/usr/bin/winner");
        let resolved = resolve_binary_at(&slot, "race-cli", t0, |_| {
            assert!(
                slot.state.try_lock().is_ok(),
                "scan ran under the slot lock"
            );
            slot.set(winner.clone());
            Some("/usr/bin/loser".into())
        });
        assert_eq!(resolved, Some(winner));
    }

    fn permission_request(id: &str) -> AgentPermissionRequest {
        AgentPermissionRequest {
            id: id.into(),
            provider: "p".into(),
            name: "Bash".into(),
            kind: "tool".into(),
            title: None,
            description: None,
            input: None,
            detail: None,
        }
    }

    #[test]
    fn provider_id_caps_refuse_overlong_ids() {
        use serde_json::json;
        let at_cap = json!("x".repeat(agents_core::MAX_PROVIDER_ID_BYTES));
        assert_eq!(
            capped_provider_id(Some(&at_cap), "acp", "session/new sessionId")
                .unwrap()
                .map(str::len),
            Some(agents_core::MAX_PROVIDER_ID_BYTES)
        );
        let over = json!("x".repeat(agents_core::MAX_PROVIDER_ID_BYTES + 1));
        let err = capped_provider_id(Some(&over), "acp", "session/new sessionId").unwrap_err();
        assert!(
            err.to_string()
                .contains("session/new sessionId exceeds the 8192 byte provider id cap"),
            "{err}"
        );
        assert_eq!(capped_provider_id(None, "acp", "sessionId").unwrap(), None);
        assert_eq!(
            capped_provider_id(Some(&json!(7)), "acp", "sessionId").unwrap(),
            None
        );
        // Raw RPC ids: capped strings and scalars may be
        // retained as answer targets; over-cap strings and
        // composites may not.
        assert!(rpc_request_id_within_cap(&at_cap));
        assert!(!rpc_request_id_within_cap(&over));
        assert!(rpc_request_id_within_cap(&json!(42)));
        assert!(!rpc_request_id_within_cap(&json!({"id": "x"})));
        assert!(!rpc_request_id_within_cap(&json!(["x"])));
        // Pending admission refuses an over-cap key beside
        // the count cap, without storing it.
        let map = PendingPermissions::new();
        assert!(!map.admit(
            "x".repeat(agents_core::MAX_PROVIDER_ID_BYTES + 1),
            1,
            agents_core::MAX_PENDING_PERMISSIONS
        ));
        assert!(map.is_empty());
        assert!(map.admit(
            "x".repeat(agents_core::MAX_PROVIDER_ID_BYTES),
            1,
            agents_core::MAX_PENDING_PERMISSIONS
        ));
        // An over-cap persisted handle (either field) is
        // stale, so resume falls back fresh instead of
        // echoing it; at-cap resumes.
        let over_id = "x".repeat(agents_core::MAX_PROVIDER_ID_BYTES + 1);
        for handle in [
            PersistenceHandle {
                provider: "claude".into(),
                session_id: over_id.clone(),
                native_handle: None,
                metadata: None,
            },
            PersistenceHandle {
                provider: "claude".into(),
                session_id: "s1".into(),
                native_handle: Some(over_id.clone()),
                metadata: None,
            },
        ] {
            let err =
                resume_handle_id("claude", Some("claude"), "Claude", &handle, true).unwrap_err();
            assert!(err.is_stale_session_handle(), "{err:?}");
            assert!(
                err.to_string().contains("8192 byte provider id cap"),
                "{err}"
            );
            assert!(!err.to_string().contains(&over_id), "value echoed: {err}");
        }
    }

    #[test]
    fn respond_guard_restores_on_drop_only_in_same_epoch() {
        let map = PendingPermissions::new();
        map.insert("a".into(), 1);
        // Abort/error drop in the same epoch: entry restored,
        // still answerable.
        drop(map.take_for_respond("a").unwrap());
        assert!(map.contains_key("a"));
        // Delivered answer disarms: nothing restored, and a
        // double-respond loser finds no entry to ack.
        let mut guard = map.take_for_respond("a").unwrap();
        assert_eq!(*guard.entry(), 1);
        guard.disarm();
        drop(guard);
        assert!(!map.contains_key("a"));
        assert!(map.take_for_respond("a").is_none());
        // Turn-end clear during the send: restore must not
        // resurrect into the next epoch.
        map.insert("b".into(), 2);
        let guard = map.take_for_respond("b").unwrap();
        map.clear();
        drop(guard);
        assert!(!map.contains_key("b"), "restored after clear");
        // Successor admitted under the same id during the
        // send: restore must not overwrite it.
        map.insert("c".into(), 3);
        let guard = map.take_for_respond("c").unwrap();
        map.insert("c".into(), 4);
        drop(guard);
        assert_eq!(map.with_entry("c", |e| e.copied()), Some(4));
        // Drain also bumps the epoch.
        let guard = map.take_for_respond("c").unwrap();
        assert!(map.drain().is_empty());
        drop(guard);
        assert!(!map.contains_key("c"), "restored after drain");
    }

    #[test]
    fn requeue_guard_restores_unreplied_on_drop() {
        let pending = Arc::new(Mutex::new(vec![
            permission_request("a"),
            permission_request("b"),
            permission_request("c"),
        ]));
        let mut guard = PermissionRequeueGuard::drain(pending.clone());
        assert!(pending.lock().unwrap().is_empty());
        // "a" replied; abort during "b"'s reply: b and c
        // re-queue, a does not.
        guard.pop_front();
        drop(guard);
        let ids: Vec<String> = pending
            .lock()
            .unwrap()
            .iter()
            .map(|r| r.id.clone())
            .collect();
        assert_eq!(ids, ["b", "c"]);
        // A successor admitted under a drained id meanwhile
        // is not duplicated by the re-queue.
        let guard = PermissionRequeueGuard::drain(pending.clone());
        pending.lock().unwrap().push(permission_request("b"));
        drop(guard);
        let ids: Vec<String> = pending
            .lock()
            .unwrap()
            .iter()
            .map(|r| r.id.clone())
            .collect();
        assert_eq!(ids, ["b", "c"]);
    }

    #[test]
    fn receiver_guard_abandon_marks_dead_restore_disarms() {
        use std::sync::atomic::AtomicUsize;
        let slot = Arc::new(Mutex::new(Some(1)));
        let hits = Arc::new(AtomicUsize::new(0));
        // Armed drop (abort): closure runs, receiver is NOT
        // restored into the slot.
        let h = hits.clone();
        drop(
            ReceiverGuard::take_abandon(&slot, move || {
                h.fetch_add(1, Ordering::SeqCst);
            })
            .unwrap(),
        );
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        assert!(slot.lock().unwrap().is_none());
        // Empty slot takes nothing.
        assert!(ReceiverGuard::take_restore(&slot).is_none());
        // Restore on normal exit disarms the closure.
        *slot.lock().unwrap() = Some(2);
        let h = hits.clone();
        let mut guard = ReceiverGuard::take_abandon(&slot, move || {
            h.fetch_add(1, Ordering::SeqCst);
        })
        .unwrap();
        assert_eq!(*guard, 2);
        guard.replace(3);
        guard.restore();
        drop(guard);
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        assert_eq!(*slot.lock().unwrap(), Some(3));
        // Restore posture: armed drop puts the receiver back,
        // but never overwrites a successor in the slot.
        drop(ReceiverGuard::take_restore(&slot).unwrap());
        assert_eq!(*slot.lock().unwrap(), Some(3));
        let mut guard = ReceiverGuard::take_restore(&slot).unwrap();
        *slot.lock().unwrap() = Some(4);
        drop(guard);
        assert_eq!(*slot.lock().unwrap(), Some(4));
        guard = ReceiverGuard::take_restore(&slot).unwrap();
        *slot.lock().unwrap() = Some(5);
        guard.restore();
        assert_eq!(*slot.lock().unwrap(), Some(5));
    }
}
