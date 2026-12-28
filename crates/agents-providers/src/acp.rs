//! Generic ACP provider (Agent Client Protocol, agentclientprotocol.com).
//!
//! Port of `packages/server/src/server/agent/providers/generic-acp-agent.ts`
//! and `acp-agent.ts`: an ACP agent is a subprocess speaking newline-delimited
//! JSON-RPC over stdio. The client sends `initialize`, `session/new`, and
//! `session/prompt`; the agent streams `session/update` notifications back
//! (agent message chunks, thought chunks, tool calls) and may raise
//! `session/request_permission` requests the client answers.
//!
//! v1 implements the prompt/update/permission loop over stdio. Provider
//! specifics (Cursor, Kimi, Kiro, Trae) differ only in binary + args and
//! are configured through `AcpSpec`.
//!
//! Turn outcome follows the prompt result's `stopReason`:
//! `end_turn` completes, `cancelled` cancels, and `refusal` /
//! `max_tokens` / `max_turn_requests` fail the turn
//! (`TurnFailed`) — the agent stopped without finishing, so
//! reporting success would hide a truncated/refused answer.
//! A missing, non-string, or unknown `stopReason` also fails
//! (naming the value): only an explicit `end_turn` is success.

use crate::jsonrpc::{JsonRpcIncoming, JsonRpcTransport};
use agents_core::provider::{
    bound_echo_key, bound_echo_keys, AgentCapabilityFlags, AgentClient, AgentEventSink,
    AgentModelDefinition, AgentPermissionRequest, AgentPermissionResponse, AgentRunResult,
    AgentSession, AgentSessionConfig, AgentStreamEvent, AgentUsage, ProviderCatalog,
};
use agents_core::{AgentMode, AgentsError, PersistenceHandle, Result, RuntimeInfo};
use async_trait::async_trait;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// Static spec for one ACP agent binary.
#[derive(Debug, Clone)]
pub struct AcpSpec {
    pub id: std::borrow::Cow<'static, str>,
    pub label: std::borrow::Cow<'static, str>,
    pub binary: std::borrow::Cow<'static, str>,
    pub args: Vec<std::borrow::Cow<'static, str>>,
    /// Extra env from a custom-provider override.
    pub env: HashMap<String, String>,
    /// Extra argv from a custom-provider override.
    pub extra_args: Vec<String>,
    /// Configured model list (`agents.providers.<id>.models`):
    /// when non-empty it replaces runtime-discovered models in
    /// the catalog (docs/custom-providers.md).
    pub models: Vec<AgentModelDefinition>,
    /// `models` came from explicit user config
    /// (`agents.providers.<id>.models`, registry) rather
    /// than `additionalModels` alone over the empty
    /// built-in base: only then can the catalog be
    /// complete (`incomplete: false`, once modes are
    /// known). An additional-only list stays incomplete
    /// even after a session advertises modes.
    pub models_configured: bool,
}

/// Built-in ACP specs. Only opencode-acp is proven live in this
/// repo; cursor/kimi/kiro/trae/copilot/antigravity are configured
/// from vendor docs and unproven until dogfooded (docs/providers.md).
pub fn builtin_acp_specs() -> Vec<AcpSpec> {
    vec![
        AcpSpec {
            id: std::borrow::Cow::Borrowed("cursor"),
            label: std::borrow::Cow::Borrowed("Cursor (ACP)"),
            binary: std::borrow::Cow::Borrowed("cursor-agent"),
            args: vec![std::borrow::Cow::Borrowed("acp")],
            env: HashMap::new(),
            extra_args: Vec::new(),
            models: Vec::new(),
            models_configured: false,
        },
        AcpSpec {
            id: std::borrow::Cow::Borrowed("kimi"),
            label: std::borrow::Cow::Borrowed("Kimi (ACP)"),
            binary: std::borrow::Cow::Borrowed("kimi"),
            args: vec![std::borrow::Cow::Borrowed("acp")],
            env: HashMap::new(),
            extra_args: Vec::new(),
            models: Vec::new(),
            models_configured: false,
        },
        AcpSpec {
            id: std::borrow::Cow::Borrowed("kiro"),
            label: std::borrow::Cow::Borrowed("Kiro (ACP)"),
            binary: std::borrow::Cow::Borrowed("kiro-cli"),
            args: vec![std::borrow::Cow::Borrowed("acp")],
            env: HashMap::new(),
            extra_args: Vec::new(),
            models: Vec::new(),
            models_configured: false,
        },
        AcpSpec {
            id: std::borrow::Cow::Borrowed("trae"),
            label: std::borrow::Cow::Borrowed("Trae (ACP)"),
            binary: std::borrow::Cow::Borrowed("traecli"),
            args: vec![
                std::borrow::Cow::Borrowed("acp"),
                std::borrow::Cow::Borrowed("serve"),
            ],
            env: HashMap::new(),
            extra_args: Vec::new(),
            models: Vec::new(),
            models_configured: false,
        },
        // GitHub Copilot CLI over its official ACP mode (`copilot --acp`).
        // TS: `providers/copilot-acp-agent.ts`
        // (`defaultCommand: ["copilot", "--acp"]`); modes agent/plan/allow-all
        // are ACP session modes, not CLI flags.
        AcpSpec {
            id: std::borrow::Cow::Borrowed("copilot"),
            label: std::borrow::Cow::Borrowed("GitHub Copilot (ACP)"),
            binary: std::borrow::Cow::Borrowed("copilot"),
            args: vec![std::borrow::Cow::Borrowed("--acp")],
            env: HashMap::new(),
            extra_args: Vec::new(),
            models: Vec::new(),
            models_configured: false,
        },
        // Antigravity over the official `agy acp` CLI (docs/providers.md,
        // public-docs/supported-providers/antigravity.md; the TS adapter
        // is the `antigravity-provider` plugin, which drives ACP).
        // Known quirk, handled by the TS plugin and NOT normalized here:
        // agy 1.5.13–1.5.19 reports an internal executor failure as
        // assistant text framed "\n⚠ <message>\n" while still ending the
        // turn with end_turn.
        AcpSpec {
            id: std::borrow::Cow::Borrowed("antigravity"),
            label: std::borrow::Cow::Borrowed("Antigravity (ACP)"),
            binary: std::borrow::Cow::Borrowed("agy"),
            args: vec![std::borrow::Cow::Borrowed("acp")],
            env: HashMap::new(),
            extra_args: Vec::new(),
            models: Vec::new(),
            models_configured: false,
        },
        // OpenCode over `opencode acp` (proven real 1.19.6: initialize,
        // session/new with model/mode configOptions, prompt + codeword
        // recall across turns, usage in the prompt result,
        // sessionCapabilities fork/close/resume, loadSession). The
        // `opencode` provider id stays on the serve driver; this is the
        // opt-in ACP alternative, which also accepts per-session
        // `mcpServers` that serve cannot.
        AcpSpec {
            id: std::borrow::Cow::Borrowed("opencode-acp"),
            label: std::borrow::Cow::Borrowed("OpenCode (ACP)"),
            binary: std::borrow::Cow::Borrowed("opencode"),
            args: vec![std::borrow::Cow::Borrowed("acp")],
            env: HashMap::new(),
            extra_args: Vec::new(),
            models: Vec::new(),
            models_configured: false,
        },
    ]
}

/// One advertised session config option (`configOptions` in the
/// `session/new` / `session/load` result, ACP session-config-options):
/// a select with a current value. `category` is `model` / `mode` /
/// `thought_level` / … when the agent tags it; OpenCode uses ids
/// `model`, `effort`, `mode` with matching categories.
#[derive(Debug, Clone, Default)]
pub struct AcpConfigOption {
    pub id: String,
    pub category: Option<String>,
    pub current: Option<String>,
    /// (value, label, description) per selectable entry, groups flattened.
    pub values: Vec<(String, String, Option<String>)>,
}

impl AcpConfigOption {
    fn is(&self, kind: &str) -> bool {
        self.category.as_deref() == Some(kind) || self.id == kind
    }
}

/// Catalog/permission parse bounds: one 100 MiB frame must not
/// clone millions of model/mode/permission entries into caches
/// held for the client's life. The per-field caps alone still
/// multiply out: 64 options × 512 values × ~3 KiB of strings is
/// ~96 MiB retained in the session, and cloning the
/// thought_level list into every model turned a ~3 MiB frame
/// (512 models + 512 thinking values at the string cap) into
/// ~800 MiB of cached catalog. The aggregate retained-byte
/// caps bound both: the session's parsed options, and the
/// catalog built from them (cloned again on every fetch).
/// Charges price each string at its length plus a slot, and
/// each entry at a fixed overhead covering its struct and
/// container slack, mirroring `retained_len_capped` in core.
const MAX_CONFIG_OPTIONS: usize = 64;
const MAX_CONFIG_VALUES: usize = 512;
/// Visited-entry cap for one select's flatten walk: the
/// value cap alone does not bound the walk, because group
/// and invalid/oversize entries never fill `out` — a frame
/// of millions of them was traversed whole. 8192 leaves
/// generous slack over 512 retained values for groups and
/// dropped entries in a legitimate select.
const MAX_CONFIG_VISITED_ENTRIES: usize = 8192;
const MAX_CONFIG_DEPTH: usize = 8;
const MAX_CONFIG_STRING_BYTES: usize = 1024;
const MAX_PERMISSION_OPTIONS: usize = 64;
const MAX_CONFIG_RETAINED_BYTES: usize = 2 * 1024 * 1024;
const MAX_CATALOG_RETAINED_BYTES: usize = 4 * 1024 * 1024;

fn bounded_config_string(value: &str) -> Option<String> {
    (value.len() <= MAX_CONFIG_STRING_BYTES).then(|| value.to_string())
}

fn retained_string_bytes(value: &str) -> usize {
    value.len().saturating_add(64)
}

fn retained_option_string_bytes(value: Option<&str>) -> usize {
    value.map_or(64, retained_string_bytes)
}

/// Retained charge for one `(value, label, description)`
/// select entry under a per-entry struct/container overhead.
fn retained_entry_bytes(
    overhead: usize,
    value: &str,
    label: &str,
    description: Option<&str>,
) -> usize {
    overhead
        .saturating_add(retained_string_bytes(value))
        .saturating_add(retained_string_bytes(label))
        .saturating_add(retained_option_string_bytes(description))
}

/// Flatten one select's grouped entries into retained
/// `(value, label, description)` rows, charging each
/// entry against the aggregate retained budget *before*
/// cloning it: flattening first cloned up to 512 entries
/// per option and only then dropped the ones the budget
/// refused. The retained set and order are unchanged —
/// the first [`MAX_CONFIG_VALUES`] valid entries are
/// considered in advertised order, entries that do not
/// fit drop without cloning, and smaller later entries
/// may still fit — and the walk itself stops after
/// [`MAX_CONFIG_VISITED_ENTRIES`] visited entries.
fn flatten_select_values(
    options: &[Value],
    used: &mut usize,
) -> Vec<(String, String, Option<String>)> {
    struct Walk<'a> {
        used: &'a mut usize,
        valid_seen: usize,
        visited: usize,
        out: Vec<(String, String, Option<String>)>,
    }
    fn walk(options: &[Value], depth: usize, state: &mut Walk<'_>) {
        if depth > MAX_CONFIG_DEPTH {
            return;
        }
        for entry in options {
            if state.valid_seen >= MAX_CONFIG_VALUES || state.visited >= MAX_CONFIG_VISITED_ENTRIES
            {
                return;
            }
            state.visited += 1;
            if let Some(group) = entry.get("options").and_then(|v| v.as_array()) {
                walk(group, depth + 1, state);
                continue;
            }
            let Some(value) = entry
                .get("value")
                .or_else(|| entry.get("id"))
                .and_then(|v| v.as_str())
                .filter(|value| value.len() <= MAX_CONFIG_STRING_BYTES)
            else {
                continue;
            };
            state.valid_seen += 1;
            let label = entry
                .get("name")
                .or_else(|| entry.get("label"))
                .and_then(|v| v.as_str())
                .filter(|label| label.len() <= MAX_CONFIG_STRING_BYTES)
                .unwrap_or(value);
            let description = entry
                .get("description")
                .and_then(|v| v.as_str())
                .filter(|description| description.len() <= MAX_CONFIG_STRING_BYTES);
            let charge = retained_entry_bytes(256, value, label, description);
            if state.used.saturating_add(charge) > MAX_CONFIG_RETAINED_BYTES {
                continue;
            }
            *state.used += charge;
            state.out.push((
                value.to_string(),
                label.to_string(),
                description.map(str::to_string),
            ));
        }
    }
    let mut state = Walk {
        used,
        valid_seen: 0,
        visited: 0,
        out: Vec::new(),
    };
    walk(options, 0, &mut state);
    state.out
}

/// Raw `(id, category)` of a config option as the retained
/// option will carry them (over-cap strings drop to absent),
/// for deciding which options the catalog/session lookups
/// will actually find before allocating any of them.
fn raw_config_option_id_category(option: &Value) -> Option<(&str, Option<&str>)> {
    let id = option
        .get("id")
        .or_else(|| option.get("configId"))
        .and_then(|v| v.as_str())
        .filter(|id| id.len() <= MAX_CONFIG_STRING_BYTES)?;
    let category = option
        .get("category")
        .and_then(|v| v.as_str())
        .filter(|category| category.len() <= MAX_CONFIG_STRING_BYTES);
    Some((id, category))
}

/// Parse `configOptions` out of a session setup / set_config_option
/// result. Empty when the agent advertises none.
///
/// Retained bytes are capped in aggregate
/// (`MAX_CONFIG_RETAINED_BYTES`), not just per field: entries
/// that do not fit drop, smaller later entries may still fit.
/// The budget is allocated to the selects the session and
/// catalog actually read — the first model, mode, and
/// thought_level (or uncategorized `effort`) options, in that
/// order — before any other advertised option, so a flood of
/// unused selects ahead of them cannot starve the catalog.
/// Retained options keep their advertised order, so
/// first-match lookups see the same option as before.
pub fn parse_config_options(result: &Value) -> Vec<AcpConfigOption> {
    let Some(options) = result.get("configOptions").and_then(|v| v.as_array()) else {
        return Vec::new();
    };
    let candidates: Vec<&Value> = options
        .iter()
        .take(MAX_CONFIG_OPTIONS)
        .filter(|option| raw_config_option_id_category(option).is_some())
        .collect();
    let is_kind = |option: &Value, kind: &str| {
        raw_config_option_id_category(option)
            .is_some_and(|(id, category)| category == Some(kind) || id == kind)
    };
    let first_of = |kind: &str| candidates.iter().position(|option| is_kind(option, kind));
    let thought = first_of("thought_level").or_else(|| {
        candidates.iter().position(|option| {
            raw_config_option_id_category(option)
                .is_some_and(|(id, category)| id == "effort" && category.is_none())
        })
    });
    let mut order: Vec<usize> = Vec::new();
    for index in [first_of("model"), first_of("mode"), thought]
        .into_iter()
        .flatten()
    {
        if !order.contains(&index) {
            order.push(index);
        }
    }
    let rest: Vec<usize> = (0..candidates.len())
        .filter(|index| !order.contains(index))
        .collect();
    order.extend(rest);

    let mut used = 0usize;
    let mut retained: Vec<(usize, AcpConfigOption)> = Vec::new();
    for index in order {
        let option = candidates[index];
        let (id, category) = raw_config_option_id_category(option).expect("candidate checked");
        let current = option
            .get("currentValue")
            .and_then(|v| v.as_str())
            .filter(|current| current.len() <= MAX_CONFIG_STRING_BYTES);
        let header = 256usize
            .saturating_add(retained_string_bytes(id))
            .saturating_add(retained_option_string_bytes(category))
            .saturating_add(retained_option_string_bytes(current));
        if used.saturating_add(header) > MAX_CONFIG_RETAINED_BYTES {
            continue;
        }
        used += header;
        let values = match option.get("options").and_then(|v| v.as_array()) {
            Some(entries) => flatten_select_values(entries, &mut used),
            None => Vec::new(),
        };
        retained.push((
            index,
            AcpConfigOption {
                id: id.to_string(),
                category: category.map(str::to_string),
                current: current.map(str::to_string),
                values,
            },
        ));
    }
    retained.sort_by_key(|(index, _)| *index);
    retained.into_iter().map(|(_, option)| option).collect()
}

fn find_option<'a>(options: &'a [AcpConfigOption], kind: &str) -> Option<&'a AcpConfigOption> {
    options.iter().find(|o| o.is(kind))
}

/// The advertised thinking select: category/id `thought_level`
/// (ACP session-config-options), or OpenCode's `effort` id
/// when it carries no category. An `effort` option tagged
/// with another category is not the thinking select.
fn find_thought_option(options: &[AcpConfigOption]) -> Option<&AcpConfigOption> {
    find_option(options, "thought_level").or_else(|| {
        options
            .iter()
            .find(|o| o.id == "effort" && o.category.is_none())
    })
}

/// Real catalog from advertised config options; `None` when the agent
/// advertised neither a model nor a mode select (caller falls back to
/// the synthetic catalog).
fn catalog_from_options(provider: &str, options: &[AcpConfigOption]) -> Option<ProviderCatalog> {
    let model = find_option(options, "model");
    let mode = find_option(options, "mode");
    if model.is_none() && mode.is_none() {
        return None;
    }
    // Aggregate retained-byte cap, charged before cloning:
    // models and modes first (each retained once), then the
    // thinking bundle replicated into every model. Entries
    // that do not fit drop and flag the catalog incomplete;
    // smaller later entries may still fit.
    let mut used = 512usize.saturating_add(retained_option_string_bytes(
        mode.and_then(|option| option.current.as_deref()),
    ));
    let mut truncated = false;
    let mut models: Vec<AgentModelDefinition> = Vec::new();
    if let Some(option) = model {
        for (value, label, description) in &option.values {
            let charge = retained_entry_bytes(512, value, label, description.as_deref())
                .saturating_add(retained_string_bytes(provider));
            if used.saturating_add(charge) > MAX_CATALOG_RETAINED_BYTES {
                truncated = true;
                continue;
            }
            used += charge;
            models.push(AgentModelDefinition {
                provider: provider.into(),
                id: value.clone(),
                aliases: None,
                is_selectable: Some(true),
                label: label.clone(),
                description: description.clone(),
                is_default: Some(option.current.as_deref() == Some(value.as_str())),
                context_window_max_tokens: None,
                thinking_options: None,
                default_thinking_option_id: None,
                legacy: None,
            });
        }
    }
    // ACP advertises mode id/label/description only; whether
    // a mode runs unattended is not on the wire, so
    // `is_unattended: None` (absent), never a guessed `false`.
    let mut modes: Vec<AgentMode> = Vec::new();
    if let Some(option) = mode {
        for (value, label, description) in &option.values {
            let charge = retained_entry_bytes(512, value, label, description.as_deref());
            if used.saturating_add(charge) > MAX_CATALOG_RETAINED_BYTES {
                truncated = true;
                continue;
            }
            used += charge;
            modes.push(AgentMode {
                id: value.clone(),
                label: label.clone(),
                description: description.clone(),
                icon: None,
                color_tier: None,
                is_unattended: None,
            });
        }
    }
    // The thought_level select is session-level, not
    // per-model; the catalog shape carries thinking options
    // per model, so every advertised model carries the same
    // list and the select's current value as default. This
    // is what core catalog validation checks a selection
    // against before dispatch. That replication is the clone
    // amplification the cap exists for, so the bundle is
    // charged per retained model and attached whole or not
    // at all: a truncated list would make catalog validation
    // reject thinking ids the session still advertises,
    // while no list passes validation through to the
    // session's own select check.
    let thought = find_thought_option(options);
    if let Some(option) = thought.filter(|_| !models.is_empty()) {
        let per_model = option
            .values
            .iter()
            .fold(
                if option.values.is_empty() {
                    0usize
                } else {
                    128
                },
                |total, (value, label, description)| {
                    total.saturating_add(retained_entry_bytes(
                        384,
                        value,
                        label,
                        description.as_deref(),
                    ))
                },
            )
            .saturating_add(retained_option_string_bytes(option.current.as_deref()));
        let replicated = per_model.saturating_mul(models.len());
        if used.saturating_add(replicated) <= MAX_CATALOG_RETAINED_BYTES {
            let thinking_options: Option<Vec<agents_core::agent::AgentSelectOption>> =
                (!option.values.is_empty()).then(|| {
                    option
                        .values
                        .iter()
                        .map(
                            |(value, label, description)| agents_core::agent::AgentSelectOption {
                                id: value.clone(),
                                label: label.clone(),
                                description: description.clone(),
                                is_default: option.current.as_deref() == Some(value.as_str()),
                            },
                        )
                        .collect()
                });
            for model in &mut models {
                model.thinking_options = thinking_options.clone();
                model.default_thinking_option_id = option.current.clone();
            }
        } else if !option.values.is_empty() || option.current.is_some() {
            truncated = true;
        }
    }
    Some(ProviderCatalog {
        incomplete: Some(models.is_empty() || modes.is_empty() || truncated),
        // Only a reported current mode is the default: an
        // advertised select with no `currentValue` does not
        // make its first entry the agent's default.
        default_mode_id: mode.and_then(|o| o.current.clone()),
        models,
        modes,
    })
}

/// Failure message for a non-completing `stopReason`, else
/// `None` (only explicit `end_turn` completes and
/// `cancelled` cancels). Missing / non-string / unknown
/// values fail naming what arrived: defaulting them to
/// `end_turn` reported a turn the agent never declared
/// finished as success.
fn stop_reason_failure(stop_reason: Option<&Value>) -> Option<String> {
    match stop_reason.and_then(|v| v.as_str()) {
        Some("end_turn" | "cancelled") => None,
        Some("refusal") => Some("agent refused the prompt (stopReason: refusal)".into()),
        Some("max_tokens") => {
            Some("turn stopped at the token limit (stopReason: max_tokens)".into())
        }
        Some("max_turn_requests") => {
            Some("turn stopped at the request limit (stopReason: max_turn_requests)".into())
        }
        Some(_) => Some(format!(
            "turn ended with unknown stopReason: {}",
            crate::common::bound_terminal_value(stop_reason)
        )),
        None => Some(format!(
            "turn ended without a valid stopReason: {}",
            crate::common::bound_terminal_value(stop_reason)
        )),
    }
}

/// Usage from a `session/prompt` result (`usage: {inputTokens,
/// outputTokens, totalTokens, cachedReadTokens?, …}`, ACP end-turn
/// usage RFD; OpenCode sends input/output/total).
fn usage_from_result(result: &Value) -> Option<AgentUsage> {
    let usage = result.get("usage")?;
    let get = |keys: &[&str]| {
        keys.iter()
            .find_map(|k| usage.get(k).and_then(|v| v.as_u64()))
    };
    let parsed = AgentUsage {
        input_tokens: get(&["inputTokens"]),
        cached_input_tokens: get(&["cachedReadTokens", "cachedInputTokens"]),
        output_tokens: get(&["outputTokens"]),
        ..Default::default()
    };
    if parsed.input_tokens.is_none()
        && parsed.output_tokens.is_none()
        && parsed.cached_input_tokens.is_none()
    {
        None
    } else {
        Some(parsed)
    }
}

/// One permission option the agent offered (`options` in
/// `session/request_permission` params).
#[derive(Debug, Clone)]
struct PermissionOption {
    option_id: String,
    kind: String,
    name: String,
}

fn parse_permission_options(params: &Value) -> Vec<PermissionOption> {
    params
        .get("options")
        .and_then(|v| v.as_array())
        .map(|options| {
            options
                .iter()
                .take(MAX_PERMISSION_OPTIONS)
                .filter_map(|option| {
                    Some(PermissionOption {
                        option_id: bounded_config_string(option.get("optionId")?.as_str()?)?,
                        kind: crate::common::bound_permission_field(
                            option.get("kind").and_then(|v| v.as_str()).unwrap_or(""),
                        ),
                        name: crate::common::bound_permission_field(
                            option.get("name").and_then(|v| v.as_str()).unwrap_or(""),
                        ),
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Which side of an approve/deny an offered option's ACP
/// `kind` sits on: `allow_once`/`allow_always` approve,
/// `reject_once`/`reject_always` deny. An unrecognized kind
/// proves neither side.
fn permission_option_side(kind: &str) -> Option<bool> {
    if kind.starts_with("allow") {
        Some(true)
    } else if kind.starts_with("reject") || kind.starts_with("deny") {
        Some(false)
    } else {
        None
    }
}

/// Advertised config-option values for one error, bounded
/// like every other known-values echo: an ACP agent can
/// advertise hundreds of long values, and joining them
/// whole built an unbounded error (and log line). Small
/// lists render exactly as the plain join did.
fn bound_known_values<'a>(values: impl Iterator<Item = &'a str>, total: usize) -> String {
    bound_echo_keys(values, total)
}

/// Validate a permission response against the options the
/// agent actually offered, before the pending request is
/// removed: a deny `message` has no ACP outcome shape to
/// ride on, an unknown `selectedActionId` must not silently
/// fall back to a kind heuristic, and a selection whose
/// offered kind is the opposite of `behavior` must not win
/// over it. Every refusal leaves the request answerable.
fn validate_permission_response(
    provider: &str,
    options: Option<&[PermissionOption]>,
    response: &AgentPermissionResponse,
) -> Result<()> {
    let (approve, selected, message) = crate::common::permission_response_fields(response);
    if message.is_some() {
        return Err(crate::common::undeliverable_permission_field(
            provider, "message",
        ));
    }
    let Some(selected) = selected else {
        return Ok(());
    };
    let offered =
        options.and_then(|options| options.iter().find(|option| option.option_id == selected));
    let Some(option) = offered else {
        let known = match options {
            Some(options) if !options.is_empty() => bound_echo_keys(
                options.iter().map(|option| option.option_id.as_str()),
                options.len(),
            ),
            _ => "none".to_string(),
        };
        return Err(AgentsError::InvalidConfig(format!(
            "unknown selectedActionId '{}' for provider '{provider}' permission response (offered: {known}); the request is still pending",
            bound_echo_key(selected)
        )));
    };
    if let Some(side) = permission_option_side(&option.kind) {
        if side != approve {
            return Err(AgentsError::InvalidConfig(format!(
                "selectedActionId '{}' is a '{}' option and contradicts behavior '{}' for provider '{provider}'; the request is still pending",
                bound_echo_key(selected),
                bound_echo_key(&option.kind),
                if approve { "allow" } else { "deny" },
            )));
        }
    }
    Ok(())
}

/// Pick the optionId answering an approve/deny: an explicit
/// `selected_action_id` naming an offered option on the same
/// side as `approve` wins, then the ACP kinds (`allow_once`
/// before `allow_always`, `reject_once` before
/// `reject_always`), then id/name heuristics. A selection
/// that is unknown or opposite-kind yields `None` here too
/// (the caller refuses it first; never a silent fallback to
/// a different option than the one named). `None` = no
/// option fits, answer `cancelled`.
fn choose_permission_option(
    options: &[PermissionOption],
    approve: bool,
    selected_action_id: Option<&str>,
) -> Option<String> {
    if let Some(selected) = selected_action_id.filter(|id| !id.is_empty()) {
        let option = options.iter().find(|o| o.option_id == selected)?;
        if permission_option_side(&option.kind).is_some_and(|side| side != approve) {
            return None;
        }
        return Some(selected.to_string());
    }
    let kinds: &[&str] = if approve {
        &["allow_once", "allow_always"]
    } else {
        &["reject_once", "reject_always"]
    };
    for kind in kinds {
        if let Some(option) = options.iter().find(|o| o.kind == *kind) {
            return Some(option.option_id.clone());
        }
    }
    let prefix = if approve { "allow" } else { "reject" };
    if let Some(option) = options.iter().find(|o| o.kind.starts_with(prefix)) {
        return Some(option.option_id.clone());
    }
    let needles: &[&str] = if approve {
        &["allow", "approve", "once", "always"]
    } else {
        &["reject", "deny"]
    };
    options
        .iter()
        .find(|o| {
            let id = o.option_id.to_ascii_lowercase();
            let name = o.name.to_ascii_lowercase();
            needles.iter().any(|n| id.contains(n) || name.contains(n))
        })
        .map(|o| o.option_id.clone())
}

/// Newline-delimited JSON-RPC transport over a child process's stdio.
///
/// Thin wrapper over the shared [`JsonRpcTransport`] (`jsonrpc.rs`).
/// Incoming messages are the transport's own bounded channel, with
/// no forwarding task or second queue: a prompt response is only
/// dispatched after every update that preceded it on the wire is
/// already in that channel, so the turn loop's post-response
/// drain cannot miss a backlog stranded in a forwarder.
pub struct AcpTransport {
    inner: Arc<JsonRpcTransport>,
}

impl AcpTransport {
    /// Spawn the ACP agent process and start the reader task.
    pub async fn spawn_with_env(
        binary: &std::path::Path,
        args: &[String],
        cwd: &str,
        env: &HashMap<String, String>,
    ) -> Result<(
        Arc<Self>,
        crate::transport_channel::ByteBoundedReceiver<JsonRpcIncoming>,
    )> {
        let (inner, incoming_rx) =
            JsonRpcTransport::spawn_with_env(binary, args, cwd, "acp", env).await?;
        Ok((Arc::new(AcpTransport { inner }), incoming_rx))
    }

    /// Redacted bounded stderr suffix for process-ended errors.
    pub fn stderr_suffix(&self) -> String {
        self.inner.stderr_suffix()
    }

    /// Send a request and await its result.
    pub async fn request(&self, method: &str, params: Value) -> Result<Value> {
        self.inner.request(method, params).await
    }

    pub async fn request_raw(
        &self,
        method: &str,
        params: Value,
    ) -> std::result::Result<Value, Value> {
        self.inner.request_raw(method, params).await
    }

    pub async fn request_raw_timeout(
        &self,
        method: &str,
        params: Value,
        limit: std::time::Duration,
    ) -> std::result::Result<Value, Value> {
        self.inner.request_raw_timeout(method, params, limit).await
    }

    /// `request` with a deadline and pending-waiter cleanup.
    pub async fn request_timeout(
        &self,
        method: &str,
        params: Value,
        limit: std::time::Duration,
    ) -> Result<Value> {
        self.inner.request_timeout(method, params, limit).await
    }

    /// Answer a server request (e.g. `session/request_permission`).
    pub async fn respond(&self, id: &Value, result: Value) -> Result<()> {
        self.inner.respond(id, result).await
    }

    /// Fire-and-forget notification.
    pub async fn notify(&self, method: &str, params: Value) -> Result<()> {
        self.inner.notify(method, params).await
    }

    pub fn respond_detached(&self, id: Value, result: Value) {
        self.inner.respond_detached(id, result);
    }

    pub fn respond_error_detached(&self, id: Value, code: i64, message: &str) {
        self.inner.respond_error_detached(id, code, message);
    }

    pub fn notify_detached(&self, method: &str, params: Value) {
        self.inner.notify_detached(method, params);
    }

    pub fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }

    /// Kill the agent child process group.
    pub fn kill_child(&self) {
        self.inner.kill_child();
    }
}

/// The ACP major protocol version this client speaks: the
/// `initialize` request sends it, and the response must
/// report exactly it (ACP initialization: the agent echoes
/// the requested version when it supports it, otherwise
/// answers its latest, and the client closes on mismatch).
const ACP_PROTOCOL_VERSION: u64 = 1;

/// `initialize` result `protocolVersion`: required, and
/// exactly the integer [`ACP_PROTOCOL_VERSION`] — the same
/// strict check the plugin runtime applies to its
/// `initialize` result. Missing and wrong-typed (string,
/// float, null, negative, bool) are distinguished from an
/// integer this client does not speak, so an agent author
/// can tell a malformed result from a version skew. The
/// wrong-typed value itself is never echoed (it can be an
/// arbitrarily large string/object); its JSON type is.
fn validate_acp_protocol_version(provider: &str, initialized: &Value) -> Result<()> {
    match initialized.get("protocolVersion") {
        None => Err(AgentsError::provider(
            provider,
            format!(
                "ACP initialize result is missing required 'protocolVersion' \
                 (integer {ACP_PROTOCOL_VERSION})"
            ),
        )),
        Some(raw) => match raw.as_u64() {
            Some(version) if version == ACP_PROTOCOL_VERSION => Ok(()),
            Some(version) => Err(AgentsError::provider(
                provider,
                format!(
                    "ACP protocolVersion {version} unsupported \
                     (this client speaks {ACP_PROTOCOL_VERSION})"
                ),
            )),
            None => Err(AgentsError::provider(
                provider,
                format!(
                    "ACP protocolVersion must be the integer \
                     {ACP_PROTOCOL_VERSION}, got {}",
                    match raw {
                        Value::Null => "null",
                        Value::Bool(_) => "a boolean",
                        Value::Number(_) => "a non-integer number",
                        Value::String(_) => "a string",
                        Value::Array(_) => "an array",
                        Value::Object(_) => "an object",
                    }
                ),
            )),
        },
    }
}

/// Whether the advertised `configOptions` carry a mode
/// select: the only proven dynamic-mode surface
/// (`session/set_config_option` on that select).
fn advertises_mode_select(options: &[AcpConfigOption]) -> bool {
    find_option(options, "mode").is_some()
}

/// Reject `http`/`sse` MCP servers the agent did not
/// advertise in `agentCapabilities.mcpCapabilities`
/// (omitted means unsupported, per ACP capability rules;
/// stdio is the baseline and always passes). Key-specific
/// and sorted like the format validation, so the reported
/// server is deterministic; urls and header values
/// (credentials) never appear in the error.
fn validate_mcp_transports(
    provider: &str,
    servers: Option<&HashMap<String, agents_core::provider::McpServerConfig>>,
    mcp_http: bool,
    mcp_sse: bool,
) -> Result<()> {
    use agents_core::provider::McpServerConfig;
    let Some(servers) = servers.filter(|servers| !servers.is_empty()) else {
        return Ok(());
    };
    let mut names: Vec<&String> = servers.keys().collect();
    names.sort();
    for name in names {
        let (transport, advertised) = match &servers[name] {
            McpServerConfig::Http { .. } => ("http", mcp_http),
            McpServerConfig::Sse { .. } => ("sse", mcp_sse),
            McpServerConfig::Stdio { .. } => continue,
        };
        if !advertised {
            return Err(AgentsError::InvalidConfig(format!(
                "mcpServers[{:?}].type: '{transport}' MCP servers are not \
                 supported by provider '{provider}' (the ACP agent did not \
                 advertise agentCapabilities.mcpCapabilities.{transport} in \
                 initialize, so the server would not be connected): use type \
                 'stdio', or choose a provider that advertises {transport} MCP \
                 (docs/providers.md capability matrix)",
                bound_echo_key(name)
            )));
        }
    }
    Ok(())
}

/// Single capability constructor for client and session.
/// `load_session`/`fork`/`http_mcp` are learned from
/// `initialize` (`agentCapabilities.loadSession` /
/// `sessionCapabilities.fork` /
/// `agentCapabilities.mcpCapabilities.http`) and
/// `dynamic_modes` from the session's advertised mode
/// select; the client advertises the conservative
/// pre-initialize view (`load_session`/`dynamic_modes`
/// false until learned — the bools have no unknown
/// spelling, so they must not claim resume or mode
/// switching not yet proven — fork/http unknown/`None`)
/// and each session the learned truth, so a no-load agent
/// never claims persistence it cannot resume and an agent
/// with no mode select never claims dynamic modes. The
/// client caches the learned flags after the first spawn
/// (`learned_capabilities`) and serves them through
/// `capabilities_snapshot`, so `provider.list` stops
/// reporting unknown fork/http and unproven
/// persistence/dynamic modes once a session has spawned;
/// before that, an absent optional flag means unknown, not
/// unsupported (docs/providers.md).
fn acp_capabilities(
    load_session: bool,
    fork: Option<bool>,
    http_mcp: Option<bool>,
    dynamic_modes: bool,
) -> AgentCapabilityFlags {
    AgentCapabilityFlags {
        supports_streaming: true,
        supports_session_persistence: load_session,
        supports_fork_current: fork,
        supports_dynamic_modes: dynamic_modes,
        supports_mcp_servers: true,
        supports_http_mcp_servers: http_mcp,
        // ACP session/new + session/load carry no proven
        // system prompt field in-tree (opencode-acp included:
        // it is not the serve driver): reject, never drop.
        supports_system_prompt: Some(false),
        // Thinking selection rides
        // `session/set_config_option` on the advertised
        // `thought_level` select; an agent that does not
        // advertise it rejects the selection at session
        // creation (apply_config), never drops it.
        supports_thinking_option: Some(true),
        // ACP session/new + session/load carry no proven
        // providerOptions field in-tree (opencode-acp included):
        // reject non-null values, never drop them.
        supports_provider_options: Some(false),
        supports_reasoning_stream: true,
        supports_tool_invocations: true,
        // No ACP rewind/fork-to-message is wired (session/fork
        // clones at the current position, it does not cut).
        supports_rewind_conversation: Some(false),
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

/// ACP provider client.
pub struct AcpClient {
    spec: AcpSpec,
    capabilities: AgentCapabilityFlags,
    /// Resolved at construction; re-resolved while missing
    /// (installed since; bare-name misses negative-cached
    /// briefly) at is_available/create/resume.
    binary_path: crate::common::BinarySlot,
    /// Last real catalog learned from a session's `configOptions`;
    /// `fetch_catalog` serves it once known, synthetic before that.
    catalog_cache: Arc<Mutex<Option<ProviderCatalog>>>,
    /// Capabilities learned from the last `initialize`;
    /// `capabilities_snapshot` serves these once known.
    learned_capabilities: Arc<Mutex<Option<AgentCapabilityFlags>>>,
    /// `(http, sse)` from the last `initialize`'s
    /// `agentCapabilities.mcpCapabilities`, for pre-spawn
    /// `validate_mcp_servers` once known (`None` = unknown,
    /// pass through; the fresh spawn re-checks). The flags
    /// cache cannot carry `sse` (no such capability flag).
    learned_mcp_transports: Arc<Mutex<Option<(bool, bool)>>>,
    /// Agent's own default model: the model select's current
    /// value on a fresh `session/new`, before any selection
    /// applies. Cached so a later resume (whose `session/load`
    /// current is the resumed session's model, not the
    /// default) and a live clear know what "clear" returns
    /// to. A configured catalog default wins over it.
    default_model_cache: Arc<Mutex<Option<String>>>,
}

impl AcpClient {
    pub fn spec(&self) -> &AcpSpec {
        &self.spec
    }

    pub fn new(spec: AcpSpec) -> Self {
        let binary_path =
            crate::common::BinarySlot::new(crate::process::find_binary(&spec.binary), &spec.binary);
        AcpClient {
            spec,
            capabilities: acp_capabilities(false, None, None, false),
            binary_path,
            catalog_cache: Arc::new(Mutex::new(None)),
            learned_capabilities: Arc::new(Mutex::new(None)),
            learned_mcp_transports: Arc::new(Mutex::new(None)),
            default_model_cache: Arc::new(Mutex::new(None)),
        }
    }
}

/// Capabilities learned from `initialize`:
/// `sessionCapabilities.close` / `.fork`, top-level
/// `agentCapabilities.loadSession`, and
/// `agentCapabilities.mcpCapabilities.http` / `.sse`
/// (omitted or non-`true` means unsupported).
#[derive(Clone, Copy)]
struct AcpLearnedCaps {
    close: bool,
    fork: bool,
    load_session: bool,
    mcp_http: bool,
    mcp_sse: bool,
}

impl AcpClient {
    /// Spawn + `initialize`. Returns the transport, the incoming
    /// channel, and the learned capabilities.
    async fn spawn_initialized(
        &self,
        config: &AgentSessionConfig,
    ) -> Result<(
        Arc<AcpTransport>,
        crate::transport_channel::ByteBoundedReceiver<JsonRpcIncoming>,
        AcpLearnedCaps,
    )> {
        let binary = crate::common::resolve_binary(&self.binary_path, &self.spec.binary)
            .ok_or_else(|| {
                AgentsError::ProviderUnavailable(format!(
                    "ACP agent binary '{}' not found on PATH",
                    self.spec.binary
                ))
            })?;
        let mut args: Vec<String> = self.spec.args.iter().map(|s| s.to_string()).collect();
        args.extend(self.spec.extra_args.iter().cloned());
        let (transport, mut incoming) =
            AcpTransport::spawn_with_env(&binary, &args, &config.cwd, &self.spec.env).await?;
        // fs/terminal are false: this client implements neither
        // `fs/read_text_file` nor `terminal/*` callbacks, so it must
        // not advertise them (the agent then uses its own tools).
        // Drain while awaiting: setup-phase incoming is discarded
        // so a flooding agent cannot fill the bounded channel and
        // strand the initialize response behind it.
        let initialized = crate::jsonrpc::drain_while(
            &mut incoming,
            transport.request_timeout(
                "initialize",
                json!({
                    "protocolVersion": ACP_PROTOCOL_VERSION,
                    "clientCapabilities": { "fs": { "readTextFile": false, "writeTextFile": false }, "terminal": false },
                    "clientInfo": { "name": "agents-core", "version": "0.1.0" },
                }),
                crate::SETUP_RPC_TIMEOUT,
            ),
        )
        .await;
        let initialized = match initialized {
            Ok(v) => v,
            Err(e) => {
                transport.kill_child();
                return Err(e);
            }
        };
        // Strict version check before anything is learned
        // or sent: a missing/wrong-typed/unsupported
        // `protocolVersion` refuses (and kills the child)
        // instead of speaking v1 shapes at an agent that
        // never agreed to them. A provider error, not a
        // stale handle: resume must not mask it with a
        // fresh session.
        if let Err(e) = validate_acp_protocol_version(&self.spec.id, &initialized) {
            transport.kill_child();
            return Err(e);
        }
        let agent_caps = initialized
            .get("agentCapabilities")
            .or_else(|| initialized.get("capabilities"));
        let session_caps = agent_caps.and_then(|caps| caps.get("sessionCapabilities"));
        let advertised = |name: &str| {
            session_caps
                .and_then(|caps| caps.get(name))
                .is_some_and(|v| v.is_object() || v.as_bool() == Some(true))
        };
        // `loadSession` is a top-level agent capability, not a
        // sessionCapabilities entry; absent/false means
        // `session/load` must not be attempted.
        let load_session = agent_caps
            .and_then(|caps| caps.get("loadSession"))
            .is_some_and(|v| v.as_bool() == Some(true) || v.is_object());
        // `mcpCapabilities.http` / `.sse` are booleans
        // defaulting false: only an explicit `true`
        // advertises the transport (stdio is baseline).
        let mcp_caps = agent_caps.and_then(|caps| caps.get("mcpCapabilities"));
        let mcp_transport = |name: &str| {
            mcp_caps
                .and_then(|caps| caps.get(name))
                .is_some_and(|v| v.as_bool() == Some(true))
        };
        let learned = AcpLearnedCaps {
            close: advertised("close"),
            fork: advertised("fork"),
            load_session,
            mcp_http: mcp_transport("http"),
            mcp_sse: mcp_transport("sse"),
        };
        // Cache for provider.list / capabilities_snapshot
        // and pre-spawn MCP validation: after the first
        // spawn the wire reports the learned truth instead
        // of unknown fork/http + unproven load. Dynamic
        // modes are per-session (the mode select rides
        // `session/new`/`session/load`, not `initialize`),
        // so preserve the last session's answer here;
        // `build_session` overwrites it with the new
        // session's truth.
        let dynamic_modes = self
            .learned_capabilities
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|caps| caps.supports_dynamic_modes);
        *self.learned_capabilities.lock().unwrap() = Some(acp_capabilities(
            learned.load_session,
            Some(learned.fork),
            Some(learned.mcp_http),
            dynamic_modes,
        ));
        *self.learned_mcp_transports.lock().unwrap() = Some((learned.mcp_http, learned.mcp_sse));
        Ok((transport, incoming, learned))
    }

    /// Test constructor with an explicit binary path.
    pub fn with_binary(spec: AcpSpec, binary_path: PathBuf) -> Self {
        AcpClient {
            spec,
            capabilities: acp_capabilities(false, None, None, false),
            binary_path: crate::common::BinarySlot::resolved(binary_path),
            catalog_cache: Arc::new(Mutex::new(None)),
            learned_capabilities: Arc::new(Mutex::new(None)),
            learned_mcp_transports: Arc::new(Mutex::new(None)),
            default_model_cache: Arc::new(Mutex::new(None)),
        }
    }

    /// Mode check before spawn when a previous session
    /// already advertised the mode select (the catalog
    /// cache): a mode outside it rejects without spawning.
    /// Pre-spawn with nothing advertised yet the mode
    /// passes through and `apply_config` validates it
    /// against the new session's advertised values.
    fn validate_cached_mode(&self, mode_id: Option<&str>) -> Result<()> {
        if let Some(mode_id) = mode_id {
            if mode_id.trim().is_empty() {
                return Err(AgentsError::InvalidConfig(
                    "modeId must not be empty".into(),
                ));
            }
            let cached = self.catalog_cache.lock().unwrap().clone();
            if let Some(catalog) = cached.filter(|catalog| !catalog.modes.is_empty()) {
                crate::common::validate_mode(&self.spec.id, &catalog.modes, Some(mode_id))?;
            }
        }
        Ok(())
    }

    fn build_session(
        &self,
        session_id: String,
        transport: Arc<AcpTransport>,
        incoming: crate::transport_channel::ByteBoundedReceiver<JsonRpcIncoming>,
        learned: AcpLearnedCaps,
        config_options: Vec<AcpConfigOption>,
        fresh: bool,
    ) -> Arc<AcpSession> {
        // A fresh session's advertised current model is the
        // agent's own default; a resumed session's current is
        // whatever that session last ran, so only `session/new`
        // teaches the cache.
        if fresh {
            if let Some(current) =
                find_option(&config_options, "model").and_then(|o| o.current.clone())
            {
                *self.default_model_cache.lock().unwrap() = Some(current);
            }
        }
        let default_model = crate::common::default_model(&self.spec.models)
            .or_else(|| self.default_model_cache.lock().unwrap().clone());
        let dynamic_modes = advertises_mode_select(&config_options);
        // The session's advertised mode select is the
        // dynamic-modes truth; cache it for
        // `capabilities_snapshot` alongside the
        // initialize-learned flags.
        *self.learned_capabilities.lock().unwrap() = Some(acp_capabilities(
            learned.load_session,
            Some(learned.fork),
            Some(learned.mcp_http),
            dynamic_modes,
        ));
        let session = Arc::new(AcpSession {
            provider: self.spec.id.to_string(),
            session_id,
            transport,
            incoming: Arc::new(Mutex::new(Some(incoming))),
            cancelled: AtomicBool::new(false),
            interrupt_epoch: crate::common::InterruptEpoch::new(),
            cancel_notified: AtomicBool::new(false),
            closed: Arc::new(AtomicBool::new(false)),
            supports_close: learned.close,
            supports_fork: learned.fork,
            config_options: Mutex::new(config_options),
            catalog_cache: self.catalog_cache.clone(),
            learned_capabilities: self.learned_capabilities.clone(),
            synthetic_model: self
                .spec
                .models
                .is_empty()
                .then(|| acp_synthetic_model(&self.spec.id)),
            default_model,
            capabilities: acp_capabilities(
                learned.load_session,
                Some(learned.fork),
                Some(learned.mcp_http),
                false,
            ),
            capabilities_dynamic_modes: acp_capabilities(
                learned.load_session,
                Some(learned.fork),
                Some(learned.mcp_http),
                true,
            ),
            dynamic_modes: AtomicBool::new(dynamic_modes),
            pending_permissions: Arc::new(Mutex::new(Vec::new())),
            cancel_grace: std::time::Duration::from_secs(5),
            server_requests: crate::common::PendingPermissions::new(),
            turn_counter: AtomicU64::new(0),
        });
        session.refresh_catalog_cache();
        session
    }
}

impl AcpClient {
    async fn create_inner(&self, config: &AgentSessionConfig) -> Result<Arc<AcpSession>> {
        self.validate_provider_options(config.provider_options.as_ref())?;
        self.validate_system_prompt(config.system_prompt.as_deref())?;
        self.validate_mcp_servers(config.mcp_servers.as_ref())?;
        self.validate_thinking_option(
            config.thinking_option_id.as_deref(),
            config.model.as_deref(),
            Some(&crate::common::models_catalog(&self.spec.models)),
        )?;
        self.validate_cached_mode(config.mode_id.as_deref())?;
        let (transport, mut incoming, learned) = self.spawn_initialized(config).await?;
        // Authoritative transport check against this
        // spawn's `mcpCapabilities`, before the servers
        // ride `session/new` to an agent that never
        // advertised connecting to them.
        if let Err(e) = validate_mcp_transports(
            &self.spec.id,
            config.mcp_servers.as_ref(),
            learned.mcp_http,
            learned.mcp_sse,
        ) {
            transport.kill_child();
            return Err(e);
        }
        let new_session = crate::jsonrpc::drain_while(
            &mut incoming,
            transport.request_timeout(
                "session/new",
                json!({
                    "cwd": config.cwd,
                    "mcpServers": config
                        .mcp_servers
                        .as_ref()
                        .map(agents_core::provider::mcp_servers_acp)
                        .unwrap_or_else(|| json!([])),
                }),
                crate::SETUP_RPC_TIMEOUT,
            ),
        )
        .await;
        let new_session = match new_session {
            Ok(v) => v,
            Err(e) => {
                transport.kill_child();
                return Err(e);
            }
        };
        // Byte cap beside the presence check: the id is
        // retained for the session's life, persisted, and
        // echoed in every session/* request — an over-cap id
        // refuses creation (child killed, value never stored
        // or echoed), like MSP session/start.
        let session_id = match crate::common::capped_provider_id(
            new_session.get("sessionId"),
            &self.spec.id,
            "ACP session/new sessionId",
        ) {
            Ok(Some(id)) => id.to_string(),
            Ok(None) => {
                transport.kill_child();
                return Err(AgentsError::provider(
                    &*self.spec.id,
                    "ACP session/new gave no sessionId",
                ));
            }
            Err(e) => {
                transport.kill_child();
                return Err(e);
            }
        };
        let session = self.build_session(
            session_id,
            transport,
            incoming,
            learned,
            parse_config_options(&new_session),
            true,
        );
        // Requested model/mode/thinking apply through set_config_option; a
        // rejection fails session creation instead of silently
        // running on the agent's defaults.
        if let Err(e) = session.apply_config(config).await {
            session.transport.kill_child();
            return Err(e);
        }
        Ok(session)
    }
}

#[async_trait]
impl AgentClient for AcpClient {
    fn provider(&self) -> &str {
        &self.spec.id
    }

    fn capabilities(&self) -> &AgentCapabilityFlags {
        &self.capabilities
    }

    fn capabilities_snapshot(&self) -> AgentCapabilityFlags {
        self.learned_capabilities
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| self.capabilities.clone())
    }

    fn validate_mcp_servers(
        &self,
        servers: Option<&HashMap<String, agents_core::provider::McpServerConfig>>,
    ) -> Result<()> {
        // ACP mcpServers carries stdio/http/sse + headers,
        // but has no alwaysLoad field: reject, never drop.
        agents_core::provider::validate_mcp_servers_for_format(
            &self.spec.id,
            agents_core::provider::McpServerFormat::Acp,
            servers,
        )?;
        // http/sse additionally need the agent's
        // `mcpCapabilities` advertisement, learned at
        // `initialize`: unknown pre-spawn passes through
        // (create/resume re-check against the fresh spawn
        // before `session/new`/`session/load`), a learned
        // unadvertised transport rejects here, before any
        // record is persisted or process spawned.
        if let Some((mcp_http, mcp_sse)) = *self.learned_mcp_transports.lock().unwrap() {
            validate_mcp_transports(&self.spec.id, servers, mcp_http, mcp_sse)?;
        }
        Ok(())
    }

    async fn create_session(&self, config: &AgentSessionConfig) -> Result<Arc<dyn AgentSession>> {
        Ok(self.create_inner(config).await?)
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
        self.validate_cached_mode(overrides.mode_id.as_deref())?;
        // ACP `session/load` replays the previous session as
        // `session/update` notifications before responding; the
        // drain below discards that replay (the owned timeline
        // already holds the history) instead of letting it fill
        // the bounded channel and strand the load response, or
        // leak into the first turn as fresh text. Only a typed
        // stale handle (empty id, no `loadSession`, session
        // gone) falls back to a fresh session in
        // ensure_session; auth/config/transport errors
        // propagate instead of being masked by a fresh start.
        let session_id = crate::common::resume_handle_id(&self.spec.id, None, "ACP", handle, true)?;
        let (transport, mut incoming, learned) = self.spawn_initialized(overrides).await?;
        // Transport check before the stale-handle check:
        // an unadvertised http/sse server is an invalid
        // config that must propagate, not a stale handle
        // the core would mask with a fresh session (which
        // would then fail the same check anyway).
        if let Err(e) = validate_mcp_transports(
            &self.spec.id,
            overrides.mcp_servers.as_ref(),
            learned.mcp_http,
            learned.mcp_sse,
        ) {
            transport.kill_child();
            return Err(e);
        }
        if !learned.load_session {
            transport.kill_child();
            return Err(AgentsError::stale_session_handle(
                &*self.spec.id,
                "ACP agent does not advertise loadSession; cannot resume",
            ));
        }
        let loaded = crate::jsonrpc::drain_while(
            &mut incoming,
            transport.request_raw_timeout(
                "session/load",
                json!({
                    "sessionId": session_id,
                    "cwd": overrides.cwd,
                    "mcpServers": overrides
                        .mcp_servers
                        .as_ref()
                        .map(agents_core::provider::mcp_servers_acp)
                        .unwrap_or_else(|| json!([])),
                }),
                crate::SETUP_RPC_TIMEOUT,
            ),
        )
        .await
        .map_err(|e| {
            transport.kill_child();
            crate::common::resume_rpc_error(&self.spec.id, &e)
        })?;
        let session = self.build_session(
            session_id,
            transport,
            incoming,
            learned,
            parse_config_options(&loaded),
            false,
        );
        if let Err(e) = session.apply_config(overrides).await {
            session.transport.kill_child();
            return Err(e);
        }
        Ok(session)
    }

    async fn fetch_catalog(&self) -> Result<ProviderCatalog> {
        // Configured models replace runtime-discovered ones
        // (docs/custom-providers.md); modes still come from the
        // last session's advertised options when known.
        // Before any session advertises them the modes are
        // unknown: publish none (`modes: []`, no default)
        // with `incomplete: true` — a synthetic `default`
        // mode would block the agent's real modes at core
        // catalog validation and claim a complete catalog
        // (`incomplete: false`) the agent never confirmed.
        // An empty mode list is the core's pass-through: the
        // requested mode reaches this driver, which validates
        // it against the advertised values after spawn.
        if !self.spec.models.is_empty() {
            let cached = self.catalog_cache.lock().unwrap().clone();
            let (modes, default_mode_id, incomplete) = match cached {
                Some(catalog) if !catalog.modes.is_empty() => (
                    catalog.modes,
                    catalog.default_mode_id,
                    // Explicit `models` + known modes is
                    // complete; an `additionalModels`-only
                    // list never is, however many modes the
                    // agent advertises.
                    !self.spec.models_configured,
                ),
                _ => (Vec::new(), None, true),
            };
            return Ok(ProviderCatalog {
                models: self.spec.models.clone(),
                modes,
                default_mode_id,
                incomplete: Some(incomplete),
            });
        }
        // Real model/mode options once a session has advertised them;
        // the synthetic single-model catalog before that (fetch has no
        // cwd/config to spawn a probe session with).
        if let Some(catalog) = self.catalog_cache.lock().unwrap().clone() {
            return Ok(catalog);
        }
        Ok(ProviderCatalog {
            models: vec![AgentModelDefinition {
                provider: self.spec.id.to_string(),
                id: acp_synthetic_model(&self.spec.id),
                aliases: None,
                is_selectable: Some(true),
                label: self.spec.label.to_string(),
                description: Some(
                    "Synthetic entry: selecting it keeps the agent's own default \
                     model; it is never sent to the agent."
                        .to_string(),
                ),
                is_default: Some(true),
                context_window_max_tokens: None,
                thinking_options: None,
                default_thinking_option_id: None,
                legacy: None,
            }],
            // No synthetic mode either (see above): modes
            // are unknown until a session advertises them.
            modes: Vec::new(),
            default_mode_id: None,
            incomplete: Some(true),
        })
    }

    async fn is_available(&self) -> bool {
        crate::common::resolve_binary(&self.binary_path, &self.spec.binary).is_some()
    }
}

/// Synthetic catalog model id for an ACP provider with no
/// configured models (`<id>-default`): selectable in
/// listings (it means "the agent's own default"), but never
/// sent to the agent — `apply_config`/`set_model` normalize
/// it to a clear (return to the default model), which the
/// agent would otherwise reject as an unknown model value.
/// With configured models the catalog is those models and
/// this id is not synthetic.
fn acp_synthetic_model(provider: &str) -> String {
    format!("{provider}-default")
}

/// One ACP session.
pub struct AcpSession {
    provider: String,
    session_id: String,
    transport: Arc<AcpTransport>,
    incoming: Arc<Mutex<Option<crate::transport_channel::ByteBoundedReceiver<JsonRpcIncoming>>>>,
    cancelled: AtomicBool,
    interrupt_epoch: crate::common::InterruptEpoch,
    cancel_notified: AtomicBool,
    closed: Arc<AtomicBool>,
    supports_close: bool,
    supports_fork: bool,
    config_options: Mutex<Vec<AcpConfigOption>>,
    catalog_cache: Arc<Mutex<Option<ProviderCatalog>>>,
    /// Client's learned-flags cache, so a mid-session
    /// mode-select change keeps `capabilities_snapshot`
    /// (provider.list) in step with this session.
    learned_capabilities: Arc<Mutex<Option<AgentCapabilityFlags>>>,
    /// Synthetic catalog model id to normalize away, when
    /// no models are configured (see `acp_synthetic_model`).
    synthetic_model: Option<String>,
    /// Effective model a clear (`set_model(None)` / the
    /// synthetic id / no model in session config) returns
    /// to: the configured catalog default, else the agent's
    /// own default learned on `session/new`. `None` when
    /// neither is known (no model select advertised, or a
    /// resume before any fresh session taught it) — a live
    /// clear then refuses instead of stamping `None` while
    /// the agent keeps its current model.
    default_model: Option<String>,
    /// Capability flags with `supports_dynamic_modes:
    /// false`; `capabilities_dynamic_modes` is the same
    /// flags with it `true`. `capabilities()` returns
    /// whichever `dynamic_modes` selects, so a
    /// `config_option_update` that adds/removes the mode
    /// select is reflected without interior mutation of a
    /// borrowed flags value.
    capabilities: AgentCapabilityFlags,
    capabilities_dynamic_modes: AgentCapabilityFlags,
    dynamic_modes: AtomicBool,
    pending_permissions: Arc<Mutex<Vec<AgentPermissionRequest>>>,
    /// Grace for `session/cancel` to resolve the prompt before
    /// the child is killed (never reused with a live turn).
    cancel_grace: std::time::Duration,
    /// Permission request id (stringified JSON-RPC id) -> the raw id
    /// value to answer plus the options the agent offered.
    server_requests: crate::common::PendingPermissions<(Value, Vec<PermissionOption>)>,
    turn_counter: AtomicU64,
}

impl AcpSession {
    /// Adopt a newly advertised `configOptions` list
    /// (`session/set_config_option` response or
    /// `config_option_update`): the mode select's presence
    /// is the dynamic-modes truth, and the catalog cache
    /// follows the same list.
    fn adopt_config_options(&self, options: Vec<AcpConfigOption>) {
        let dynamic_modes = advertises_mode_select(&options);
        self.dynamic_modes.store(dynamic_modes, Ordering::SeqCst);
        if let Some(caps) = self.learned_capabilities.lock().unwrap().as_mut() {
            caps.supports_dynamic_modes = dynamic_modes;
        }
        *self.config_options.lock().unwrap() = options;
        self.refresh_catalog_cache();
    }

    fn refresh_catalog_cache(&self) {
        if let Some(mut catalog) =
            catalog_from_options(&self.provider, &self.config_options.lock().unwrap())
        {
            // `catalog_from_options` flags the current model
            // as default (all it can see); once the real
            // default is known (configured, or learned on
            // `session/new`), the catalog must keep flagging
            // that one after a live model change.
            if let Some(default) = &self.default_model {
                for model in &mut catalog.models {
                    model.is_default = Some(&model.id == default);
                }
            }
            *self.catalog_cache.lock().unwrap() = Some(catalog);
        }
    }

    /// Control-plane request while idle: drain and discard queued
    /// incoming so an idle flood filling the bounded channel
    /// cannot strand the response behind it in the stdout pipe.
    /// During a turn the receiver is held by `run` (which drains
    /// it), so the request goes direct. Bounded: a silent agent
    /// must not hang `close` before the child is killed, and the
    /// deadline removes the pending waiter.
    async fn request_draining(&self, method: &str, params: Value) -> Result<Value> {
        // Restore-posture guard: aborting the idle request
        // returns the receiver instead of wedging the session.
        let mut incoming = crate::common::ReceiverGuard::take_restore(&self.incoming);
        let result = match incoming.as_mut() {
            Some(rx) => {
                crate::jsonrpc::drain_while(
                    rx,
                    self.transport.request_timeout(
                        method,
                        params,
                        std::time::Duration::from_secs(30),
                    ),
                )
                .await
            }
            None => {
                self.transport
                    .request_timeout(method, params, std::time::Duration::from_secs(30))
                    .await
            }
        };
        if let Some(incoming) = incoming.as_mut() {
            incoming.restore();
        }
        result
    }

    fn current_value(&self, kind: &str) -> Option<String> {
        let options = self.config_options.lock().unwrap();
        let option = if kind == "thought_level" {
            find_thought_option(&options)
        } else {
            find_option(&options, kind)
        };
        option.and_then(|o| o.current.clone())
    }

    /// `session/set_config_option {sessionId, configId, value}`
    /// for the model/mode/thought_level select, mirroring the
    /// thinking hardening for every kind: the agent must
    /// advertise the select (never send blind to a configId
    /// it never offered), the value must be one of the
    /// declared values when it declares any, and the
    /// response must report the requested value as current.
    /// An empty response, a response without the select, or
    /// a different current value is an explicit failure —
    /// the requested value is never tracked locally as if
    /// the agent had applied it, so runtime info only ever
    /// stamps what the agent reported.
    async fn set_config_option(&self, kind: &str, value: &str) -> Result<()> {
        if value.trim().is_empty() {
            let field = match kind {
                "mode" => "modeId",
                "thought_level" => "thinkingOptionId",
                _ => "modelId",
            };
            return Err(AgentsError::InvalidConfig(format!(
                "{field} must not be empty"
            )));
        }
        // Borrowed membership: check the declared values
        // in place under the lock instead of cloning every
        // advertised value; only the config id (needed for
        // the request) and, on refusal, the bounded
        // known-values echo leave the lock.
        let (config_id, refusal) = {
            let options = self.config_options.lock().unwrap();
            let option = if kind == "thought_level" {
                find_thought_option(&options)
            } else {
                find_option(&options, kind)
            };
            match option {
                Some(option) => {
                    let known = (!option.values.is_empty()
                        && !option
                            .values
                            .iter()
                            .any(|(declared, _, _)| declared == value))
                    .then(|| {
                        bound_known_values(
                            option.values.iter().map(|(value, _, _)| value.as_str()),
                            option.values.len(),
                        )
                    });
                    (option.id.clone(), known)
                }
                None => {
                    return Err(AgentsError::InvalidConfig(match kind {
                        "mode" => format!(
                            "modeId '{}' is not supported by provider '{}' \
                             (the ACP agent does not advertise a mode config \
                             option): remove modeId or choose a provider \
                             that supports it (docs/providers.md capability matrix)",
                            bound_echo_key(value),
                            self.provider
                        ),
                        "thought_level" => format!(
                            "thinkingOptionId '{}' is not supported by provider '{}' \
                             (the ACP agent does not advertise a thought_level config \
                             option): remove thinkingOptionId or choose a provider \
                             that supports it (docs/providers.md capability matrix)",
                            bound_echo_key(value),
                            self.provider
                        ),
                        _ => format!(
                            "model '{}' is not supported by provider '{}' \
                             (the ACP agent does not advertise a model config \
                             option): remove model or choose a provider \
                             that supports it (docs/providers.md capability matrix)",
                            bound_echo_key(value),
                            self.provider
                        ),
                    }))
                }
            }
        };
        if let Some(known) = refusal {
            return Err(AgentsError::InvalidConfig(match kind {
                "mode" => format!(
                    "unknown mode '{}' for provider '{}' (known: {})",
                    bound_echo_key(value),
                    self.provider,
                    known
                ),
                "thought_level" => format!(
                    "unknown thinkingOptionId '{}' for provider '{}' \
                     (advertised thought_level values: {})",
                    bound_echo_key(value),
                    self.provider,
                    known
                ),
                _ => format!(
                    "unknown model '{}' for provider '{}' (known: {})",
                    bound_echo_key(value),
                    self.provider,
                    known
                ),
            }));
        }
        let result = self
            .request_draining(
                "session/set_config_option",
                json!({
                    "sessionId": self.session_id,
                    "configId": config_id,
                    "value": value,
                }),
            )
            .await?;
        let options = parse_config_options(&result);
        let reported = if kind == "thought_level" {
            find_thought_option(&options)
        } else {
            find_option(&options, kind)
        }
        .and_then(|option| option.current.clone());
        if !options.is_empty() {
            // The response list is the agent's reported truth
            // even when it did not apply the request: adopt
            // it so runtime info stamps the actual current
            // value, then fail below.
            self.adopt_config_options(options);
        }
        if reported.as_deref() != Some(value) {
            return Err(AgentsError::provider(
                &self.provider,
                format!(
                    "ACP agent did not apply {kind} '{}' via \
                     session/set_config_option (reported current: {}); \
                     the selection was not stamped",
                    bound_echo_key(value),
                    bound_echo_key(reported.as_deref().unwrap_or("none"))
                ),
            ));
        }
        Ok(())
    }

    /// Apply a thinking selection through the advertised
    /// `thought_level` select. No advertised select, or an
    /// id outside its declared values, is an explicit
    /// refusal: the selection must never stamp runtime info
    /// the agent did not apply, and the applied value is
    /// verified against the response current value
    /// (`set_config_option`). `None` clears nothing (ACP
    /// has no clear; the agent keeps its current level).
    async fn apply_thinking_option(&self, thinking: Option<&str>) -> Result<()> {
        let Some(thinking) = thinking.filter(|id| !id.trim().is_empty()) else {
            return Ok(());
        };
        // Borrowed membership, as in `set_config_option`.
        let (advertised, refusal) = {
            let options = self.config_options.lock().unwrap();
            match find_thought_option(&options) {
                Some(option) => {
                    let known = (!option.values.is_empty()
                        && !option.values.iter().any(|(value, _, _)| value == thinking))
                    .then(|| {
                        bound_known_values(
                            option.values.iter().map(|(value, _, _)| value.as_str()),
                            option.values.len(),
                        )
                    });
                    (true, known)
                }
                None => (false, None),
            }
        };
        if !advertised {
            return Err(AgentsError::InvalidConfig(format!(
                "thinkingOptionId '{}' is not supported by provider '{}' \
                 (the ACP agent does not advertise a thought_level config \
                 option): remove thinkingOptionId or choose a provider \
                 that supports it (docs/providers.md capability matrix)",
                bound_echo_key(thinking),
                self.provider
            )));
        }
        if let Some(known) = refusal {
            return Err(AgentsError::InvalidConfig(format!(
                "unknown thinkingOptionId '{}' for provider '{}' \
                 (advertised thought_level values: {})",
                bound_echo_key(thinking),
                self.provider,
                known
            )));
        }
        if self.current_value("thought_level").as_deref() != Some(thinking) {
            self.set_config_option("thought_level", thinking).await?;
        }
        Ok(())
    }

    /// Modes the agent advertised on this session's mode
    /// select (empty when it advertised none: the mode set
    /// is unknown, not a synthetic `default`).
    fn advertised_modes(&self) -> Vec<AgentMode> {
        let options = self.config_options.lock().unwrap();
        find_option(&options, "mode")
            .map(|option| {
                option
                    .values
                    .iter()
                    .map(|(value, label, description)| AgentMode {
                        id: value.clone(),
                        label: label.clone(),
                        description: description.clone(),
                        icon: None,
                        color_tier: None,
                        is_unattended: None,
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Return to the default model (a clear): apply
    /// `default_model` through the verified
    /// `set_config_option` when the agent is not already on
    /// it. With no known default there is no clear shape:
    /// a live clear refuses explicitly (the agent would
    /// keep its current model under a stamped `None`),
    /// while session creation/resume with no model simply
    /// leaves the agent's/resumed current model in place
    /// and runtime info reports it truthfully — a fresh
    /// session's current is the agent default by
    /// construction, and a resume cannot distinguish its
    /// default from a previously selected model.
    async fn apply_default_model(&self, live_clear: bool) -> Result<()> {
        match &self.default_model {
            Some(default) => {
                if self.current_value("model").as_deref() != Some(default.as_str()) {
                    self.set_config_option("model", default).await?;
                }
                Ok(())
            }
            None if !live_clear || self.current_value("model").is_none() => Ok(()),
            None => Err(AgentsError::InvalidConfig(format!(
                "model cannot be cleared on a live session of provider '{}' \
                 (the ACP agent's default model is unknown and ACP has no \
                 clear-model shape, so the current model '{}' would keep \
                 running): set an explicit model or start a new session \
                 (docs/providers.md capability matrix)",
                self.provider,
                self.current_value("model").unwrap_or_default()
            ))),
        }
    }

    /// Apply requested model/mode/thinking from session config,
    /// skipping values the agent already reports as current.
    /// No model (or the synthetic default id) applies the
    /// catalog/agent default like the other drivers, so a
    /// clear persisted offline takes effect on resume the
    /// same way a live clear does; an explicit model/mode
    /// the agent does not advertise, or a value outside the
    /// advertised values, fails session creation.
    async fn apply_config(&self, config: &AgentSessionConfig) -> Result<()> {
        match config
            .model
            .as_deref()
            .filter(|model| self.synthetic_model.as_deref() != Some(model))
        {
            Some(model) => {
                if self.current_value("model").as_deref() != Some(model) || model.trim().is_empty()
                {
                    self.set_config_option("model", model).await?;
                }
            }
            None => self.apply_default_model(false).await?,
        }
        if let Some(mode) = config.mode_id.as_deref() {
            if self.current_value("mode").as_deref() != Some(mode) || mode.trim().is_empty() {
                self.set_config_option("mode", mode).await?;
            }
        }
        self.apply_thinking_option(config.thinking_option_id.as_deref())
            .await
    }

    /// Send `session/cancel` as a notification, once per turn.
    /// Detached: awaiting the stdin lock inline (behind a large
    /// prompt write, child flooding stdout) self-deadlocks the
    /// turn loop that must drain incoming.
    fn notify_cancel_once(&self) {
        if !self.cancel_notified.swap(true, Ordering::SeqCst) {
            self.transport
                .notify_detached("session/cancel", json!({ "sessionId": self.session_id }));
        }
    }
}

impl AcpSession {
    /// Handle one incoming server message: accumulate assistant text into
    /// `final_text` and map updates / permission requests to stream events.
    async fn handle_incoming(
        &self,
        msg: JsonRpcIncoming,
        turn_id: &str,
        events: &AgentEventSink,
        final_text: &mut String,
    ) {
        match msg {
            JsonRpcIncoming::Notification { method, params, .. } => {
                if method == "session/update" {
                    if let Some(update) = params.get("update") {
                        if update.get("sessionUpdate").and_then(|v| v.as_str())
                            == Some("config_option_update")
                        {
                            let options = parse_config_options(update);
                            if !options.is_empty() {
                                self.adopt_config_options(options);
                            }
                        }
                        // Accumulate assistant text for the run result.
                        if update.get("sessionUpdate").and_then(|v| v.as_str())
                            == Some("agent_message_chunk")
                        {
                            if let Some(text) = update
                                .get("content")
                                .and_then(|c| c.get("text"))
                                .and_then(|t| t.as_str())
                            {
                                agents_core::push_bounded_final_text(final_text, text);
                            }
                        }
                        self.map_update_to_event(update, turn_id, events);
                    }
                }
            }
            JsonRpcIncoming::Request {
                id, method, params, ..
            } => {
                if method == "session/request_permission" {
                    // The request id is the JSON-RPC id; ACP params
                    // carry sessionId/toolCall/options, no requestId.
                    // Byte cap before any clone: an over-cap (or
                    // composite) id answered `cancelled` at once
                    // instead of being retained x64 in the pending
                    // list + answer-target map and published —
                    // the count cap alone pinned frame-sized ids.
                    // The cancelled answer still echoes the raw
                    // id once, as JSON-RPC matching requires; it
                    // is never stored or surfaced.
                    if !crate::common::rpc_request_id_within_cap(&id) {
                        self.transport
                            .respond_detached(id, json!({ "outcome": { "outcome": "cancelled" } }));
                        return;
                    }
                    let request_id = match &id {
                        Value::String(s) => s.clone(),
                        other => other.to_string(),
                    };
                    let name = crate::common::bound_permission_field(
                        params
                            .get("toolCall")
                            .and_then(|t| t.get("title"))
                            .and_then(|v| v.as_str())
                            .unwrap_or("tool"),
                    );
                    let request = AgentPermissionRequest {
                        id: request_id.clone(),
                        provider: self.provider.clone(),
                        name,
                        kind: "tool".into(),
                        title: None,
                        description: None,
                        input: None,
                        detail: None,
                    };
                    // Pending cap: past MAX_PENDING_PERMISSIONS
                    // (or a duplicate id, which would overwrite
                    // the stored answer target and strand the
                    // first request) the request is answered
                    // `cancelled` at once instead of being stored
                    // and surfaced — the agent gets a deny-shaped
                    // answer and the pending list stays bounded.
                    let admitted = {
                        let mut pending = self.pending_permissions.lock().unwrap();
                        if pending.len() >= agents_core::MAX_PENDING_PERMISSIONS
                            || pending.iter().any(|r| r.id == request_id)
                        {
                            false
                        } else {
                            pending.push(request.clone());
                            true
                        }
                    };
                    if admitted {
                        self.server_requests
                            .insert(request_id, (id, parse_permission_options(&params)));
                        let _ = events.send(AgentStreamEvent::PermissionRequested {
                            provider: self.provider.clone(),
                            request,
                            turn_id: Some(turn_id.to_string()),
                        });
                    } else {
                        self.transport
                            .respond_detached(id, json!({ "outcome": { "outcome": "cancelled" } }));
                    }
                } else {
                    // Unknown server request: answer -32601
                    // instead of dropping it — the agent blocks
                    // awaiting a response that never comes.
                    self.transport.respond_error_detached(
                        id,
                        -32601,
                        "method not supported by agents-core",
                    );
                }
            }
        }
    }

    fn map_update_to_event(&self, update: &Value, turn_id: &str, events: &AgentEventSink) {
        let kind = update.get("sessionUpdate").and_then(|v| v.as_str());
        match kind {
            Some("agent_message_chunk") => {
                if let Some(text) = update
                    .get("content")
                    .and_then(|c| c.get("text"))
                    .and_then(|t| t.as_str())
                {
                    let _ = events.send(AgentStreamEvent::Timeline {
                        item: agents_core::TimelineItem::new(
                            Some(turn_id.to_string()),
                            agents_core::TimelineKind::AssistantMessage {
                                message_id: format!("{turn_id}-msg"),
                                text: text.to_string(),
                            },
                        ),
                        provider: self.provider.clone(),
                        turn_id: Some(turn_id.to_string()),
                        timestamp: None,
                        turn_metrics: None,
                    });
                }
            }
            Some("agent_thought_chunk") => {
                if let Some(text) = update
                    .get("content")
                    .and_then(|c| c.get("text"))
                    .and_then(|t| t.as_str())
                {
                    let _ = events.send(AgentStreamEvent::Timeline {
                        item: agents_core::TimelineItem::new(
                            Some(turn_id.to_string()),
                            agents_core::TimelineKind::Reasoning {
                                text: text.to_string(),
                            },
                        ),
                        provider: self.provider.clone(),
                        turn_id: Some(turn_id.to_string()),
                        timestamp: None,
                        turn_metrics: None,
                    });
                }
            }
            Some("tool_call") | Some("tool_call_update") => {
                let call_id = update
                    .get("toolCallId")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let name = update
                    .get("title")
                    .and_then(|v| v.as_str())
                    .unwrap_or("tool")
                    .to_string();
                let status = update
                    .get("status")
                    .and_then(|v| v.as_str())
                    .map(str::to_string);
                let _ = events.send(AgentStreamEvent::Timeline {
                    item: agents_core::TimelineItem::new(
                        Some(turn_id.to_string()),
                        agents_core::TimelineKind::ToolCall {
                            call_id,
                            name,
                            input: update.get("rawInput").cloned(),
                            status,
                            error: None,
                        },
                    ),
                    provider: self.provider.clone(),
                    turn_id: Some(turn_id.to_string()),
                    timestamp: None,
                    turn_metrics: None,
                });
            }
            _ => {}
        }
    }
}

#[async_trait]
impl AgentSession for AcpSession {
    fn provider(&self) -> &str {
        &self.provider
    }

    fn id(&self) -> Option<String> {
        Some(self.session_id.clone())
    }

    fn capabilities(&self) -> &AgentCapabilityFlags {
        if self.dynamic_modes.load(Ordering::SeqCst) {
            &self.capabilities_dynamic_modes
        } else {
            &self.capabilities
        }
    }

    async fn run(&self, prompt: &str, events: &AgentEventSink) -> Result<AgentRunResult> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(AgentsError::provider(&self.provider, "session is closed"));
        }
        // Claim the turn slot (the incoming receiver) before
        // resetting shared flags: a concurrent run must not
        // clear `cancelled` under the turn in flight.
        // Abandon-posture guard: aborting the turn future
        // marks the session dead (closed + child killed +
        // pending cleared/answered cancelled) instead of
        // dropping the receiver and wedging the slot empty.
        let interrupt_epoch = self.interrupt_epoch.capture();
        let abandon_transport = self.transport.clone();
        let abandon_pending = self.pending_permissions.clone();
        let abandon_requests = self.server_requests.clone();
        let abandon_closed = self.closed.clone();
        let mut incoming = crate::common::ReceiverGuard::take_abandon(&self.incoming, move || {
            abandon_closed.store(true, Ordering::SeqCst);
            abandon_pending
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clear();
            for (_, (id, _)) in abandon_requests.drain() {
                abandon_transport
                    .respond_detached(id, json!({ "outcome": { "outcome": "cancelled" } }));
            }
            abandon_transport.kill_child();
        })
        .ok_or_else(|| {
            AgentsError::provider(&self.provider, "ACP session already has a running turn")
        })?;
        self.cancelled.store(false, Ordering::SeqCst);
        self.cancel_notified.store(false, Ordering::SeqCst);
        let turn_no = self.turn_counter.fetch_add(1, Ordering::SeqCst) + 1;
        let turn_id = crate::unique_turn_id("acp", turn_no);
        let _ = events.send(AgentStreamEvent::TurnStarted {
            provider: self.provider.clone(),
            turn_id: Some(turn_id.clone()),
        });
        // Interrupt landed after the claim, before the
        // prompt dispatch: settle canceled without sending
        // session/prompt. (ACP has no setup await in `run`;
        // the check still closes the concurrent-interrupt
        // window the `cancelled` reset above would swallow.)
        if self.interrupt_epoch.changed_since(interrupt_epoch) {
            incoming.restore();
            self.pending_permissions.lock().unwrap().clear();
            for (_, (id, _)) in self.server_requests.drain() {
                self.transport
                    .respond_detached(id, json!({ "outcome": { "outcome": "cancelled" } }));
            }
            let _ = events.send(AgentStreamEvent::TurnCanceled {
                provider: self.provider.clone(),
                reason: "cancelled".into(),
                turn_id: Some(turn_id),
            });
            return Ok(AgentRunResult {
                session_id: self.session_id.clone(),
                final_text: String::new(),
                usage: None,
                timeline_count: 0,
                canceled: true,
                error: None,
                code: None,
            });
        }
        let session_id = self.session_id.clone();
        let prompt_value = json!({
            "sessionId": session_id,
            "prompt": [{ "type": "text", "text": prompt }],
        });
        let response_fut = self.transport.request("session/prompt", prompt_value);
        tokio::pin!(response_fut);
        let mut final_text = String::new();
        let outcome: Option<Result<Value>>;
        let mut cancel_sent_at: Option<std::time::Instant> = None;
        loop {
            tokio::select! {
                incoming_msg = incoming.recv() => {
                    match incoming_msg {
                        Some(msg) => self.handle_incoming(msg, &turn_id, events, &mut final_text).await,
                        None => {
                            outcome = Some(Err(AgentsError::provider(
                                &self.provider,
                                format!(
                                    "ACP process ended mid-turn{}",
                                    self.transport.stderr_suffix()
                                ),
                            )));
                            break;
                        }
                    }
                }
                // Tick so interrupt() is honoured even when the
                // agent sends nothing (silent turn).
                _ = tokio::time::sleep(std::time::Duration::from_millis(100)) => {}
                result = &mut response_fut => {
                    outcome = Some(result);
                    // The response can win the select while updates that
                    // arrived just before it are still queued; drain them
                    // so the run result keeps the assistant text.
                    while let Ok(msg) = incoming.try_recv() {
                        self.handle_incoming(msg, &turn_id, events, &mut final_text)
                            .await;
                    }
                    break;
                }
            }
            if self.cancelled.load(Ordering::SeqCst) {
                // `session/cancel` is a notification; the prompt then
                // resolves with stopReason "cancelled". The grace
                // clock starts BEFORE the notify attempt: a notify
                // stuck behind a large stdin write must not defer
                // the deadline forever.
                let sent = *cancel_sent_at.get_or_insert_with(std::time::Instant::now);
                self.notify_cancel_once();
                if sent.elapsed() > self.cancel_grace {
                    // Grace expired with the prompt still live:
                    // kill the child instead of synthesizing a
                    // canceled outcome and reusing the session —
                    // the late prompt response / stale updates
                    // would pollute the next turn. is_dead evicts
                    // and respawns via session/load.
                    self.transport.kill_child();
                    self.pending_permissions.lock().unwrap().clear();
                    self.server_requests.clear();
                    outcome = Some(Ok(json!({ "stopReason": "cancelled" })));
                    break;
                }
            }
        }
        // Return the receiver so the next turn can listen again.
        incoming.restore();
        // Turn over: stale pending permissions clear (answered
        // cancelled detached) so they cannot veto idle
        // collection or leak into the next turn.
        self.pending_permissions.lock().unwrap().clear();
        for (_, (id, _)) in self.server_requests.drain() {
            self.transport
                .respond_detached(id, json!({ "outcome": { "outcome": "cancelled" } }));
        }
        match outcome.expect("every loop exit sets an outcome") {
            Ok(result) => {
                let stop = result.get("stopReason");
                let usage = usage_from_result(&result);
                let failure = if self.cancelled.load(Ordering::SeqCst) {
                    None
                } else {
                    stop_reason_failure(stop)
                };
                if let Some(message) = failure {
                    let error = AgentsError::provider(&self.provider, message);
                    let _ = events.send(AgentStreamEvent::TurnFailed {
                        provider: self.provider.clone(),
                        error: error.to_string(),
                        code: None,
                        turn_id: Some(turn_id),
                    });
                    Err(error)
                } else if stop.and_then(|v| v.as_str()) == Some("cancelled")
                    || self.cancelled.load(Ordering::SeqCst)
                {
                    let _ = events.send(AgentStreamEvent::TurnCanceled {
                        provider: self.provider.clone(),
                        reason: "cancelled".into(),
                        turn_id: Some(turn_id),
                    });
                    Ok(AgentRunResult {
                        session_id: self.session_id.clone(),
                        final_text,
                        usage,
                        timeline_count: 0,
                        canceled: true,
                        error: None,
                        code: None,
                    })
                } else {
                    let _ = events.send(AgentStreamEvent::TurnCompleted {
                        provider: self.provider.clone(),
                        usage: usage.clone(),
                        turn_id: Some(turn_id),
                        metrics: None,
                    });
                    Ok(AgentRunResult {
                        session_id: self.session_id.clone(),
                        final_text,
                        usage,
                        timeline_count: 0,
                        canceled: false,
                        error: None,
                        code: None,
                    })
                }
            }
            // A prompt error after we asked to cancel is a canceled
            // turn, not a failed one.
            Err(_) if self.cancelled.load(Ordering::SeqCst) => {
                let _ = events.send(AgentStreamEvent::TurnCanceled {
                    provider: self.provider.clone(),
                    reason: "cancelled".into(),
                    turn_id: Some(turn_id),
                });
                Ok(AgentRunResult {
                    session_id: self.session_id.clone(),
                    final_text,
                    usage: None,
                    timeline_count: 0,
                    canceled: true,
                    error: None,
                    code: None,
                })
            }
            Err(e) => {
                let _ = events.send(AgentStreamEvent::TurnFailed {
                    provider: self.provider.clone(),
                    error: e.to_string(),
                    code: None,
                    turn_id: Some(turn_id),
                });
                Err(e)
            }
        }
    }

    async fn steer_active_turn(&self, _prompt: &str, _expected_turn_id: &str) -> Result<bool> {
        Ok(false) // ACP prompt is one-shot per turn in v1
    }

    fn can_steer_active_turn(&self) -> bool {
        false
    }

    async fn interrupt(&self) -> Result<()> {
        self.interrupt_epoch.bump();
        self.cancelled.store(true, Ordering::SeqCst);
        // Answer outstanding permission requests as cancelled, then
        // notify `session/cancel`; the running turn resolves as
        // canceled when the prompt answers (or after the grace
        // window in `run`).
        let pending: Vec<Value> = self
            .server_requests
            .drain()
            .into_iter()
            .map(|(_, (id, _))| id)
            .collect();
        self.pending_permissions.lock().unwrap().clear();
        for id in pending {
            self.transport
                .respond_detached(id, json!({ "outcome": { "outcome": "cancelled" } }));
        }
        self.notify_cancel_once();
        Ok(())
    }

    async fn close(&self) -> Result<()> {
        if self.closed.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        // A turn in flight settles canceled, not as a
        // provider failure from the kill below.
        self.interrupt_epoch.bump();
        self.cancelled.store(true, Ordering::SeqCst);
        // `session/close` when the agent advertised it (OpenCode keeps
        // the saved session for later load); otherwise just kill the
        // child. Either way the child is ours and goes away.
        let mut result = Ok(());
        if self.supports_close {
            result = self
                .request_draining("session/close", json!({ "sessionId": self.session_id }))
                .await
                .map(|_| ());
        }
        self.transport.kill_child();
        result
    }

    async fn get_runtime_info(&self) -> Result<RuntimeInfo> {
        Ok(RuntimeInfo {
            provider: self.provider.clone(),
            session_id: Some(self.session_id.clone()),
            model: self.current_value("model"),
            thinking_option_id: self.current_value("thought_level"),
            // No advertised current mode is unknown (`None`),
            // never a synthetic `default` the agent did not
            // report.
            mode_id: self.current_value("mode"),
            extra: None,
        })
    }

    async fn get_available_modes(&self) -> Result<Vec<AgentMode>> {
        // Advertised modes only; empty means unknown (the
        // core then passes the mode to `set_mode`, which
        // validates against the advertised values).
        Ok(self.advertised_modes())
    }

    async fn get_current_mode(&self) -> Result<Option<String>> {
        Ok(self.current_value("mode"))
    }

    async fn set_mode(&self, mode_id: &str) -> Result<()> {
        if mode_id.trim().is_empty() {
            return Err(AgentsError::InvalidConfig(
                "modeId must not be empty".into(),
            ));
        }
        if self.current_value("mode").as_deref() == Some(mode_id) {
            return Ok(());
        }
        // Advertised + declared-value check and response
        // verification live in `set_config_option`: an
        // unadvertised mode select or an undeclared value
        // refuses instead of sending blind.
        self.set_config_option("mode", mode_id).await
    }

    async fn set_model(&self, model_id: Option<&str>) -> Result<()> {
        // `None` — and the synthetic catalog id, normalized
        // to it — is a clear: return to the default model
        // live, or refuse when no default is known (ACP has
        // no clear-model shape to send). It never stamps
        // `None` while the agent keeps its current model.
        let Some(model_id) = model_id.filter(|id| self.synthetic_model.as_deref() != Some(id))
        else {
            return self.apply_default_model(true).await;
        };
        if self.current_value("model").as_deref() == Some(model_id) && !model_id.trim().is_empty() {
            return Ok(());
        }
        self.set_config_option("model", model_id).await
    }

    async fn set_thinking_option(&self, thinking_option_id: Option<&str>) -> Result<()> {
        self.apply_thinking_option(thinking_option_id).await
    }

    fn get_pending_permissions(&self) -> Vec<AgentPermissionRequest> {
        self.pending_permissions.lock().unwrap().clone()
    }

    /// Idle-collection veto from the signals this session
    /// already tracks (docs/agent-lifecycle.md): the incoming
    /// receiver is taken for the whole foreground turn (and
    /// briefly by idle control-plane requests), and pending
    /// permission/server requests await an answer — either
    /// retains the runtime. This client advertises no
    /// terminal capability, so there are no ACP terminals to
    /// check.
    fn is_dead(&self) -> bool {
        self.closed.load(Ordering::SeqCst) || self.transport.is_closed()
    }

    fn is_turn_active(&self) -> bool {
        // The running turn owns the incoming receiver; a
        // closed session's empty slot is death, not a turn.
        !self.closed.load(Ordering::SeqCst) && self.incoming.lock().unwrap().is_none()
    }

    async fn can_stop_runtime(&self) -> Result<bool> {
        Ok(!self.is_turn_active()
            && self.pending_permissions.lock().unwrap().is_empty()
            && self.server_requests.is_empty())
    }

    async fn respond_to_permission(
        &self,
        request_id: &str,
        response: AgentPermissionResponse,
    ) -> Result<Option<String>> {
        // Validate against the offered options BEFORE removing
        // the pending request: an unknown/opposite-kind
        // `selectedActionId` or an undeliverable deny `message`
        // refuses with the request still answerable (the core
        // publishes nothing on this error).
        // Absent entry refuses not-found before validation:
        // a double-respond loser (or a respond after the
        // turn-end clear) must not ack, and must not consume
        // a successor admitted under the same id meanwhile.
        match self.server_requests.with_entry(request_id, |pending| {
            pending.map(|(_, options)| {
                validate_permission_response(&self.provider, Some(options.as_slice()), &response)
            })
        }) {
            None => {
                return Err(AgentsError::PermissionRequestNotFound(
                    request_id.to_string(),
                ))
            }
            Some(result) => result?,
        }
        // Guard owns the removed entry across the send await:
        // abort/error restores it only in the same generation
        // (no turn-end clear, no successor). No entry means
        // already answered/cleared: refuse instead of acking,
        // so the core publishes no resolved event for a
        // response never delivered (double-respond loser).
        let mut guard = self
            .server_requests
            .take_for_respond(request_id)
            .ok_or_else(|| AgentsError::PermissionRequestNotFound(request_id.to_string()))?;
        let (id, options) = guard.entry();
        // ACP outcome: `selected` + the offered optionId that
        // matches approve/deny, or `cancelled` when none fits.
        let (approve, selected, _) = crate::common::permission_response_fields(&response);
        let outcome = match choose_permission_option(options, approve, selected) {
            Some(option_id) => {
                json!({ "outcome": { "outcome": "selected", "optionId": option_id } })
            }
            None => json!({ "outcome": { "outcome": "cancelled" } }),
        };
        self.transport.respond(id, outcome).await?;
        guard.disarm();
        self.pending_permissions
            .lock()
            .unwrap()
            .retain(|r| r.id != request_id);
        Ok(None)
    }

    fn describe_persistence(&self) -> Option<PersistenceHandle> {
        Some(crate::common::persistence_handle(
            self.provider.clone(),
            self.session_id.clone(),
        ))
    }

    async fn fork_current(&self) -> Result<PersistenceHandle> {
        if !self.supports_fork {
            return Err(AgentsError::ForkUnsupported {
                provider: self.provider.clone(),
            });
        }
        // `session/fork` clones at the current position; the new
        // session is resumed via `session/load` in its own process.
        let forked = self
            .request_draining("session/fork", json!({ "sessionId": self.session_id }))
            .await?;
        let session_id = crate::common::capped_provider_id(
            forked.get("sessionId"),
            &self.provider,
            "ACP session/fork sessionId",
        )?
        .ok_or_else(|| AgentsError::provider(&self.provider, "ACP session/fork gave no sessionId"))?
        .to_string();
        Ok(crate::common::persistence_handle(
            self.provider.clone(),
            session_id,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mcp_transport_error_bounds_server_name() {
        use agents_core::provider::McpServerConfig;
        let http = || McpServerConfig::Http {
            url: "https://example.invalid/mcp".into(),
            headers: None,
            always_load: None,
        };
        // Below the cap the key renders exactly as before.
        let servers = HashMap::from([("docs".to_string(), http())]);
        let err = validate_mcp_transports("mock-acp", Some(&servers), false, false)
            .unwrap_err()
            .to_string();
        assert!(err.contains(r#"mcpServers["docs"].type"#), "{err}");
        // A hostile server name is bounded in the echo.
        let servers = HashMap::from([("n".repeat(4096), http())]);
        let err = validate_mcp_transports("mock-acp", Some(&servers), false, false)
            .unwrap_err()
            .to_string();
        assert!(err.contains("[truncated, 4096 bytes total]"), "{err}");
        assert!(err.len() < 768, "{} bytes: {err}", err.len());
    }

    /// Known-values / offered-options echo bound: 512 long
    /// advertised values (and 512 offered permission
    /// options) collapse to the capped list plus `and N
    /// more`; small lists keep the exact historical text.
    #[test]
    fn known_values_and_permission_options_bound_512() {
        let values: Vec<String> = (0..512)
            .map(|i| format!("value-{i}-{}", "x".repeat(200)))
            .collect();
        let echoed = bound_known_values(values.iter().map(String::as_str), values.len());
        assert!(echoed.ends_with("and 496 more"), "{echoed}");
        assert!(!echoed.contains("value-511"), "{echoed}");
        assert!(echoed.len() < 4096, "echo bounded: {} bytes", echoed.len());
        assert_eq!(
            bound_known_values(["build", "plan"].into_iter(), 2),
            "build, plan"
        );

        let options: Vec<PermissionOption> = (0..512)
            .map(|i| PermissionOption {
                option_id: format!("opt-{i}-{}", "y".repeat(200)),
                kind: "allow_once".into(),
                name: "Allow".into(),
            })
            .collect();
        let response = AgentPermissionResponse::Allow {
            selected_action_id: Some("nope".into()),
            updated_input: None,
        };
        let err = validate_permission_response("acp", Some(&options), &response)
            .unwrap_err()
            .to_string();
        assert!(err.contains("and 496 more"), "{err}");
        assert!(!err.contains("opt-511"), "{err}");
        assert!(err.len() < 4096, "echo bounded: {} bytes", err.len());
        let small = vec![
            PermissionOption {
                option_id: "allow".into(),
                kind: "allow_once".into(),
                name: "Allow".into(),
            },
            PermissionOption {
                option_id: "deny".into(),
                kind: "reject_once".into(),
                name: "Deny".into(),
            },
        ];
        let err = validate_permission_response("acp", Some(&small), &response)
            .unwrap_err()
            .to_string();
        assert_eq!(
            err,
            "invalid agent config: unknown selectedActionId 'nope' for provider 'acp' permission response (offered: allow, deny); the request is still pending"
        );
    }

    #[test]
    fn discovered_modes_publish_unknown_is_unattended() {
        // ACP advertises id/label only: even a mode named
        // like an unattended one publishes absent, not a
        // guessed attended `false` (or invented `true`).
        let options = parse_config_options(&serde_json::json!({"configOptions": [
            {"id": "mode", "category": "mode", "currentValue": "build", "options": [
                {"value": "build", "name": "Build"},
                {"value": "full-access", "name": "Full access"},
            ]},
        ]}));
        let catalog = catalog_from_options("cursor", &options).unwrap();
        let modes: Vec<(&str, Option<bool>)> = catalog
            .modes
            .iter()
            .map(|m| (m.id.as_str(), m.is_unattended))
            .collect();
        assert_eq!(modes, vec![("build", None), ("full-access", None)]);
        assert_eq!(catalog.default_mode_id.as_deref(), Some("build"));
    }

    #[test]
    fn advertised_modes_without_current_have_no_default_mode() {
        // A mode select with no reported `currentValue` does
        // not make its first entry the default: the agent
        // never said which mode it starts in.
        let options = parse_config_options(&serde_json::json!({"configOptions": [
            {"id": "model", "category": "model", "currentValue": "m1", "options": [
                {"value": "m1", "name": "M1"},
            ]},
            {"id": "mode", "category": "mode", "options": [
                {"value": "build", "name": "Build"},
                {"value": "plan", "name": "Plan"},
            ]},
        ]}));
        let catalog = catalog_from_options("cursor", &options).unwrap();
        assert_eq!(catalog.modes.len(), 2);
        assert_eq!(catalog.default_mode_id, None);
    }

    #[tokio::test]
    async fn additional_only_models_stay_incomplete_after_modes_known() {
        // `additionalModels`-only over the empty built-in
        // base is a non-empty model list that is still not
        // the agent's complete catalog: once a session
        // advertises modes it stays `incomplete: true`.
        // Explicit `models` with the same known modes is
        // complete.
        for (models_configured, incomplete) in [(false, true), (true, false)] {
            let client = AcpClient::new(AcpSpec {
                id: std::borrow::Cow::Borrowed("mock-acp"),
                label: std::borrow::Cow::Borrowed("Mock ACP"),
                binary: std::borrow::Cow::Borrowed("mock-acp"),
                args: vec![],
                env: HashMap::new(),
                extra_args: Vec::new(),
                models: vec![crate::common::model("mock-acp", "extra-1", "Extra 1")],
                models_configured,
            });
            *client.catalog_cache.lock().unwrap() = Some(ProviderCatalog {
                models: Vec::new(),
                modes: vec![AgentMode {
                    id: "build".into(),
                    label: "Build".into(),
                    description: None,
                    icon: None,
                    color_tier: None,
                    is_unattended: None,
                }],
                default_mode_id: Some("build".into()),
                incomplete: Some(false),
            });
            let catalog = client.fetch_catalog().await.unwrap();
            assert_eq!(catalog.models[0].id, "extra-1");
            assert_eq!(catalog.modes[0].id, "build");
            assert_eq!(catalog.default_mode_id.as_deref(), Some("build"));
            assert_eq!(
                catalog.incomplete,
                Some(incomplete),
                "models_configured={models_configured}"
            );
        }
    }

    #[test]
    fn config_and_permission_parse_caps() {
        let values: Vec<Value> = (0..5000)
            .map(|i| serde_json::json!({"value": format!("m{i}"), "name": "x".repeat(5000)}))
            .collect();
        let mut nested = serde_json::json!({"value": "deep"});
        for _ in 0..50 {
            nested = serde_json::json!({"options": [nested]});
        }
        let result = serde_json::json!({"configOptions": [
            {"id": "model", "category": "model", "options": values},
            {"id": "mode", "options": [nested]},
        ]});
        let options = parse_config_options(&result);
        assert_eq!(options[0].values.len(), MAX_CONFIG_VALUES);
        assert!(options[0].values[0].1.len() <= MAX_CONFIG_STRING_BYTES);
        assert!(options[1].values.is_empty(), "over-deep group dropped");
        let params = serde_json::json!({"options": (0..5000).map(|i| serde_json::json!({
            "optionId": format!("o{i}"), "kind": "allow_once", "name": "n".repeat(5000)
        })).collect::<Vec<_>>()});
        let parsed = parse_permission_options(&params);
        assert_eq!(parsed.len(), MAX_PERMISSION_OPTIONS);
        assert!(parsed[0].name.len() <= 4096 + 64);
    }

    #[test]
    fn flatten_charges_before_clone_and_caps_visited() {
        // Budget refusal drops the entry without cloning,
        // a smaller later entry still fits, order holds.
        let big = serde_json::json!({
            "value": "v".repeat(MAX_CONFIG_STRING_BYTES),
            "name": "l".repeat(MAX_CONFIG_STRING_BYTES),
            "description": "d".repeat(MAX_CONFIG_STRING_BYTES),
        });
        let small = serde_json::json!({ "value": "a", "name": "A" });
        let small_charge = retained_entry_bytes(256, "a", "A", None);
        let mut used = MAX_CONFIG_RETAINED_BYTES - small_charge;
        let values = flatten_select_values(&[big.clone(), small.clone(), small.clone()], &mut used);
        assert_eq!(values, vec![("a".to_string(), "A".to_string(), None)]);
        assert_eq!(used, MAX_CONFIG_RETAINED_BYTES);

        // Over-budget valid entries still count toward the
        // 512 considered: a fitting entry after 512 refused
        // ones is not retained (the pre-budget flatten
        // capped at the first 512, then filtered).
        let mut used = MAX_CONFIG_RETAINED_BYTES - small_charge;
        let mut entries: Vec<Value> = (0..MAX_CONFIG_VALUES).map(|_| big.clone()).collect();
        entries.push(small.clone());
        assert!(flatten_select_values(&entries, &mut used).is_empty());

        // Visited cap: invalid/group entries that never
        // fill the output still stop the walk.
        let mut used = 0;
        let mut entries: Vec<Value> = (0..MAX_CONFIG_VISITED_ENTRIES)
            .map(|_| serde_json::json!({ "nope": true }))
            .collect();
        entries.push(small.clone());
        assert!(flatten_select_values(&entries, &mut used).is_empty());
        let mut used = 0;
        let mut entries: Vec<Value> = (0..MAX_CONFIG_VISITED_ENTRIES - 1)
            .map(|_| serde_json::json!({ "nope": true }))
            .collect();
        entries.push(small);
        assert_eq!(flatten_select_values(&entries, &mut used).len(), 1);

        // Grouped entries flatten in advertised order,
        // label falls back to value, oversize label drops
        // to the fallback instead of dropping the entry.
        let mut used = 0;
        let values = flatten_select_values(
            &[
                serde_json::json!({ "options": [
                    { "value": "g1" },
                    { "value": "g2", "name": "x".repeat(MAX_CONFIG_STRING_BYTES + 1) },
                ]}),
                serde_json::json!({ "id": "top", "label": "Top" }),
            ],
            &mut used,
        );
        assert_eq!(
            values,
            vec![
                ("g1".to_string(), "g1".to_string(), None),
                ("g2".to_string(), "g2".to_string(), None),
                ("top".to_string(), "Top".to_string(), None),
            ]
        );
    }

    /// Retained charge of parsed options, mirroring the
    /// accounting `parse_config_options` allocates against.
    fn config_options_retained_bytes(options: &[AcpConfigOption]) -> usize {
        options
            .iter()
            .map(|option| {
                256 + retained_string_bytes(&option.id)
                    + retained_option_string_bytes(option.category.as_deref())
                    + retained_option_string_bytes(option.current.as_deref())
                    + option
                        .values
                        .iter()
                        .map(|(value, label, description)| {
                            retained_entry_bytes(256, value, label, description.as_deref())
                        })
                        .sum::<usize>()
            })
            .sum()
    }

    #[test]
    fn catalog_thinking_clone_amplification_is_capped() {
        // Worst case inside the per-field caps: 512 models
        // and 512 thinking values, every string at the cap.
        // Cloning the thinking list into every model retained
        // ~800 MiB from a ~3 MiB frame; the aggregate cap
        // keeps the models/modes, drops the thinking bundle
        // whole (a truncated list would make catalog
        // validation reject ids the session still advertises),
        // and flags the catalog incomplete. Built directly,
        // bypassing the parse cap, so the catalog cap stands
        // on its own.
        let big_values = |prefix: &str| {
            (0..MAX_CONFIG_VALUES)
                .map(|i| {
                    (
                        format!("{prefix}{i}{}", "v".repeat(1000)),
                        "l".repeat(MAX_CONFIG_STRING_BYTES),
                        Some("d".repeat(MAX_CONFIG_STRING_BYTES)),
                    )
                })
                .collect::<Vec<_>>()
        };
        let models = big_values("m");
        let thinking = big_values("t");
        let options = vec![
            AcpConfigOption {
                id: "model".into(),
                category: Some("model".into()),
                current: Some(models[0].0.clone()),
                values: models,
            },
            AcpConfigOption {
                id: "mode".into(),
                category: Some("mode".into()),
                current: Some("build".into()),
                values: vec![("build".into(), "Build".into(), None)],
            },
            AcpConfigOption {
                id: "thought".into(),
                category: Some("thought_level".into()),
                current: Some(thinking[0].0.clone()),
                values: thinking,
            },
        ];
        let catalog = catalog_from_options("cursor", &options).unwrap();
        assert_eq!(catalog.models.len(), MAX_CONFIG_VALUES);
        assert_eq!(catalog.modes.len(), 1);
        assert!(catalog
            .models
            .iter()
            .all(|model| model.thinking_options.is_none()
                && model.default_thinking_option_id.is_none()));
        assert_eq!(catalog.incomplete, Some(true));
        assert!(
            agents_core::retained_len_capped(&catalog, MAX_CATALOG_RETAINED_BYTES)
                <= MAX_CATALOG_RETAINED_BYTES
        );

        // A large but ordinary catalog stays whole: 512
        // short-named models, one mode, four thinking levels
        // replicated into every model fit the cap.
        let options = parse_config_options(&serde_json::json!({"configOptions": [
            {"id": "model", "category": "model", "currentValue": "m0", "options":
                (0..MAX_CONFIG_VALUES).map(|i| serde_json::json!({
                    "value": format!("m{i}"), "name": format!("M{i}")
                })).collect::<Vec<_>>()},
            {"id": "mode", "category": "mode", "currentValue": "build", "options": [
                {"value": "build", "name": "Build"},
            ]},
            {"id": "thought", "category": "thought_level", "currentValue": "low", "options": [
                {"value": "low", "name": "Low"},
                {"value": "medium", "name": "Medium"},
                {"value": "high", "name": "High"},
                {"value": "xhigh", "name": "XHigh"},
            ]},
        ]}));
        let catalog = catalog_from_options("cursor", &options).unwrap();
        assert_eq!(catalog.models.len(), MAX_CONFIG_VALUES);
        assert!(catalog.models.iter().all(|model| model
            .thinking_options
            .as_ref()
            .is_some_and(|thinking| thinking.len() == 4)
            && model.default_thinking_option_id.as_deref() == Some("low")));
        assert_eq!(catalog.incomplete, Some(false));
    }

    #[test]
    fn config_parse_aggregate_cap_prioritizes_catalog_selects() {
        // Unused selects advertised ahead of the catalog
        // selects, each at the per-field caps, must not
        // consume the whole retained budget: model/mode/
        // thought_level allocate first, total retained bytes
        // stay capped, and advertised order is preserved.
        let big_entries = |prefix: &str| {
            (0..MAX_CONFIG_VALUES)
                .map(|i| {
                    serde_json::json!({
                        "value": format!("{prefix}{i}{}", "v".repeat(1000)),
                        "name": "l".repeat(MAX_CONFIG_STRING_BYTES),
                        "description": "d".repeat(MAX_CONFIG_STRING_BYTES),
                    })
                })
                .collect::<Vec<_>>()
        };
        let mut config_options: Vec<Value> = (0..8)
            .map(|i| {
                serde_json::json!({
                    "id": format!("junk{i}"), "category": "junk",
                    "options": big_entries(&format!("j{i}-")),
                })
            })
            .collect();
        config_options.push(serde_json::json!({
            "id": "model", "category": "model", "currentValue": "m1", "options": [
                {"value": "m1", "name": "M1"},
                {"value": "m2", "name": "M2"},
            ],
        }));
        config_options.push(serde_json::json!({
            "id": "mode", "category": "mode", "currentValue": "build", "options": [
                {"value": "build", "name": "Build"},
            ],
        }));
        config_options.push(serde_json::json!({
            "id": "thought", "category": "thought_level", "currentValue": "low", "options": [
                {"value": "low", "name": "Low"},
                {"value": "high", "name": "High"},
            ],
        }));
        let options = parse_config_options(&serde_json::json!({"configOptions": config_options}));
        assert!(
            config_options_retained_bytes(&options) <= MAX_CONFIG_RETAINED_BYTES,
            "{} retained",
            config_options_retained_bytes(&options)
        );
        assert_eq!(find_option(&options, "model").unwrap().values.len(), 2);
        assert_eq!(find_option(&options, "mode").unwrap().values.len(), 1);
        assert_eq!(find_thought_option(&options).unwrap().values.len(), 2);
        // Advertised order preserved: junk first, catalog
        // selects last, as the agent sent them.
        assert_eq!(options.first().unwrap().id, "junk0");
        assert_eq!(options.last().unwrap().id, "thought");
        let catalog = catalog_from_options("cursor", &options).unwrap();
        assert_eq!(catalog.models.len(), 2);
        assert_eq!(catalog.incomplete, Some(false));
    }

    #[tokio::test]
    async fn can_stop_vetoes_running_turn_and_pending_permission() {
        let (transport, incoming) =
            JsonRpcTransport::spawn(std::path::Path::new("/bin/cat"), &[], "/tmp", "acp-test")
                .await
                .unwrap();
        let session = AcpSession {
            provider: "cursor".into(),
            session_id: "ses_1".into(),
            transport: Arc::new(AcpTransport { inner: transport }),
            incoming: Arc::new(Mutex::new(Some(incoming))),
            cancelled: AtomicBool::new(false),
            interrupt_epoch: crate::common::InterruptEpoch::new(),
            cancel_notified: AtomicBool::new(false),
            closed: Arc::new(AtomicBool::new(false)),
            supports_close: false,
            supports_fork: false,
            config_options: Mutex::new(Vec::new()),
            catalog_cache: Arc::new(Mutex::new(None)),
            learned_capabilities: Arc::new(Mutex::new(None)),
            synthetic_model: None,
            default_model: None,
            capabilities: acp_capabilities(true, None, None, false),
            capabilities_dynamic_modes: acp_capabilities(true, None, None, true),
            dynamic_modes: AtomicBool::new(false),
            pending_permissions: Arc::new(Mutex::new(Vec::new())),
            cancel_grace: std::time::Duration::from_millis(300),
            server_requests: crate::common::PendingPermissions::new(),
            turn_counter: AtomicU64::new(0),
        };
        assert!(session.can_stop_runtime().await.unwrap());
        // A running turn holds the incoming receiver.
        let taken = session.incoming.lock().unwrap().take();
        assert!(!session.can_stop_runtime().await.unwrap());
        *session.incoming.lock().unwrap() = taken;
        session
            .pending_permissions
            .lock()
            .unwrap()
            .push(AgentPermissionRequest {
                id: std::borrow::Cow::Borrowed("perm-1").into(),
                provider: "cursor".into(),
                name: "Bash".into(),
                kind: "tool".into(),
                title: None,
                description: None,
                input: None,
                detail: None,
            });
        assert!(!session.can_stop_runtime().await.unwrap());
    }

    #[tokio::test]
    async fn abort_during_initialize_group_kills_grandchildren() {
        // create_session is delayed in spawn_initialized's
        // initialize when aborted: dropping the transport
        // group-kills the agent + grandchildren instead of
        // orphaning them behind leader-only kill_on_drop.
        use agents_core::provider::AgentClient as _;
        let dir = tempfile::tempdir().unwrap();
        let pidfile = dir.path().join("grandchild.pid");
        let script = crate::write_mock_script(
            dir.path(),
            "mock-acp.sh",
            &format!(
                "#!/bin/sh\nsleep 30 & echo $! > {}\nwhile IFS= read -r line; do :; done\n",
                pidfile.display()
            ),
        );
        let spec = AcpSpec {
            id: std::borrow::Cow::Borrowed("opencode-acp"),
            label: std::borrow::Cow::Borrowed("OpenCode (ACP)"),
            binary: std::borrow::Cow::Borrowed("opencode"),
            args: vec![std::borrow::Cow::Borrowed("acp")],
            env: HashMap::new(),
            extra_args: Vec::new(),
            models: Vec::new(),
            models_configured: false,
        };
        let client = Arc::new(AcpClient::with_binary(spec, script));
        let config = AgentSessionConfig {
            provider: "opencode-acp".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let task = tokio::spawn(async move { client.create_session(&config).await });
        use crate::process::grandchild_tests::{assert_pid_dead, wait_pidfile};
        let grandchild = wait_pidfile(&pidfile).await;
        task.abort();
        assert!(matches!(task.await, Err(e) if e.is_cancelled()));
        assert_pid_dead(grandchild, "initialize abort").await;
    }

    #[tokio::test]
    async fn cancel_grace_expiry_kills_child_and_settles_canceled() {
        // Agent never answers session/prompt and ignores
        // session/cancel: grace expiry must kill the child
        // (session dead, evicted/respawned next turn) instead
        // of reusing it with a live prompt. (Not /bin/cat: its
        // echo of the prompt request is an unknown server
        // request, answered -32601, whose echo would resolve
        // the prompt as an error.)
        let dir = std::env::temp_dir().join(format!("agents-acp-cancel-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let marker = dir.join("prompt-seen");
        let script = crate::write_mock_script(
            &dir,
            "mock.py",
            &format!(
                "#!/usr/bin/env python3\nimport sys\nfor line in sys.stdin:\n    if 'session/prompt' in line:\n        open({marker:?}, 'w').close()\n"
            ),
        );
        let (transport, incoming) =
            AcpTransport::spawn_with_env(&script, &[], "/tmp", &HashMap::new())
                .await
                .unwrap();
        let session = Arc::new(AcpSession {
            provider: "cursor".into(),
            session_id: "ses_1".into(),
            transport,
            incoming: Arc::new(Mutex::new(Some(incoming))),
            cancelled: AtomicBool::new(false),
            interrupt_epoch: crate::common::InterruptEpoch::new(),
            cancel_notified: AtomicBool::new(false),
            closed: Arc::new(AtomicBool::new(false)),
            supports_close: false,
            supports_fork: false,
            config_options: Mutex::new(Vec::new()),
            catalog_cache: Arc::new(Mutex::new(None)),
            learned_capabilities: Arc::new(Mutex::new(None)),
            synthetic_model: None,
            default_model: None,
            capabilities: acp_capabilities(true, None, None, false),
            capabilities_dynamic_modes: acp_capabilities(true, None, None, true),
            dynamic_modes: AtomicBool::new(false),
            pending_permissions: Arc::new(Mutex::new(Vec::new())),
            cancel_grace: std::time::Duration::from_millis(300),
            server_requests: crate::common::PendingPermissions::new(),
            turn_counter: AtomicU64::new(0),
        });
        let (tx, _rx) = agents_core::agent_event_channel();
        let run_session = session.clone();
        let run = tokio::spawn(async move { run_session.run("hi", &tx).await });
        crate::wait_until(|| marker.exists(), "prompt never reached mock").await;
        session.interrupt().await.unwrap();
        let result = tokio::time::timeout(std::time::Duration::from_secs(10), run)
            .await
            .expect("cancel grace hung")
            .unwrap()
            .unwrap();
        assert!(result.canceled);
        crate::wait_until(|| session.is_dead(), "grace expiry must kill the child").await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn unknown_server_request_answered_method_not_found() {
        // Agent sends an unknown server request and waits for
        // the answer before resolving the prompt: dropping it
        // hangs the turn. It must get -32601.
        let dir = std::env::temp_dir().join(format!("agents-acp-unknown-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(
            &dir,
            "mock.py",
            "#!/usr/bin/env python3\nimport sys, json\nfor line in sys.stdin:\n    msg=json.loads(line)\n    if msg.get('method')=='session/prompt':\n        print(json.dumps({'jsonrpc':'2.0','id':77,'method':'fs/read_text_file','params':{}}), flush=True)\n        answer=json.loads(sys.stdin.readline())\n        assert answer.get('id')==77 and answer.get('error',{}).get('code')==-32601, answer\n        print(json.dumps({'jsonrpc':'2.0','id':msg['id'],'result':{'stopReason':'end_turn'}}), flush=True)\n",
        );
        let (transport, incoming) =
            AcpTransport::spawn_with_env(&script, &[], "/tmp", &HashMap::new())
                .await
                .unwrap();
        let session = AcpSession {
            provider: "cursor".into(),
            session_id: "ses_1".into(),
            transport,
            incoming: Arc::new(Mutex::new(Some(incoming))),
            cancelled: AtomicBool::new(false),
            interrupt_epoch: crate::common::InterruptEpoch::new(),
            cancel_notified: AtomicBool::new(false),
            closed: Arc::new(AtomicBool::new(false)),
            supports_close: false,
            supports_fork: false,
            config_options: Mutex::new(Vec::new()),
            catalog_cache: Arc::new(Mutex::new(None)),
            learned_capabilities: Arc::new(Mutex::new(None)),
            synthetic_model: None,
            default_model: None,
            capabilities: acp_capabilities(true, None, None, false),
            capabilities_dynamic_modes: acp_capabilities(true, None, None, true),
            dynamic_modes: AtomicBool::new(false),
            pending_permissions: Arc::new(Mutex::new(Vec::new())),
            cancel_grace: std::time::Duration::from_secs(5),
            server_requests: crate::common::PendingPermissions::new(),
            turn_counter: AtomicU64::new(0),
        };
        let (tx, _rx) = agents_core::agent_event_channel();
        let result =
            tokio::time::timeout(std::time::Duration::from_secs(10), session.run("hi", &tx))
                .await
                .expect("unknown server request hung the turn")
                .unwrap();
        assert!(!result.canceled);
        assert!(session.get_pending_permissions().is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn acp_specs_are_known_binaries() {
        let ids: Vec<String> = builtin_acp_specs()
            .into_iter()
            .map(|s| s.id.into_owned())
            .collect();
        assert!(ids.iter().any(|i| i == "cursor"));
        assert!(ids.iter().any(|i| i == "kimi"));
        assert!(ids.iter().any(|i| i == "kiro"));
        assert!(ids.iter().any(|i| i == "trae"));
        assert!(ids.iter().any(|i| i == "copilot"));
        assert!(ids.iter().any(|i| i == "antigravity"));
        assert!(ids.iter().any(|i| i == "opencode-acp"));
        let opencode = builtin_acp_specs()
            .into_iter()
            .find(|s| s.id == "opencode-acp")
            .unwrap();
        assert_eq!(opencode.label, "OpenCode (ACP)");
        assert_eq!(opencode.binary, "opencode");
        assert_eq!(opencode.args, vec!["acp"]);
        let copilot = builtin_acp_specs()
            .into_iter()
            .find(|s| s.id == "copilot")
            .unwrap();
        assert_eq!(copilot.binary, "copilot");
        assert_eq!(copilot.args, vec!["--acp"]);
        let antigravity = builtin_acp_specs()
            .into_iter()
            .find(|s| s.id == "antigravity")
            .unwrap();
        assert_eq!(antigravity.binary, "agy");
        assert_eq!(antigravity.args, vec!["acp"]);
        for (id, binary, args) in [
            ("cursor", "cursor-agent", vec!["acp"]),
            ("kimi", "kimi", vec!["acp"]),
            ("kiro", "kiro-cli", vec!["acp"]),
            ("trae", "traecli", vec!["acp", "serve"]),
        ] {
            let spec = builtin_acp_specs()
                .into_iter()
                .find(|s| s.id == id)
                .unwrap();
            assert_eq!(spec.binary, binary, "{id}");
            assert_eq!(spec.args, args, "{id}");
        }
    }

    /// Full ACP loop against a mock agent (shell script speaking ACP):
    /// initialize → session/new → session/prompt with streamed
    /// agent_message_chunk + tool_call updates → end_turn.
    #[tokio::test]
    async fn acp_session_run_against_mock_agent() {
        const MOCK_SCRIPT: &str = r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"protocolVersion\":1}}"
      ;;
    *'"method":"session/new"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"sessionId\":\"acp-sess-1\"}}"
      ;;
    *'"method":"session/prompt"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-sess-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Hello "}}}}'
      printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-sess-1","update":{"sessionUpdate":"tool_call","toolCallId":"tc1","title":"Read","status":"completed","rawInput":{"path":"/x"}}}}'
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"stopReason\":\"end_turn\"}}"
      ;;
  esac
done
"#;
        let dir = std::env::temp_dir().join(format!("agents-acp-mock-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "mock-acp.sh", MOCK_SCRIPT);

        let spec = AcpSpec {
            id: std::borrow::Cow::Borrowed("mock-acp"),
            label: std::borrow::Cow::Borrowed("Mock ACP"),
            binary: std::borrow::Cow::Owned(script.to_string_lossy().into_owned()),
            args: vec![],
            env: HashMap::new(),
            extra_args: Vec::new(),
            models: Vec::new(),
            models_configured: false,
        };
        let client = AcpClient::new(spec);
        assert!(client.is_available().await);
        let config = AgentSessionConfig {
            provider: "mock-acp".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        assert_eq!(session.id().as_deref(), Some("acp-sess-1"));
        let (tx, mut rx) = agents_core::agent_event_channel();
        let result = session.run("hi", &tx).await.unwrap();
        assert_eq!(result.final_text, "Hello ");
        assert_eq!(result.session_id, "acp-sess-1");
        assert!(!result.canceled);
        drop(tx);
        let mut saw_text = false;
        let mut saw_tool_call = false;
        let mut saw_completed = false;
        while let Some(event) = rx.recv().await {
            match event {
                AgentStreamEvent::Timeline { item, .. } => match item.kind {
                    agents_core::TimelineKind::AssistantMessage { text, .. } => {
                        assert_eq!(text, "Hello ");
                        saw_text = true;
                    }
                    agents_core::TimelineKind::ToolCall { call_id, name, .. } => {
                        assert_eq!(call_id, "tc1");
                        assert_eq!(name, "Read");
                        saw_tool_call = true;
                    }
                    _ => {}
                },
                AgentStreamEvent::TurnCompleted { .. } => saw_completed = true,
                _ => {}
            }
        }
        assert!(saw_text && saw_tool_call && saw_completed);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Rich ACP mock shaped like OpenCode 1.19.6: configOptions on
    /// session/new, set_config_option, permission options, usage in
    /// the prompt result, sessionCapabilities.close. Covers catalog
    /// from real options, config model/mode apply, set_model/set_mode,
    /// permission `selected` answers (allow + deny), cancel as a
    /// notification resolving canceled, fs capabilities false, and
    /// session/close.
    #[tokio::test]
    async fn acp_config_options_permission_cancel_close() {
        const MOCK_SCRIPT: &str = r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' "$line" >> "$MOCK_LOG"
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"protocolVersion\":1,\"agentCapabilities\":{\"loadSession\":true,\"sessionCapabilities\":{\"close\":{},\"fork\":{},\"resume\":{}}}}}"
      ;;
    *'"method":"session/new"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"sessionId\":\"acp-sess-1\",\"configOptions\":[{\"id\":\"model\",\"category\":\"model\",\"type\":\"select\",\"currentValue\":\"ultra/xxx\",\"options\":[{\"group\":\"ultra\",\"name\":\"Ultra\",\"options\":[{\"value\":\"ultra/xxx\",\"name\":\"Ultra / xxx\"},{\"value\":\"ultra/yyy\",\"name\":\"Ultra / yyy\"}]}]},{\"id\":\"mode\",\"category\":\"mode\",\"type\":\"select\",\"currentValue\":\"build\",\"options\":[{\"value\":\"build\",\"name\":\"Build\"},{\"value\":\"plan\",\"name\":\"Plan\"}]}]}}"
      ;;
    *'"method":"session/set_config_option"'*)
      printf '%s\n' "$line" >> "$MOCK_LOG"
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      val=$(printf '%s' "$line" | sed -n 's/.*"value":"\([^"]*\)".*/\1/p')
      case "$line" in
        *'"configId":"model"'*) printf '%s' "$val" > "$MOCK_LOG.model" ;;
        *'"configId":"mode"'*) printf '%s' "$val" > "$MOCK_LOG.mode" ;;
      esac
      model=$(cat "$MOCK_LOG.model" 2>/dev/null || printf 'ultra/xxx')
      mode=$(cat "$MOCK_LOG.mode" 2>/dev/null || printf 'build')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"configOptions\":[{\"id\":\"model\",\"category\":\"model\",\"type\":\"select\",\"currentValue\":\"$model\",\"options\":[{\"value\":\"ultra/xxx\",\"name\":\"Ultra / xxx\"},{\"value\":\"ultra/yyy\",\"name\":\"Ultra / yyy\"}]},{\"id\":\"mode\",\"category\":\"mode\",\"type\":\"select\",\"currentValue\":\"$mode\",\"options\":[{\"value\":\"build\",\"name\":\"Build\"},{\"value\":\"plan\",\"name\":\"Plan\"}]}]}}"
      ;;
    *'"method":"session/prompt"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      case "$line" in
        *perm*)
          printf '%s\n' '{"jsonrpc":"2.0","id":77,"method":"session/request_permission","params":{"sessionId":"acp-sess-1","toolCall":{"toolCallId":"tc1","title":"Edit"},"options":[{"optionId":"once","kind":"allow_once","name":"Allow once"},{"optionId":"always","kind":"allow_always","name":"Always allow"},{"optionId":"reject","kind":"reject_once","name":"Reject"}]}}'
          IFS= read -r resp
          printf '%s\n' "$resp" >> "$MOCK_LOG"
          ;;
        *slow*)
          printf '%s\n' "$line" >> "$MOCK_LOG"
          IFS= read -r cancel
          printf '%s\n' "$cancel" >> "$MOCK_LOG"
          printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"stopReason\":\"cancelled\"}}"
          continue
          ;;
      esac
      printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-sess-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Hello"}}}}'
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"stopReason\":\"end_turn\",\"usage\":{\"inputTokens\":1200,\"outputTokens\":340,\"totalTokens\":1540}}}"
      ;;
    *'"method":"session/close"'*)
      printf '%s\n' "$line" >> "$MOCK_LOG"
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{}}"
      ;;
  esac
done
"#;
        let dir = std::env::temp_dir().join(format!("agents-acp-rich-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "mock-acp.sh", MOCK_SCRIPT);
        let log = dir.join("mock.log");
        let spec = AcpSpec {
            id: std::borrow::Cow::Borrowed("opencode-acp"),
            label: std::borrow::Cow::Borrowed("OpenCode (ACP)"),
            binary: std::borrow::Cow::Borrowed("opencode"),
            args: vec![std::borrow::Cow::Borrowed("acp")],
            env: HashMap::from([("MOCK_LOG".to_string(), log.to_string_lossy().into_owned())]),
            extra_args: Vec::new(),
            models: Vec::new(),
            models_configured: false,
        };
        let client = AcpClient::with_binary(spec, script);
        // Synthetic catalog before any session advertises
        // options: synthetic model, but no synthetic mode —
        // modes unknown (empty, no default, incomplete), so
        // the real `plan` mode below is not blocked by core
        // catalog validation before the first spawn.
        let catalog = client.fetch_catalog().await.unwrap();
        assert_eq!(catalog.models[0].id, "opencode-acp-default");
        assert!(catalog.modes.is_empty(), "{catalog:?}");
        assert_eq!(catalog.default_mode_id, None);
        assert_eq!(catalog.incomplete, Some(true));
        let config = AgentSessionConfig {
            provider: "opencode-acp".into(),
            cwd: "/tmp".into(),
            model: Some("ultra/yyy".into()),
            mode_id: Some("plan".into()),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        // Advertised mode select -> dynamic modes; no
        // mcpCapabilities -> http MCP learned unsupported.
        assert!(session.capabilities().supports_dynamic_modes);
        assert_eq!(
            session.capabilities().supports_http_mcp_servers,
            Some(false)
        );
        assert!(client.capabilities_snapshot().supports_dynamic_modes);
        // config.model/mode applied via set_config_option.
        let runtime = session.get_runtime_info().await.unwrap();
        assert_eq!(runtime.model.as_deref(), Some("ultra/yyy"));
        assert_eq!(runtime.mode_id.as_deref(), Some("plan"));
        let modes = session.get_available_modes().await.unwrap();
        assert_eq!(
            modes.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
            vec!["build", "plan"]
        );
        // Catalog now comes from the real configOptions.
        let catalog = client.fetch_catalog().await.unwrap();
        assert_eq!(
            catalog
                .models
                .iter()
                .map(|m| m.id.as_str())
                .collect::<Vec<_>>(),
            vec!["ultra/xxx", "ultra/yyy"]
        );
        assert_eq!(catalog.default_mode_id.as_deref(), Some("plan"));
        // set_model/set_mode go through the same method.
        session.set_model(Some("ultra/xxx")).await.unwrap();
        session.set_mode("build").await.unwrap();
        let runtime = session.get_runtime_info().await.unwrap();
        assert_eq!(runtime.model.as_deref(), Some("ultra/xxx"));
        assert_eq!(runtime.mode_id.as_deref(), Some("build"));
        // Unknown mode refuses against the advertised
        // values, current mode unchanged, nothing sent.
        let err = session.set_mode("paln").await.unwrap_err();
        assert!(
            matches!(err, AgentsError::InvalidConfig(_))
                && err.to_string().contains(
                    "unknown mode 'paln' for provider 'opencode-acp' (known: build, plan)"
                ),
            "{err:?}"
        );
        assert_eq!(
            session.get_current_mode().await.unwrap().as_deref(),
            Some("build")
        );

        // Permission allow -> selected/once, id from the JSON-RPC id.
        for (approve, expected) in [(true, "once"), (false, "reject")] {
            let (tx, mut rx) = agents_core::agent_event_channel();
            let run_session = session.clone();
            let run = tokio::spawn(async move { run_session.run("perm please", &tx).await });
            let mut request_id = None;
            while let Some(event) = rx.recv().await {
                if let AgentStreamEvent::PermissionRequested { request, .. } = event {
                    request_id = Some(request.id);
                    break;
                }
            }
            assert_eq!(request_id.as_deref(), Some("77"));
            let response = if approve {
                AgentPermissionResponse::Allow {
                    selected_action_id: None,
                    updated_input: None,
                }
            } else {
                AgentPermissionResponse::Deny {
                    selected_action_id: None,
                    message: None,
                    interrupt: None,
                }
            };
            session.respond_to_permission("77", response).await.unwrap();
            let result = run.await.unwrap().unwrap();
            assert_eq!(result.final_text, "Hello");
            assert!(!result.canceled);
            let usage = result.usage.expect("usage from prompt result");
            assert_eq!(usage.input_tokens, Some(1200));
            assert_eq!(usage.output_tokens, Some(340));
            let logged = std::fs::read_to_string(&log).unwrap();
            assert!(
                logged.contains(&format!(
                    r#""outcome":{{"outcome":"selected","optionId":"{expected}"}}"#
                )),
                "log missing selected/{expected}: {logged}"
            );
        }

        // Interrupt -> session/cancel notification, canceled outcome.
        let (tx, mut rx) = agents_core::agent_event_channel();
        let run_session = session.clone();
        let run = tokio::spawn(async move { run_session.run("slow please", &tx).await });
        crate::wait_until(
            || {
                std::fs::read_to_string(&log)
                    .map(|logged| logged.contains("slow please"))
                    .unwrap_or(false)
            },
            "slow prompt never reached mock",
        )
        .await;
        session.interrupt().await.unwrap();
        let result = run.await.unwrap().unwrap();
        assert!(result.canceled);
        let mut saw_canceled = false;
        while let Ok(event) = rx.try_recv() {
            match event {
                AgentStreamEvent::TurnCanceled { .. } => saw_canceled = true,
                AgentStreamEvent::TurnFailed { .. } => panic!("cancel must not fail the turn"),
                _ => {}
            }
        }
        assert!(saw_canceled);

        session.close().await.unwrap();
        let logged = std::fs::read_to_string(&log).unwrap();
        // initialize advertises fs/terminal false.
        assert!(logged.contains(r#""readTextFile":false"#), "{logged}");
        assert!(logged.contains(r#""writeTextFile":false"#), "{logged}");
        assert!(logged.contains(r#""terminal":false"#), "{logged}");
        // set_config_option shape for both config apply and setters.
        assert!(logged.contains(
            r#""method":"session/set_config_option","params":{"sessionId":"acp-sess-1","configId":"model","value":"ultra/yyy"}"#
        ), "{logged}");
        assert!(
            logged.contains(r#""configId":"mode","value":"plan""#),
            "{logged}"
        );
        // Cancel is a notification: no id on that line.
        let cancel_line = logged
            .lines()
            .find(|l| l.contains("session/cancel"))
            .expect("cancel logged");
        assert!(!cancel_line.contains(r#""id":"#), "{cancel_line}");
        assert!(logged.contains(r#""method":"session/close""#), "{logged}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn permission_option_choice_fallbacks() {
        let options = parse_permission_options(&json!({
            "options": [
                { "optionId": "always", "kind": "allow_always", "name": "Always" },
                { "optionId": "never", "kind": "reject_always", "name": "Never" },
            ]
        }));
        assert_eq!(
            choose_permission_option(&options, true, None).as_deref(),
            Some("always")
        );
        assert_eq!(
            choose_permission_option(&options, false, None).as_deref(),
            Some("never")
        );
        // Explicit selection wins when it was offered on the
        // same side as the behavior.
        assert_eq!(
            choose_permission_option(&options, false, Some("never")).as_deref(),
            Some("never")
        );
        // An opposite-kind selection never wins over the
        // behavior, and an unknown id never falls back to a
        // heuristic pick (the caller refuses both first).
        assert_eq!(
            choose_permission_option(&options, true, Some("never")),
            None
        );
        assert_eq!(
            choose_permission_option(&options, false, Some("always")),
            None
        );
        assert_eq!(
            choose_permission_option(&options, true, Some("bogus")),
            None
        );
        // No fitting option -> cancelled.
        assert_eq!(choose_permission_option(&[], true, None), None);
        assert_eq!(choose_permission_option(&[], false, None), None);
    }

    #[tokio::test]
    async fn permission_response_refusals_keep_request_pending() {
        // Unknown/opposite-kind selectedActionId and a deny
        // message (no ACP outcome shape carries one) refuse
        // BEFORE the pending request is consumed: it stays
        // answerable, and a valid selection then succeeds.
        let (transport, incoming) =
            JsonRpcTransport::spawn(std::path::Path::new("/bin/cat"), &[], "/tmp", "acp-test")
                .await
                .unwrap();
        let session = AcpSession {
            provider: "cursor".into(),
            session_id: "ses_1".into(),
            transport: Arc::new(AcpTransport { inner: transport }),
            incoming: Arc::new(Mutex::new(Some(incoming))),
            cancelled: AtomicBool::new(false),
            interrupt_epoch: crate::common::InterruptEpoch::new(),
            cancel_notified: AtomicBool::new(false),
            closed: Arc::new(AtomicBool::new(false)),
            supports_close: false,
            supports_fork: false,
            config_options: Mutex::new(Vec::new()),
            catalog_cache: Arc::new(Mutex::new(None)),
            learned_capabilities: Arc::new(Mutex::new(None)),
            synthetic_model: None,
            default_model: None,
            capabilities: acp_capabilities(true, None, None, false),
            capabilities_dynamic_modes: acp_capabilities(true, None, None, true),
            dynamic_modes: AtomicBool::new(false),
            pending_permissions: Arc::new(Mutex::new(vec![AgentPermissionRequest {
                id: "77".into(),
                provider: "cursor".into(),
                name: "Bash".into(),
                kind: "tool".into(),
                title: None,
                description: None,
                input: None,
                detail: None,
            }])),
            cancel_grace: std::time::Duration::from_millis(300),
            server_requests: crate::common::PendingPermissions::from_map(HashMap::from([(
                "77".to_string(),
                (
                    json!(77),
                    parse_permission_options(&json!({
                        "options": [
                            { "optionId": "once", "kind": "allow_once", "name": "Once" },
                            { "optionId": "never", "kind": "reject_always", "name": "Never" },
                        ]
                    })),
                ),
            )])),
            turn_counter: AtomicU64::new(0),
        };
        let allow = |selected: &str| AgentPermissionResponse::Allow {
            selected_action_id: Some(selected.into()),
            updated_input: None,
        };
        let deny = |selected: Option<&str>, message: Option<&str>| AgentPermissionResponse::Deny {
            selected_action_id: selected.map(str::to_string),
            message: message.map(str::to_string),
            interrupt: None,
        };
        for (response, needle) in [
            (allow("bogus"), "unknown selectedActionId 'bogus'"),
            (allow("never"), "contradicts behavior 'allow'"),
            (deny(Some("once"), None), "contradicts behavior 'deny'"),
            (deny(None, Some("do not")), "message is not supported"),
        ] {
            let err = session
                .respond_to_permission("77", response)
                .await
                .unwrap_err();
            assert!(
                matches!(err, AgentsError::InvalidConfig(_)) && err.to_string().contains(needle),
                "{err:?}"
            );
            assert_eq!(session.get_pending_permissions().len(), 1, "{needle}");
            assert!(
                session.server_requests.contains_key("77"),
                "{needle}: pending request consumed by a refusal"
            );
        }
        // Still answerable: a same-side selection succeeds
        // and only then is the pending request consumed.
        session
            .respond_to_permission("77", allow("once"))
            .await
            .unwrap();
        assert!(session.get_pending_permissions().is_empty());
        assert!(session.server_requests.is_empty());
        // Double-respond loser: no entry left, so it refuses
        // instead of acking — the core then publishes no
        // resolved event for the undelivered second answer.
        let err = session
            .respond_to_permission("77", allow("once"))
            .await
            .unwrap_err();
        assert!(
            matches!(err, AgentsError::PermissionRequestNotFound(_)),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn acp_failure_stop_reasons_fail_the_turn() {
        // Each non-completing stopReason on the mock wire:
        // run errors and TurnFailed fires, never TurnCompleted.
        // end_turn on the same session still succeeds after.
        const MOCK_SCRIPT: &str = r#"#!/bin/sh
while IFS= read -r line; do
  id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"protocolVersion\":1}}"
      ;;
    *'"method":"session/new"'*)
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"sessionId\":\"acp-sess-1\"}}"
      ;;
    *'"method":"session/prompt"'*)
      stop=end_turn
      case "$line" in
        *refusal*) stop=refusal ;;
        *max_tokens*) stop=max_tokens ;;
        *max_turn_requests*) stop=max_turn_requests ;;
      esac
      result="{\"stopReason\":\"$stop\"}"
      case "$line" in
        *unknown_stop*) result='{"stopReason":"mystery_stop"}' ;;
        *missing_stop*) result='{}' ;;
        *numeric_stop*) result='{"stopReason":42}' ;;
      esac
      printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-sess-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"partial"}}}}'
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":$result}"
      ;;
  esac
done
"#;
        let dir = std::env::temp_dir().join(format!("agents-acp-stop-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "mock-acp.sh", MOCK_SCRIPT);
        let spec = AcpSpec {
            id: std::borrow::Cow::Borrowed("mock-acp"),
            label: std::borrow::Cow::Borrowed("Mock ACP"),
            binary: std::borrow::Cow::Owned(script.to_string_lossy().into_owned()),
            args: vec![],
            env: HashMap::new(),
            extra_args: Vec::new(),
            models: Vec::new(),
            models_configured: false,
        };
        let client = AcpClient::new(spec);
        let config = AgentSessionConfig {
            provider: "mock-acp".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        // Explicit non-completing reasons, plus unknown /
        // missing / non-string values that used to default
        // to end_turn fake success: all fail naming the
        // value that arrived.
        for (stop, needle) in [
            ("refusal", "refusal"),
            ("max_tokens", "max_tokens"),
            ("max_turn_requests", "max_turn_requests"),
            ("unknown_stop", "mystery_stop"),
            ("missing_stop", "<missing>"),
            ("numeric_stop", "42"),
        ] {
            let (tx, mut rx) = agents_core::agent_event_channel();
            let err = session.run(stop, &tx).await.unwrap_err();
            assert!(err.to_string().contains(needle), "{stop}: {err}");
            drop(tx);
            let mut failed = false;
            while let Some(event) = rx.recv().await {
                match event {
                    AgentStreamEvent::TurnFailed { error, .. } => {
                        assert!(error.contains(needle), "{stop}: {error}");
                        failed = true;
                    }
                    AgentStreamEvent::TurnCompleted { .. } => {
                        panic!("{stop} must not complete the turn")
                    }
                    _ => {}
                }
            }
            assert!(failed, "{stop} must emit TurnFailed");
        }
        assert_eq!(stop_reason_failure(Some(&json!("end_turn"))), None);
        assert_eq!(stop_reason_failure(Some(&json!("cancelled"))), None);
        // The session stays usable: a normal end_turn succeeds.
        let (tx, _rx) = agents_core::agent_event_channel();
        let result = session.run("hello", &tx).await.unwrap();
        assert_eq!(result.final_text, "partial");
        assert!(!result.canceled);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn acp_thinking_option_applies_via_thought_level() {
        // Advertised thought_level select: create applies
        // the selection via set_config_option, runtime and
        // catalog report it, a live change goes through the
        // same method, an undeclared value refuses.
        const MOCK_SCRIPT: &str = r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"protocolVersion\":1,\"agentCapabilities\":{\"loadSession\":true}}}"
      ;;
    *'"method":"session/new"'*|*'"method":"session/load"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      thought=$(cat "$MOCK_LOG.thought" 2>/dev/null || printf 'low')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"sessionId\":\"acp-sess-1\",\"configOptions\":[{\"id\":\"model\",\"category\":\"model\",\"type\":\"select\",\"currentValue\":\"m1\",\"options\":[{\"value\":\"m1\",\"name\":\"M1\"}]},{\"id\":\"thought\",\"category\":\"thought_level\",\"type\":\"select\",\"currentValue\":\"$thought\",\"options\":[{\"value\":\"low\",\"name\":\"Low\"},{\"value\":\"high\",\"name\":\"High\"}]}]}}"
      ;;
    *'"method":"session/set_config_option"'*)
      printf '%s\n' "$line" >> "$MOCK_LOG"
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      val=$(printf '%s' "$line" | sed -n 's/.*"value":"\([^"]*\)".*/\1/p')
      printf '%s' "$val" > "$MOCK_LOG.thought"
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"configOptions\":[{\"id\":\"model\",\"category\":\"model\",\"type\":\"select\",\"currentValue\":\"m1\",\"options\":[{\"value\":\"m1\",\"name\":\"M1\"}]},{\"id\":\"thought\",\"category\":\"thought_level\",\"type\":\"select\",\"currentValue\":\"$val\",\"options\":[{\"value\":\"low\",\"name\":\"Low\"},{\"value\":\"high\",\"name\":\"High\"}]}]}}"
      ;;
  esac
done
"#;
        let dir = std::env::temp_dir().join(format!("agents-acp-thinking-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "mock-acp.sh", MOCK_SCRIPT);
        let log = dir.join("mock.log");
        let spec = AcpSpec {
            id: std::borrow::Cow::Borrowed("mock-acp"),
            label: std::borrow::Cow::Borrowed("Mock ACP"),
            binary: std::borrow::Cow::Borrowed("mock-acp"),
            args: vec![],
            env: HashMap::from([("MOCK_LOG".to_string(), log.to_string_lossy().into_owned())]),
            extra_args: Vec::new(),
            models: Vec::new(),
            models_configured: false,
        };
        let client = AcpClient::with_binary(spec, script);
        let config = AgentSessionConfig {
            provider: "mock-acp".into(),
            cwd: "/tmp".into(),
            thinking_option_id: Some("high".into()),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        assert_eq!(
            session
                .get_runtime_info()
                .await
                .unwrap()
                .thinking_option_id
                .as_deref(),
            Some("high")
        );
        let logged = std::fs::read_to_string(&log).unwrap();
        assert!(
            logged.contains(
                r#""method":"session/set_config_option","params":{"sessionId":"acp-sess-1","configId":"thought","value":"high"}"#
            ),
            "{logged}"
        );
        // Catalog carries the advertised values per model.
        let catalog = client.fetch_catalog().await.unwrap();
        let thinking = catalog.models[0].thinking_options.as_ref().unwrap();
        assert_eq!(
            thinking.iter().map(|o| o.id.as_str()).collect::<Vec<_>>(),
            vec!["low", "high"]
        );
        assert_eq!(
            catalog.models[0].default_thinking_option_id.as_deref(),
            Some("high")
        );
        // Live change + undeclared refusal.
        session.set_thinking_option(Some("low")).await.unwrap();
        assert_eq!(
            session
                .get_runtime_info()
                .await
                .unwrap()
                .thinking_option_id
                .as_deref(),
            Some("low")
        );
        let err = session
            .set_thinking_option(Some("turbo"))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("unknown thinkingOptionId 'turbo'"),
            "{err}"
        );
        assert!(err.to_string().contains("low, high"), "{err}");
        session.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn acp_thinking_option_rejected_without_thought_level() {
        // No advertised thought_level: creation refuses the
        // selection instead of running on the agent default
        // while stamping the requested value.
        const MOCK_SCRIPT: &str = r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"protocolVersion\":1}}"
      ;;
    *'"method":"session/new"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"sessionId\":\"acp-sess-1\",\"configOptions\":[{\"id\":\"model\",\"category\":\"model\",\"type\":\"select\",\"currentValue\":\"m1\",\"options\":[{\"value\":\"m1\",\"name\":\"M1\"}]}]}}"
      ;;
  esac
done
"#;
        let dir = std::env::temp_dir().join(format!("agents-acp-nothought-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "mock-acp.sh", MOCK_SCRIPT);
        let spec = AcpSpec {
            id: std::borrow::Cow::Borrowed("mock-acp"),
            label: std::borrow::Cow::Borrowed("Mock ACP"),
            binary: std::borrow::Cow::Borrowed("mock-acp"),
            args: vec![],
            env: HashMap::new(),
            extra_args: Vec::new(),
            models: Vec::new(),
            models_configured: false,
        };
        let client = AcpClient::with_binary(spec, script);
        let config = AgentSessionConfig {
            provider: "mock-acp".into(),
            cwd: "/tmp".into(),
            thinking_option_id: Some("high".into()),
            ..Default::default()
        };
        let err = client.create_session(&config).await.err().unwrap();
        assert!(matches!(err, AgentsError::InvalidConfig(_)), "{err:?}");
        assert!(err.to_string().contains("thought_level"), "{err}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn configured_models_prespawn_catalog_and_advertised_mode_validation() {
        // Configured models do not make the pre-spawn catalog
        // complete: modes are unknown until a session
        // advertises them, so it publishes `modes: []`, no
        // default, `incomplete: true` (never a synthetic
        // `default` mode with `incomplete: false`). A legacy
        // record carrying that synthetic `default` — or any
        // mode outside the advertised values — fails
        // explicitly at create/resume; a real advertised
        // mode applies. Fake ACP agent: advertises
        // modes build/plan (current build) on session/new
        // and session/load, echoes set_config_option.
        let dir = std::env::temp_dir().join(format!("agents-acp-modes-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        const MOCK_SCRIPT: &str = r#"#!/bin/sh
while IFS= read -r line; do
  id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"protocolVersion\":1,\"agentCapabilities\":{\"loadSession\":true}}}"
      ;;
    *'"method":"session/new"'*)
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"sessionId\":\"acp-sess-1\",\"configOptions\":[{\"id\":\"mode\",\"category\":\"mode\",\"type\":\"select\",\"currentValue\":\"build\",\"options\":[{\"value\":\"build\",\"name\":\"Build\"},{\"value\":\"plan\",\"name\":\"Plan\"}]}]}}"
      ;;
    *'"method":"session/load"'*)
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"configOptions\":[{\"id\":\"mode\",\"category\":\"mode\",\"type\":\"select\",\"currentValue\":\"build\",\"options\":[{\"value\":\"build\",\"name\":\"Build\"},{\"value\":\"plan\",\"name\":\"Plan\"}]}]}}"
      ;;
    *'"method":"session/set_config_option"'*)
      val=$(printf '%s' "$line" | sed -n 's/.*"value":"\([^"]*\)".*/\1/p')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"configOptions\":[{\"id\":\"mode\",\"category\":\"mode\",\"type\":\"select\",\"currentValue\":\"$val\",\"options\":[{\"value\":\"build\",\"name\":\"Build\"},{\"value\":\"plan\",\"name\":\"Plan\"}]}]}}"
      ;;
  esac
done
"#;
        let script = crate::write_mock_script(&dir, "mock-acp.sh", MOCK_SCRIPT);
        let spec = AcpSpec {
            id: std::borrow::Cow::Borrowed("mock-acp"),
            label: std::borrow::Cow::Borrowed("Mock ACP"),
            binary: std::borrow::Cow::Borrowed("mock-acp"),
            args: vec![],
            env: HashMap::new(),
            extra_args: Vec::new(),
            models: vec![crate::common::model(
                "mock-acp",
                "configured-1",
                "Configured 1",
            )],
            models_configured: true,
        };
        let client = AcpClient::with_binary(spec, script);
        let catalog = client.fetch_catalog().await.unwrap();
        assert_eq!(catalog.models[0].id, "configured-1");
        assert!(catalog.modes.is_empty(), "{catalog:?}");
        assert_eq!(catalog.default_mode_id, None);
        assert_eq!(catalog.incomplete, Some(true));

        // Legacy synthetic `default` is not an advertised
        // mode: explicit failure, no session on the agent's
        // real default under a stamped fiction.
        for mode in ["default", "paln"] {
            let bad = AgentSessionConfig {
                provider: "mock-acp".into(),
                cwd: "/tmp".into(),
                mode_id: Some(mode.into()),
                ..Default::default()
            };
            let err = client.create_session(&bad).await.err().unwrap();
            assert!(
                matches!(err, AgentsError::InvalidConfig(_))
                    && err.to_string().contains(&format!(
                        "unknown mode '{mode}' for provider 'mock-acp' (known: build, plan)"
                    )),
                "{mode}: {err:?}"
            );
        }
        // Real advertised mode applies; catalog then carries
        // the advertised modes and is complete (configured
        // models + known modes).
        let config = AgentSessionConfig {
            provider: "mock-acp".into(),
            cwd: "/tmp".into(),
            mode_id: Some("plan".into()),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        assert_eq!(
            session.get_current_mode().await.unwrap().as_deref(),
            Some("plan")
        );
        let catalog = client.fetch_catalog().await.unwrap();
        assert_eq!(
            catalog
                .modes
                .iter()
                .map(|m| m.id.as_str())
                .collect::<Vec<_>>(),
            vec!["build", "plan"]
        );
        assert_eq!(catalog.incomplete, Some(false));
        // Resume with a bad mode rejects against the known
        // advertised modes before spawning; a good mode
        // resumes through session/load and applies.
        let handle = PersistenceHandle {
            provider: "mock-acp".into(),
            session_id: "acp-sess-1".into(),
            native_handle: None,
            metadata: None,
        };
        let bad = AgentSessionConfig {
            mode_id: Some("paln".into()),
            ..config.clone()
        };
        let err = client.resume_session(&handle, &bad).await.err().unwrap();
        assert!(
            matches!(err, AgentsError::InvalidConfig(_))
                && err.to_string().contains("unknown mode 'paln'"),
            "{err:?}"
        );
        let resumed = client.resume_session(&handle, &config).await.unwrap();
        assert_eq!(
            resumed.get_current_mode().await.unwrap().as_deref(),
            Some("plan")
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn acp_resume_uses_session_load() {
        const MOCK_SCRIPT: &str = r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"protocolVersion\":1,\"agentCapabilities\":{\"loadSession\":true}}}"
      ;;
    *'"method":"session/load"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      case "$line" in
        *'"sessionId":"acp-sess-9"'*)
          printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{}}"
          ;;
        *)
          printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"error\":{\"code\":-32602,\"message\":\"unknown session\"}}"
          ;;
      esac
      ;;
  esac
done
"#;
        let dir = std::env::temp_dir().join(format!("agents-acp-resume-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "mock-acp.sh", MOCK_SCRIPT);
        let spec = AcpSpec {
            id: std::borrow::Cow::Borrowed("mock-acp"),
            label: std::borrow::Cow::Borrowed("Mock ACP"),
            binary: std::borrow::Cow::Borrowed("mock-acp"),
            args: vec![],
            env: HashMap::new(),
            extra_args: Vec::new(),
            models: Vec::new(),
            models_configured: false,
        };
        let client = AcpClient::with_binary(spec, script);
        let config = AgentSessionConfig {
            provider: "mock-acp".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let handle = PersistenceHandle {
            provider: "mock-acp".into(),
            session_id: "acp-sess-9".into(),
            native_handle: None,
            metadata: None,
        };
        let session = client.resume_session(&handle, &config).await.unwrap();
        assert_eq!(session.id().as_deref(), Some("acp-sess-9"));
        let bad = PersistenceHandle {
            session_id: "nope".into(),
            ..handle.clone()
        };
        let err = client.resume_session(&bad, &config).await.err().unwrap();
        assert!(err.is_stale_session_handle(), "{err}");
        // Foreign/blank handles are stale before any spawn.
        for bad in [
            PersistenceHandle {
                provider: "claude".into(),
                ..handle.clone()
            },
            PersistenceHandle {
                session_id: " ".into(),
                ..handle
            },
        ] {
            let err = client.resume_session(&bad, &config).await.err().unwrap();
            assert!(err.is_stale_session_handle(), "{bad:?}: {err:?}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn synthetic_catalog_model_not_sent_on_create_or_set_model() {
        // Choosing the synthetic `<id>-default` catalog model
        // means the agent's own default: apply_config and
        // set_model send no set_config_option for it (the
        // agent would reject the unknown value). The mock
        // logs set_config_option frames and answers them, so
        // a regression fails on the log instead of hanging.
        let dir = std::env::temp_dir().join(format!("agents-acp-synth-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let log = dir.join("mock.log");
        let script_text = format!(
            "#!/bin/sh\nwhile IFS= read -r line; do\n  id=$(printf '%s' \"$line\" | grep -o '\"id\":[0-9]*' | grep -o '[0-9]*')\n  case \"$line\" in\n    *'\"method\":\"initialize\"'*) printf '%s\\n' \"{{\\\"jsonrpc\\\":\\\"2.0\\\",\\\"id\\\":$id,\\\"result\\\":{{\\\"protocolVersion\\\":1,\\\"agentCapabilities\\\":{{}}}}}}\" ;;\n    *'\"method\":\"session/new\"'*) printf '%s\\n' \"{{\\\"jsonrpc\\\":\\\"2.0\\\",\\\"id\\\":$id,\\\"result\\\":{{\\\"sessionId\\\":\\\"acp-sess-1\\\"}}}}\" ;;\n    *'\"method\":\"session/set_config_option\"'*) printf '%s\\n' \"$line\" >> '{}'; printf '%s\\n' \"{{\\\"jsonrpc\\\":\\\"2.0\\\",\\\"id\\\":$id,\\\"result\\\":{{}}}}\" ;;\n  esac\ndone\n",
            log.display()
        );
        let script = crate::write_mock_script(&dir, "mock-acp.sh", &script_text);
        let spec = AcpSpec {
            id: std::borrow::Cow::Borrowed("mock-acp"),
            label: std::borrow::Cow::Borrowed("Mock ACP"),
            binary: std::borrow::Cow::Borrowed("mock-acp"),
            args: vec![],
            env: HashMap::new(),
            extra_args: Vec::new(),
            models: Vec::new(),
            models_configured: false,
        };
        let client = AcpClient::with_binary(spec, script);
        let catalog = client.fetch_catalog().await.unwrap();
        assert_eq!(catalog.models[0].id, "mock-acp-default");
        assert_eq!(catalog.incomplete, Some(true));
        let config = AgentSessionConfig {
            provider: "mock-acp".into(),
            cwd: "/tmp".into(),
            model: Some(catalog.models[0].id.clone()),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        session.set_model(Some("mock-acp-default")).await.unwrap();
        let logged = std::fs::read_to_string(&log).unwrap_or_default();
        assert!(!logged.contains("set_config_option"), "log: {logged}");
        assert!(!logged.contains("mock-acp-default"), "log: {logged}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn acp_set_config_option_requires_advertised_declared_and_verified() {
        // Model/mode mirror the thinking hardening: an
        // undeclared value refuses before anything is sent,
        // an empty set_config_option response is a failure
        // (never self-tracked as applied), and a response
        // reporting a different current value fails with
        // runtime info stamping the reported value. A clear
        // returns to the agent default learned on
        // session/new, and the catalog keeps flagging it.
        const MOCK_SCRIPT: &str = r#"#!/bin/sh
opts() {
  model=$(cat "$MOCK_LOG.model" 2>/dev/null || printf 'ultra/xxx')
  mode=$(cat "$MOCK_LOG.mode" 2>/dev/null || printf 'build')
  printf '[{"id":"model","category":"model","type":"select","currentValue":"%s","options":[{"value":"ultra/xxx","name":"XXX"},{"value":"ultra/yyy","name":"YYY"},{"value":"ultra/empty","name":"Empty"},{"value":"ultra/mismatch","name":"Mismatch"}]},{"id":"mode","category":"mode","type":"select","currentValue":"%s","options":[{"value":"build","name":"Build"},{"value":"plan","name":"Plan"},{"value":"empty","name":"Empty"}]}]' "$model" "$mode"
}
while IFS= read -r line; do
  id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"protocolVersion\":1,\"agentCapabilities\":{\"loadSession\":true}}}"
      ;;
    *'"method":"session/new"'*)
      printf 'ultra/xxx' > "$MOCK_LOG.model"
      printf 'build' > "$MOCK_LOG.mode"
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"sessionId\":\"acp-sess-1\",\"configOptions\":$(opts)}}"
      ;;
    *'"method":"session/load"'*)
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"configOptions\":$(opts)}}"
      ;;
    *'"method":"session/set_config_option"'*)
      printf '%s\n' "$line" >> "$MOCK_LOG"
      val=$(printf '%s' "$line" | sed -n 's/.*"value":"\([^"]*\)".*/\1/p')
      case "$val" in
        *empty*)
          printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{}}"
          ;;
        *mismatch*)
          printf 'ultra/xxx' > "$MOCK_LOG.model"
          printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"configOptions\":$(opts)}}"
          ;;
        *)
          case "$line" in
            *'"configId":"model"'*) printf '%s' "$val" > "$MOCK_LOG.model" ;;
            *'"configId":"mode"'*) printf '%s' "$val" > "$MOCK_LOG.mode" ;;
          esac
          printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"configOptions\":$(opts)}}"
          ;;
      esac
      ;;
  esac
done
"#;
        let dir = std::env::temp_dir().join(format!("agents-acp-verify-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "mock-acp.sh", MOCK_SCRIPT);
        let log = dir.join("mock.log");
        let spec = AcpSpec {
            id: std::borrow::Cow::Borrowed("mock-acp"),
            label: std::borrow::Cow::Borrowed("Mock ACP"),
            binary: std::borrow::Cow::Borrowed("mock-acp"),
            args: vec![],
            env: HashMap::from([("MOCK_LOG".to_string(), log.to_string_lossy().into_owned())]),
            extra_args: Vec::new(),
            models: Vec::new(),
            models_configured: false,
        };
        let client = AcpClient::with_binary(spec, script);
        let config = AgentSessionConfig {
            provider: "mock-acp".into(),
            cwd: "/tmp".into(),
            model: Some("ultra/yyy".into()),
            mode_id: Some("plan".into()),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        let runtime = session.get_runtime_info().await.unwrap();
        assert_eq!(runtime.model.as_deref(), Some("ultra/yyy"));
        assert_eq!(runtime.mode_id.as_deref(), Some("plan"));
        // Catalog default stays the session/new current
        // (ultra/xxx), not the live selection.
        let catalog = client.fetch_catalog().await.unwrap();
        let defaults: Vec<(&str, Option<bool>)> = catalog
            .models
            .iter()
            .map(|m| (m.id.as_str(), m.is_default))
            .collect();
        assert!(
            defaults.contains(&("ultra/xxx", Some(true))),
            "{defaults:?}"
        );
        assert!(
            defaults.contains(&("ultra/yyy", Some(false))),
            "{defaults:?}"
        );

        // Undeclared model refuses before sending.
        let sent = std::fs::read_to_string(&log).unwrap().lines().count();
        let err = session.set_model(Some("ultra/nope")).await.unwrap_err();
        assert!(
            matches!(err, AgentsError::InvalidConfig(_))
                && err.to_string().contains(
                    "unknown model 'ultra/nope' for provider 'mock-acp' \
                     (known: ultra/xxx, ultra/yyy, ultra/empty, ultra/mismatch)"
                ),
            "{err:?}"
        );
        assert_eq!(std::fs::read_to_string(&log).unwrap().lines().count(), sent);
        assert_eq!(
            session.get_runtime_info().await.unwrap().model.as_deref(),
            Some("ultra/yyy")
        );

        // Empty response: failure, current not self-tracked.
        let err = session.set_model(Some("ultra/empty")).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("did not apply model 'ultra/empty'")
                && err.to_string().contains("reported current: none"),
            "{err}"
        );
        assert_eq!(
            session.get_runtime_info().await.unwrap().model.as_deref(),
            Some("ultra/yyy")
        );
        let err = session.set_mode("empty").await.unwrap_err();
        assert!(
            err.to_string().contains("did not apply mode 'empty'"),
            "{err}"
        );
        assert_eq!(
            session.get_current_mode().await.unwrap().as_deref(),
            Some("plan")
        );

        // Mismatched response: failure, reported current adopted.
        let err = session.set_model(Some("ultra/mismatch")).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("did not apply model 'ultra/mismatch'")
                && err.to_string().contains("reported current: ultra/xxx"),
            "{err}"
        );
        assert_eq!(
            session.get_runtime_info().await.unwrap().model.as_deref(),
            Some("ultra/xxx")
        );

        // Clear (None and the synthetic id) returns to the
        // agent default live instead of stamping None.
        session.set_model(Some("ultra/yyy")).await.unwrap();
        session.set_model(None).await.unwrap();
        assert_eq!(
            session.get_runtime_info().await.unwrap().model.as_deref(),
            Some("ultra/xxx")
        );
        session.set_model(Some("ultra/yyy")).await.unwrap();
        session.set_model(Some("mock-acp-default")).await.unwrap();
        assert_eq!(
            session.get_runtime_info().await.unwrap().model.as_deref(),
            Some("ultra/xxx")
        );
        let logged = std::fs::read_to_string(&log).unwrap();
        assert!(
            logged.contains(r#""configId":"model","value":"ultra/xxx""#),
            "{logged}"
        );
        assert!(!logged.contains("mock-acp-default"), "{logged}");
        session.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn acp_unadvertised_model_and_mode_reject_without_sending() {
        // No model/mode select advertised: an explicit
        // model/mode at create or on the setters refuses
        // instead of sending blind to a configId the agent
        // never offered. A clear with nothing applied is
        // already the agent default and sends nothing.
        const MOCK_SCRIPT: &str = r#"#!/bin/sh
while IFS= read -r line; do
  id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"protocolVersion\":1,\"agentCapabilities\":{}}}"
      ;;
    *'"method":"session/new"'*)
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"sessionId\":\"acp-sess-1\"}}"
      ;;
    *'"method":"session/set_config_option"'*)
      printf '%s\n' "$line" >> "$MOCK_LOG"
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{}}"
      ;;
  esac
done
"#;
        let dir = std::env::temp_dir().join(format!("agents-acp-noopts-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "mock-acp.sh", MOCK_SCRIPT);
        let log = dir.join("mock.log");
        let spec = AcpSpec {
            id: std::borrow::Cow::Borrowed("mock-acp"),
            label: std::borrow::Cow::Borrowed("Mock ACP"),
            binary: std::borrow::Cow::Borrowed("mock-acp"),
            args: vec![],
            env: HashMap::from([("MOCK_LOG".to_string(), log.to_string_lossy().into_owned())]),
            extra_args: Vec::new(),
            models: Vec::new(),
            models_configured: false,
        };
        let client = AcpClient::with_binary(spec, script);
        for (config, needle) in [
            (
                AgentSessionConfig {
                    provider: "mock-acp".into(),
                    cwd: "/tmp".into(),
                    model: Some("m1".into()),
                    ..Default::default()
                },
                "does not advertise a model config option",
            ),
            (
                AgentSessionConfig {
                    provider: "mock-acp".into(),
                    cwd: "/tmp".into(),
                    mode_id: Some("plan".into()),
                    ..Default::default()
                },
                "does not advertise a mode config option",
            ),
        ] {
            let err = client.create_session(&config).await.err().unwrap();
            assert!(
                matches!(err, AgentsError::InvalidConfig(_)) && err.to_string().contains(needle),
                "{err:?}"
            );
        }
        let config = AgentSessionConfig {
            provider: "mock-acp".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        let err = session.set_model(Some("m1")).await.unwrap_err();
        assert!(
            err.to_string().contains("does not advertise a model"),
            "{err}"
        );
        let err = session.set_mode("plan").await.unwrap_err();
        assert!(
            err.to_string().contains("does not advertise a mode"),
            "{err}"
        );
        session.set_model(None).await.unwrap();
        assert_eq!(session.get_runtime_info().await.unwrap().model, None);
        let logged = std::fs::read_to_string(&log).unwrap_or_default();
        assert!(!logged.contains("set_config_option"), "{logged}");
        session.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn acp_configured_default_applies_and_unknown_default_clear_refuses() {
        // Configured catalog default: create with no model
        // and a live clear both land on it (verified), like
        // the other drivers. A resume-first client that
        // never learned the agent default refuses a live
        // clear instead of stamping None over the resumed
        // model.
        const MOCK_SCRIPT: &str = r#"#!/bin/sh
opts() {
  model=$(cat "$MOCK_LOG.model" 2>/dev/null || printf 'smart')
  printf '[{"id":"model","category":"model","type":"select","currentValue":"%s","options":[{"value":"fast","name":"Fast"},{"value":"smart","name":"Smart"}]},{"id":"mode","category":"mode","type":"select","currentValue":"build","options":[{"value":"build","name":"Build"}]}]' "$model"
}
while IFS= read -r line; do
  id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"protocolVersion\":1,\"agentCapabilities\":{\"loadSession\":true}}}"
      ;;
    *'"method":"session/new"'*)
      printf 'smart' > "$MOCK_LOG.model"
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"sessionId\":\"acp-sess-1\",\"configOptions\":$(opts)}}"
      ;;
    *'"method":"session/load"'*)
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"configOptions\":$(opts)}}"
      ;;
    *'"method":"session/set_config_option"'*)
      printf '%s\n' "$line" >> "$MOCK_LOG"
      val=$(printf '%s' "$line" | sed -n 's/.*"value":"\([^"]*\)".*/\1/p')
      printf '%s' "$val" > "$MOCK_LOG.model"
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"configOptions\":$(opts)}}"
      ;;
  esac
done
"#;
        let dir = std::env::temp_dir().join(format!("agents-acp-default-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "mock-acp.sh", MOCK_SCRIPT);
        let log = dir.join("mock.log");
        let mut fast = crate::common::model("mock-acp", "fast", "Fast");
        fast.is_default = Some(true);
        let spec = AcpSpec {
            id: std::borrow::Cow::Borrowed("mock-acp"),
            label: std::borrow::Cow::Borrowed("Mock ACP"),
            binary: std::borrow::Cow::Borrowed("mock-acp"),
            args: vec![],
            env: HashMap::from([("MOCK_LOG".to_string(), log.to_string_lossy().into_owned())]),
            extra_args: Vec::new(),
            models: vec![fast, crate::common::model("mock-acp", "smart", "Smart")],
            models_configured: true,
        };
        let client = AcpClient::with_binary(spec, script.clone());
        let config = AgentSessionConfig {
            provider: "mock-acp".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        let session = client.create_session(&config).await.unwrap();
        assert_eq!(
            session.get_runtime_info().await.unwrap().model.as_deref(),
            Some("fast"),
            "configured default applies at create"
        );
        session.set_model(Some("smart")).await.unwrap();
        session.set_model(None).await.unwrap();
        assert_eq!(
            session.get_runtime_info().await.unwrap().model.as_deref(),
            Some("fast"),
            "live clear returns to the configured default"
        );
        session.set_model(Some("smart")).await.unwrap();
        session.close().await.unwrap();

        // Resume-first, no configured models: default
        // unknown, resumed current is smart, clear refuses.
        let spec = AcpSpec {
            id: std::borrow::Cow::Borrowed("mock-acp"),
            label: std::borrow::Cow::Borrowed("Mock ACP"),
            binary: std::borrow::Cow::Borrowed("mock-acp"),
            args: vec![],
            env: HashMap::from([("MOCK_LOG".to_string(), log.to_string_lossy().into_owned())]),
            extra_args: Vec::new(),
            models: Vec::new(),
            models_configured: false,
        };
        let client = AcpClient::with_binary(spec, script);
        let handle = PersistenceHandle {
            provider: "mock-acp".into(),
            session_id: "acp-sess-1".into(),
            native_handle: None,
            metadata: None,
        };
        let resumed = client.resume_session(&handle, &config).await.unwrap();
        assert_eq!(
            resumed.get_runtime_info().await.unwrap().model.as_deref(),
            Some("smart")
        );
        let err = resumed.set_model(None).await.unwrap_err();
        assert!(
            matches!(err, AgentsError::InvalidConfig(_))
                && err.to_string().contains("model cannot be cleared")
                && err.to_string().contains("'smart'"),
            "{err:?}"
        );
        assert_eq!(
            resumed.get_runtime_info().await.unwrap().model.as_deref(),
            Some("smart")
        );
        resumed.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn acp_without_load_session_advertises_no_persistence_and_resume_is_stale() {
        // initialize advertises no loadSession: the session
        // must not claim persistence, and resume must refuse
        // typed-stale without attempting session/load.
        const MOCK_SCRIPT: &str = r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"protocolVersion\":1,\"agentCapabilities\":{}}}"
      ;;
    *'"method":"session/new"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"sessionId\":\"acp-sess-1\"}}"
      ;;
    *'"method":"session/load"'*)
      echo "session/load must not be attempted" >&2
      exit 1
      ;;
  esac
done
"#;
        let dir = std::env::temp_dir().join(format!("agents-acp-noload-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "mock-acp.sh", MOCK_SCRIPT);
        let spec = AcpSpec {
            id: std::borrow::Cow::Borrowed("mock-acp"),
            label: std::borrow::Cow::Borrowed("Mock ACP"),
            binary: std::borrow::Cow::Borrowed("mock-acp"),
            args: vec![],
            env: HashMap::new(),
            extra_args: Vec::new(),
            models: Vec::new(),
            models_configured: false,
        };
        let client = AcpClient::with_binary(spec, script);
        let config = AgentSessionConfig {
            provider: "mock-acp".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        // Pre-spawn snapshot: fork/http unknown, not
        // unsupported; persistence/dynamic modes unproven,
        // not claimed.
        assert_eq!(client.capabilities_snapshot().supports_fork_current, None);
        assert_eq!(
            client.capabilities_snapshot().supports_http_mcp_servers,
            None
        );
        assert!(!client.capabilities_snapshot().supports_session_persistence);
        assert!(!client.capabilities_snapshot().supports_dynamic_modes);
        let session = client.create_session(&config).await.unwrap();
        assert!(!session.capabilities().supports_session_persistence);
        assert_eq!(session.capabilities().supports_fork_current, Some(false));
        // No mode select advertised: no dynamic modes.
        assert!(!session.capabilities().supports_dynamic_modes);
        assert_eq!(
            session.capabilities().supports_http_mcp_servers,
            Some(false)
        );
        // Learned cache: provider.list now reports the truth.
        let snapshot = client.capabilities_snapshot();
        assert!(!snapshot.supports_session_persistence);
        assert!(!snapshot.supports_dynamic_modes);
        assert_eq!(snapshot.supports_http_mcp_servers, Some(false));
        assert_eq!(snapshot.supports_fork_current, Some(false));
        assert_eq!(snapshot.supports_rewind_conversation, Some(false));
        let handle = PersistenceHandle {
            provider: "mock-acp".into(),
            session_id: "acp-sess-1".into(),
            native_handle: None,
            metadata: None,
        };
        let err = client.resume_session(&handle, &config).await.err().unwrap();
        assert!(err.is_stale_session_handle(), "{err}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn acp_protocol_version_missing_invalid_unsupported_distinguished() {
        // Same strict shape as the plugin runtime check:
        // exactly integer 1; missing vs wrong-typed vs
        // unsupported integer are different errors, and a
        // wrong-typed value is described by type, never
        // echoed (it can be arbitrarily large).
        assert!(validate_acp_protocol_version("p", &json!({"protocolVersion": 1})).is_ok());
        let missing = validate_acp_protocol_version("p", &json!({})).unwrap_err();
        assert!(
            missing.to_string().contains("missing required"),
            "{missing}"
        );
        for bad in [
            json!("1"),
            json!(1.0),
            json!(null),
            json!(-1),
            json!(true),
            json!([]),
            json!({}),
        ] {
            let err =
                validate_acp_protocol_version("p", &json!({"protocolVersion": bad})).unwrap_err();
            assert!(err.to_string().contains("must be the integer 1"), "{err}");
        }
        let huge = "x".repeat(100_000);
        let err =
            validate_acp_protocol_version("p", &json!({"protocolVersion": huge})).unwrap_err();
        assert!(!err.to_string().contains(&huge), "value echoed: {err}");
        for version in [0, 2] {
            let err = validate_acp_protocol_version("p", &json!({"protocolVersion": version}))
                .unwrap_err();
            assert!(err.to_string().contains("unsupported"), "{err}");
            assert!(!err.is_stale_session_handle(), "{err}");
        }
    }

    #[tokio::test]
    async fn acp_initialize_protocol_version_refused_before_session_new() {
        // A missing/wrong-typed/unsupported protocolVersion
        // refuses create (and resume, never as a stale
        // handle the core would mask with a fresh session)
        // before session/new or session/load is sent.
        const MOCK_SCRIPT: &str = r#"#!/usr/bin/env python3
import sys, json, os
for line in sys.stdin:
    msg = json.loads(line)
    with open(os.environ["MOCK_LOG"], "a") as log:
        log.write(msg.get("method", "") + "\n")
    if msg.get("method") == "initialize":
        print('{"jsonrpc":"2.0","id":%d,"result":{%s"agentCapabilities":{"loadSession":true}}}' % (msg["id"], os.environ.get("MOCK_PV", "")), flush=True)
    else:
        print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": {"sessionId": "acp-sess-1"}}), flush=True)
"#;
        let dir = tempfile::tempdir().unwrap();
        let script = crate::write_mock_script(dir.path(), "mock-acp.py", MOCK_SCRIPT);
        let config = AgentSessionConfig {
            provider: "mock-acp".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        for (fragment, expected) in [
            ("", "missing required"),
            (r#""protocolVersion":"1","#, "must be the integer 1"),
            (r#""protocolVersion":1.0,"#, "must be the integer 1"),
            (r#""protocolVersion":0,"#, "unsupported"),
            (r#""protocolVersion":2,"#, "unsupported"),
        ] {
            let log = dir.path().join("mock.log");
            let _ = std::fs::remove_file(&log);
            let spec = AcpSpec {
                id: std::borrow::Cow::Borrowed("mock-acp"),
                label: std::borrow::Cow::Borrowed("Mock ACP"),
                binary: std::borrow::Cow::Borrowed("mock-acp"),
                args: vec![],
                env: HashMap::from([
                    ("MOCK_LOG".to_string(), log.to_string_lossy().into_owned()),
                    ("MOCK_PV".to_string(), fragment.to_string()),
                ]),
                extra_args: Vec::new(),
                models: Vec::new(),
                models_configured: false,
            };
            let client = AcpClient::with_binary(spec, script.clone());
            let err = client.create_session(&config).await.err().unwrap();
            assert!(
                err.to_string().contains(expected) && !err.is_stale_session_handle(),
                "{fragment}: {err:?}"
            );
            let logged = std::fs::read_to_string(&log).unwrap();
            assert!(logged.contains("initialize"), "{logged}");
            assert!(!logged.contains("session/new"), "{logged}");
            // Resume refuses the same way, not stale.
            let handle = PersistenceHandle {
                provider: "mock-acp".into(),
                session_id: "acp-sess-1".into(),
                native_handle: None,
                metadata: None,
            };
            let err = client.resume_session(&handle, &config).await.err().unwrap();
            assert!(
                err.to_string().contains(expected) && !err.is_stale_session_handle(),
                "resume {fragment}: {err:?}"
            );
            let logged = std::fs::read_to_string(&log).unwrap();
            assert!(!logged.contains("session/load"), "{logged}");
        }
    }

    #[tokio::test]
    async fn acp_mcp_capabilities_gate_transports_and_dynamic_modes() {
        // mcpCapabilities.http/.sse learned at initialize:
        // unadvertised http/sse reject at create/resume
        // before session/new/session/load (pre-spawn
        // unknown passes validate, learned rejects there
        // too), stdio always passes, supportsHttpMcpServers
        // is None pre-spawn and the learned bool after, and
        // supportsDynamicModes is false pre-spawn and on a
        // session with no mode select, true only when the
        // session advertises one (including a mid-session
        // config_option_update adding/removing it).
        use agents_core::provider::McpServerConfig;
        const MOCK_SCRIPT: &str = r#"#!/usr/bin/env python3
import sys, json, os
caps = json.loads(os.environ.get("MOCK_CAPS", "{}"))
mode = os.environ.get("MOCK_MODE") == "1"
for line in sys.stdin:
    msg = json.loads(line)
    method = msg.get("method", "")
    with open(os.environ["MOCK_LOG"], "a") as log:
        log.write(method + "\n")
    if method == "initialize":
        result = {"protocolVersion": 1, "agentCapabilities": caps}
    elif method in ("session/new", "session/load"):
        result = {"sessionId": "acp-sess-1"}
        if mode:
            result["configOptions"] = [{"id": "mode", "category": "mode", "type": "select", "currentValue": "build", "options": [{"value": "build", "name": "Build"}, {"value": "plan", "name": "Plan"}]}]
    elif method == "session/prompt":
        text = msg["params"]["prompt"][0]["text"]
        if "add-mode" in text:
            options = [{"id": "mode", "category": "mode", "type": "select", "currentValue": "build", "options": [{"value": "build", "name": "Build"}]}]
            print(json.dumps({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": "acp-sess-1", "update": {"sessionUpdate": "config_option_update", "configOptions": options}}}), flush=True)
        if "remove-mode" in text:
            options = [{"id": "model", "category": "model", "type": "select", "currentValue": "m1", "options": [{"value": "m1", "name": "M1"}]}]
            print(json.dumps({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": "acp-sess-1", "update": {"sessionUpdate": "config_option_update", "configOptions": options}}}), flush=True)
        result = {"stopReason": "end_turn"}
    else:
        result = {}
    print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": result}), flush=True)
"#;
        let dir = tempfile::tempdir().unwrap();
        let script = crate::write_mock_script(dir.path(), "mock-acp.py", MOCK_SCRIPT);
        let servers = |kind: &str| {
            HashMap::from([(
                "docs".to_string(),
                match kind {
                    "http" => McpServerConfig::Http {
                        url: "https://example.invalid/mcp?token=secret-url".into(),
                        headers: Some(HashMap::from([(
                            "Authorization".to_string(),
                            "Bearer secret-header".to_string(),
                        )])),
                        always_load: None,
                    },
                    "sse" => McpServerConfig::Sse {
                        url: "https://example.invalid/sse".into(),
                        headers: None,
                        always_load: None,
                    },
                    _ => McpServerConfig::Stdio {
                        command: "docs-mcp".into(),
                        args: None,
                        env: None,
                        always_load: None,
                    },
                },
            )])
        };
        let config = |kind: &str| AgentSessionConfig {
            provider: "mock-acp".into(),
            cwd: "/tmp".into(),
            mcp_servers: Some(servers(kind)),
            ..Default::default()
        };
        let handle = PersistenceHandle {
            provider: "mock-acp".into(),
            session_id: "acp-sess-1".into(),
            native_handle: None,
            metadata: None,
        };
        let make_client = |caps: &str, mode: bool, log: &std::path::Path| {
            let spec = AcpSpec {
                id: std::borrow::Cow::Borrowed("mock-acp"),
                label: std::borrow::Cow::Borrowed("Mock ACP"),
                binary: std::borrow::Cow::Borrowed("mock-acp"),
                args: vec![],
                env: HashMap::from([
                    ("MOCK_LOG".to_string(), log.to_string_lossy().into_owned()),
                    ("MOCK_CAPS".to_string(), caps.to_string()),
                    (
                        "MOCK_MODE".to_string(),
                        if mode { "1" } else { "0" }.to_string(),
                    ),
                ]),
                extra_args: Vec::new(),
                models: Vec::new(),
                models_configured: false,
            };
            AcpClient::with_binary(spec, script.clone())
        };

        // No mcpCapabilities, no mode select.
        let log = dir.path().join("none.log");
        let client = make_client(r#"{"loadSession":true}"#, false, &log);
        let snapshot = client.capabilities_snapshot();
        assert_eq!(snapshot.supports_http_mcp_servers, None);
        assert!(!snapshot.supports_dynamic_modes, "pre-spawn unproven");
        // Pre-spawn unknown: validate passes http/sse.
        assert!(client.validate_mcp_servers(Some(&servers("http"))).is_ok());
        assert!(client.validate_mcp_servers(Some(&servers("sse"))).is_ok());
        let err = client.create_session(&config("http")).await.err().unwrap();
        assert!(
            matches!(err, AgentsError::InvalidConfig(_))
                && err.to_string().contains(r#"mcpServers["docs"].type"#)
                && err.to_string().contains("mcpCapabilities.http")
                && !err.to_string().contains("secret"),
            "{err:?}"
        );
        let logged = std::fs::read_to_string(&log).unwrap();
        assert!(logged.contains("initialize"), "{logged}");
        assert!(!logged.contains("session/new"), "{logged}");
        // Learned: snapshot + pre-spawn validate now reject.
        let snapshot = client.capabilities_snapshot();
        assert_eq!(snapshot.supports_http_mcp_servers, Some(false));
        assert!(!snapshot.supports_dynamic_modes);
        for kind in ["http", "sse"] {
            let err = client
                .validate_mcp_servers(Some(&servers(kind)))
                .unwrap_err();
            assert!(
                err.to_string().contains(&format!("mcpCapabilities.{kind}")),
                "{kind}: {err}"
            );
        }
        assert!(client.validate_mcp_servers(Some(&servers("stdio"))).is_ok());
        // Stdio creates; no mode select -> no dynamic modes.
        let session = client.create_session(&config("stdio")).await.unwrap();
        assert_eq!(
            session.capabilities().supports_http_mcp_servers,
            Some(false)
        );
        assert!(!session.capabilities().supports_dynamic_modes);
        assert!(!client.capabilities_snapshot().supports_dynamic_modes);
        // Resume with sse rejects before session/load.
        let err = client
            .resume_session(&handle, &config("sse"))
            .await
            .err()
            .unwrap();
        assert!(
            matches!(err, AgentsError::InvalidConfig(_))
                && err.to_string().contains("mcpCapabilities.sse")
                && !err.is_stale_session_handle(),
            "{err:?}"
        );
        let logged = std::fs::read_to_string(&log).unwrap();
        assert!(!logged.contains("session/load"), "{logged}");
        // Mid-session config_option_update adds, then
        // removes, the mode select: session + snapshot
        // dynamic modes follow the advertised truth.
        let (tx, _rx) = agents_core::agent_event_channel();
        session.run("add-mode please", &tx).await.unwrap();
        assert!(session.capabilities().supports_dynamic_modes);
        assert!(client.capabilities_snapshot().supports_dynamic_modes);
        let (tx, _rx) = agents_core::agent_event_channel();
        session.run("remove-mode please", &tx).await.unwrap();
        assert!(!session.capabilities().supports_dynamic_modes);
        assert!(!client.capabilities_snapshot().supports_dynamic_modes);
        session.close().await.unwrap();
        let resumed = client
            .resume_session(&handle, &config("stdio"))
            .await
            .unwrap();
        assert!(!resumed.capabilities().supports_dynamic_modes);
        resumed.close().await.unwrap();

        // http advertised, sse not; mode select advertised.
        let log = dir.path().join("http.log");
        let client = make_client(
            r#"{"loadSession":true,"mcpCapabilities":{"http":true,"sse":false}}"#,
            true,
            &log,
        );
        let session = client.create_session(&config("http")).await.unwrap();
        assert_eq!(session.capabilities().supports_http_mcp_servers, Some(true));
        assert!(session.capabilities().supports_dynamic_modes);
        let snapshot = client.capabilities_snapshot();
        assert_eq!(snapshot.supports_http_mcp_servers, Some(true));
        assert!(snapshot.supports_dynamic_modes);
        session.close().await.unwrap();
        let err = client.create_session(&config("sse")).await.err().unwrap();
        assert!(err.to_string().contains("mcpCapabilities.sse"), "{err}");
        let resumed = client
            .resume_session(&handle, &config("http"))
            .await
            .unwrap();
        assert!(resumed.capabilities().supports_dynamic_modes);
        resumed.close().await.unwrap();

        // sse-only: transports are independent, and the
        // http flag reports the http answer, not sse's.
        let log = dir.path().join("sse.log");
        let client = make_client(
            r#"{"loadSession":true,"mcpCapabilities":{"sse":true}}"#,
            false,
            &log,
        );
        let session = client.create_session(&config("sse")).await.unwrap();
        assert_eq!(
            session.capabilities().supports_http_mcp_servers,
            Some(false)
        );
        session.close().await.unwrap();
        let err = client
            .resume_session(&handle, &config("http"))
            .await
            .err()
            .unwrap();
        assert!(err.to_string().contains("mcpCapabilities.http"), "{err}");
    }

    #[tokio::test]
    async fn acp_idle_flood_bounded_then_turn_completes() {
        // After session/new the agent floods session/update
        // notifications while idle — more than both bounded
        // channels (JSON-RPC + ACP forwarder) can hold. The
        // queues must backpressure instead of accumulating, and
        // the next turn must drain the backlog and complete with
        // its prompt response intact.
        const MOCK_SCRIPT: &str = r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"protocolVersion\":1}}"
      ;;
    *'"method":"session/new"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"sessionId\":\"acp-flood-1\"}}"
      i=0
      while [ $i -lt 3000 ]; do
        printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-flood-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"x"}}}}'
        i=$((i+1))
      done
      ;;
    *'"method":"session/prompt"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-flood-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"done"}}}}'
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"stopReason\":\"end_turn\"}}"
      ;;
  esac
done
"#;
        let dir = std::env::temp_dir().join(format!("agents-acp-flood-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = crate::write_mock_script(&dir, "mock-acp.sh", MOCK_SCRIPT);
        let spec = AcpSpec {
            id: std::borrow::Cow::Borrowed("mock-acp"),
            label: std::borrow::Cow::Borrowed("Mock ACP"),
            binary: std::borrow::Cow::Borrowed("mock-acp"),
            args: vec![],
            env: HashMap::new(),
            extra_args: Vec::new(),
            models: Vec::new(),
            models_configured: false,
        };
        let client = AcpClient::with_binary(spec, script);
        let config = AgentSessionConfig {
            provider: "mock-acp".into(),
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
        let (tx, mut rx) = agents_core::agent_event_channel();
        let collector = tokio::spawn(async move {
            let mut timelines = 0usize;
            let mut completed = false;
            while let Some(event) = rx.recv().await {
                match event {
                    AgentStreamEvent::Timeline { .. } => timelines += 1,
                    AgentStreamEvent::TurnCompleted { .. } => completed = true,
                    _ => {}
                }
            }
            (timelines, completed)
        });
        let result =
            tokio::time::timeout(std::time::Duration::from_secs(15), session.run("hi", &tx))
                .await
                .expect("turn after idle flood must not hang")
                .unwrap();
        assert!(!result.canceled);
        assert!(
            result.final_text.len() > 2000,
            "{}",
            result.final_text.len()
        );
        assert!(
            result.final_text.ends_with("done"),
            "{}",
            &result.final_text[result.final_text.len() - 16..]
        );
        drop(tx);
        let (timelines, completed) = collector.await.unwrap();
        assert!(timelines > 2000, "{timelines}");
        assert!(completed);
        session.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn acp_permission_requests_capped_and_excess_cancelled() {
        // The agent asks for permission 70 times in one turn.
        // Only MAX_PENDING_PERMISSIONS may be stored/surfaced;
        // the excess are answered `cancelled` immediately (the
        // script logs answers so the test can count them) and
        // the turn still completes.
        let dir = std::env::temp_dir().join(format!("agents-acp-permcap-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let answers = dir.join("answers.log");
        let script_body = format!(
            r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"protocolVersion\":1}}}}"
      ;;
    *'"method":"session/new"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"sessionId\":\"acp-perm-1\"}}}}"
      ;;
    *'"method":"session/prompt"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      i=0
      while [ $i -lt 70 ]; do
        printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$((1000+i)),\"method\":\"session/request_permission\",\"params\":{{\"sessionId\":\"acp-perm-1\",\"toolCall\":{{\"toolCallId\":\"tc$i\",\"title\":\"Edit\"}},\"options\":[{{\"optionId\":\"once\",\"kind\":\"allow_once\",\"name\":\"Allow once\"}}]}}}}"
        i=$((i+1))
      done
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
      ;;
    *'"outcome":"cancelled"'*)
      echo cancelled >> '{}'
      ;;
  esac
done
"#,
            answers.display()
        );
        let script = crate::write_mock_script(&dir, "mock-acp.sh", &script_body);
        let spec = AcpSpec {
            id: std::borrow::Cow::Borrowed("mock-acp"),
            label: std::borrow::Cow::Borrowed("Mock ACP"),
            binary: std::borrow::Cow::Borrowed("mock-acp"),
            args: vec![],
            env: HashMap::new(),
            extra_args: Vec::new(),
            models: Vec::new(),
            models_configured: false,
        };
        let client = AcpClient::with_binary(spec, script);
        let config = AgentSessionConfig {
            provider: "mock-acp".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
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
        assert_eq!(requested, agents_core::MAX_PENDING_PERMISSIONS);
        // Turn end clears stale pending permissions and answers
        // them cancelled, so none remain answerable afterwards.
        assert!(session.get_pending_permissions().is_empty());
        // All 70 were answered cancelled: the excess over the
        // cap immediately, the stored cap at turn end. Poll
        // briefly for the script to log them.
        let mut cancelled = 0usize;
        for _ in 0..50 {
            cancelled = std::fs::read_to_string(&answers)
                .map(|text| text.lines().count())
                .unwrap_or(0);
            if cancelled >= 70 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert_eq!(cancelled, 70);
        session.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn oversize_session_and_permission_ids_refused() {
        // Byte cap beside the count cap: a 100 KiB sessionId
        // refuses creation instead of being retained/persisted
        // and echoed in every session/* request, and a 100 KiB
        // permission request id is answered `cancelled` at
        // once instead of being stored/surfaced x64.
        let spec = || AcpSpec {
            id: std::borrow::Cow::Borrowed("mock-acp"),
            label: std::borrow::Cow::Borrowed("Mock ACP"),
            binary: std::borrow::Cow::Borrowed("mock-acp"),
            args: vec![],
            env: HashMap::new(),
            extra_args: Vec::new(),
            models: Vec::new(),
            models_configured: false,
        };
        let config = AgentSessionConfig {
            provider: "mock-acp".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        };
        // Oversize session/new id.
        let dir = tempfile::tempdir().unwrap();
        let script_body = r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"protocolVersion\":1}}"
      ;;
    *'"method":"session/new"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      awk -v id="$id" 'BEGIN { printf "{\"jsonrpc\":\"2.0\",\"id\":%s,\"result\":{\"sessionId\":\"", id; for (i = 0; i < 102400; i++) printf "x"; printf "\"}}\n" }'
      ;;
  esac
done
"#;
        let script = crate::write_mock_script(dir.path(), "mock-acp.sh", script_body);
        let client = AcpClient::with_binary(spec(), script);
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(15),
            client.create_session(&config),
        )
        .await
        .expect("oversize create must settle bounded")
        .err()
        .expect("oversize sessionId created a session");
        assert!(
            err.to_string()
                .contains("ACP session/new sessionId exceeds the 8192 byte provider id cap"),
            "{err}"
        );
        assert!(err.to_string().len() < 256, "value echoed: {err}");
        // Oversize permission request id.
        let dir = tempfile::tempdir().unwrap();
        let answers = dir.path().join("answers.log");
        let script_body = format!(
            r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"protocolVersion\":1}}}}"
      ;;
    *'"method":"session/new"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"sessionId\":\"acp-perm-1\"}}}}"
      ;;
    *'"method":"session/prompt"'*)
      id=$(printf '%s' "$line" | grep -o '"id":[0-9]*' | grep -o '[0-9]*')
      awk 'BEGIN {{ printf "{{\"jsonrpc\":\"2.0\",\"id\":\""; for (i = 0; i < 102400; i++) printf "x"; printf "\",\"method\":\"session/request_permission\",\"params\":{{\"sessionId\":\"acp-perm-1\",\"toolCall\":{{\"toolCallId\":\"tc1\",\"title\":\"Edit\"}},\"options\":[{{\"optionId\":\"once\",\"kind\":\"allow_once\",\"name\":\"Allow once\"}}]}}}}\n" }}'
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
      ;;
    *'"outcome":"cancelled"'*)
      echo cancelled >> '{}'
      ;;
  esac
done
"#,
            answers.display()
        );
        let script = crate::write_mock_script(dir.path(), "mock-acp.sh", &script_body);
        let client = AcpClient::with_binary(spec(), script);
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
        assert_eq!(requested, 0, "oversize permission id surfaced");
        assert!(session.get_pending_permissions().is_empty());
        let mut cancelled = 0usize;
        for _ in 0..50 {
            cancelled = std::fs::read_to_string(&answers)
                .map(|text| text.lines().count())
                .unwrap_or(0);
            if cancelled >= 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert_eq!(cancelled, 1, "oversize permission not cancelled at once");
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn abort_run_marks_session_dead_and_clears_pending() {
        // Aborting the turn future dropped the incoming
        // receiver: slot empty forever, pending permissions
        // stale, later turns refused as already-running.
        // The receiver guard marks the session dead instead.
        let dir = tempfile::tempdir().unwrap();
        let script = crate::write_mock_script(dir.path(), "fake", "#!/bin/sh\ncat >/dev/null\n");
        let (transport, incoming) = JsonRpcTransport::spawn(&script, &[], "/tmp", "acp-test")
            .await
            .unwrap();
        let session = Arc::new(AcpSession {
            provider: "cursor".into(),
            session_id: "ses_1".into(),
            transport: Arc::new(AcpTransport { inner: transport }),
            incoming: Arc::new(Mutex::new(Some(incoming))),
            cancelled: AtomicBool::new(false),
            interrupt_epoch: crate::common::InterruptEpoch::new(),
            cancel_notified: AtomicBool::new(false),
            closed: Arc::new(AtomicBool::new(false)),
            supports_close: false,
            supports_fork: false,
            config_options: Mutex::new(Vec::new()),
            catalog_cache: Arc::new(Mutex::new(None)),
            learned_capabilities: Arc::new(Mutex::new(None)),
            synthetic_model: None,
            default_model: None,
            capabilities: acp_capabilities(true, None, None, false),
            capabilities_dynamic_modes: acp_capabilities(true, None, None, true),
            dynamic_modes: AtomicBool::new(false),
            pending_permissions: Arc::new(Mutex::new(vec![AgentPermissionRequest {
                id: "77".into(),
                provider: "cursor".into(),
                name: "Bash".into(),
                kind: "tool".into(),
                title: None,
                description: None,
                input: None,
                detail: None,
            }])),
            cancel_grace: std::time::Duration::from_secs(30),
            server_requests: crate::common::PendingPermissions::from_map(HashMap::from([(
                "77".to_string(),
                (json!(77), Vec::new()),
            )])),
            turn_counter: AtomicU64::new(0),
        });
        let (tx, _rx) = agents_core::agent_event_channel();
        let run_session = session.clone();
        let task = tokio::spawn(async move { run_session.run("hi", &tx).await });
        crate::wait_until(|| session.is_turn_active(), "turn never became active").await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(session.is_dead(), "aborted session not marked dead");
        assert!(!session.is_turn_active());
        assert!(session.get_pending_permissions().is_empty());
        assert!(session.server_requests.is_empty());
        let (tx, _rx) = agents_core::agent_event_channel();
        let err = session.run("again", &tx).await.unwrap_err();
        assert!(err.to_string().contains("closed"), "{err}");
    }
}
