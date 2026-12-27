//! Built-in provider registry: mock + CLI providers + ACP providers,
//! plus custom providers from `agents.providers` in config.json.

use crate::acp::{builtin_acp_specs, AcpClient, AcpSpec};
use crate::claude::ClaudeClient;
use crate::cli::{builtin_specs, CliProviderClient, ProviderSpec};
use crate::codex::CodexClient;
use crate::mock::MockClient;
use crate::opencode::OpenCodeClient;
use crate::pi::PiClient;
use agents_core::provider::AgentModelDefinition;
use agents_core::{
    provider_config_fingerprint, provider_override_no_consumer_fields, ProviderDiagnostic,
    ProviderMetadata, ProviderOverride, ProviderRegistry,
};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub const MAX_PROVIDER_OVERRIDES: usize = 256;
pub const MAX_PROVIDER_ID_CHARS: usize = 64;

fn valid_custom_id(id: &str) -> bool {
    if id.chars().count() > MAX_PROVIDER_ID_CHARS {
        return false;
    }
    let mut chars = id.chars();
    matches!(chars.next(), Some(c) if c.is_ascii_lowercase())
        && id
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

/// Resolve a provider override's launch env: explicit `env`
/// entries plus `envPassThrough` names read from the daemon
/// environment. Pass-through is the only way a secret-looking
/// variable (custom `*_API_KEY`/`*_TOKEN` names are stripped
/// from provider children by default) reaches this provider's
/// child, and only this provider's. Daemon secrets are refused
/// even when declared; an explicit `env` entry wins over a
/// pass-through of the same name; a missing variable is skipped,
/// never invented. Resolution is silent: registry construction
/// runs on every CLI invocation, so warning here spammed every
/// command. Undelivered names surface where relevant instead —
/// `provider doctor` (missing_env_pass_through) and one warning
/// per provider at daemon startup.
fn resolved_env(over: &ProviderOverride) -> HashMap<String, String> {
    resolved_env_from(over, |name| std::env::var(name).ok())
}

fn env_pass_through_name_valid(name: &str) -> bool {
    !name.is_empty()
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !name.chars().next().is_some_and(|c| c.is_ascii_digit())
}

/// Daemon/operator secrets are refused even when declared:
/// pass-through is for the provider's own key, not the daemon
/// password, forge tokens, agent sockets, or database/cloud
/// credentials.
fn env_pass_through_refused(name: &str) -> bool {
    // Prefix refusals compare borrowed: uppercasing first
    // cloned a config-supplied name of any length just to
    // check four/five bytes. Exact-name refusals only need
    // the uppercase copy when the name is short enough to
    // match one (`GOOGLE_APPLICATION_CREDENTIALS` is the
    // longest candidate).
    if name
        .get(..4)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("AWS_"))
        || name
            .get(..6)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("AZURE_"))
    {
        return true;
    }
    if name.len() > "GOOGLE_APPLICATION_CREDENTIALS".len() {
        return false;
    }
    let upper = name.to_ascii_uppercase();
    agents_core::SECRET_ENV_KEYS.contains(&upper.as_str())
        || matches!(
            upper.as_str(),
            "SSH_AUTH_SOCK"
                | "GPG_AGENT_INFO"
                | "GOOGLE_APPLICATION_CREDENTIALS"
                | "DATABASE_URL"
                | "REDIS_URL"
                | "MONGODB_URI"
                | "AMQP_URL"
        )
}

/// Retained-name cap for [`MissingEnvPassThrough`]: the
/// declared list is config data of any length, and every
/// consumer (doctor JSON, daemon warning) is a diagnosis
/// surface, not a dump of the config back at the operator.
pub const MAX_MISSING_ENV_PASS_THROUGH: usize = 64;

/// `envPassThrough` names that will NOT reach the provider
/// child: the first [`MAX_MISSING_ENV_PASS_THROUGH`] distinct
/// missing names in config order, plus the full distinct
/// `total` so callers can say how many more there are
/// without retaining (or echoing) them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MissingEnvPassThrough {
    pub names: Vec<String>,
    pub total: usize,
}

impl MissingEnvPassThrough {
    pub fn is_empty(&self) -> bool {
        self.total == 0
    }

    /// Missing names past the retained cap.
    pub fn hidden(&self) -> usize {
        self.total.saturating_sub(self.names.len())
    }
}

/// `envPassThrough` names that will NOT reach the provider
/// child with a usable value: invalid names, refused daemon
/// secrets, and names unset or empty in this process's
/// environment. An explicit non-empty `env` entry of the same
/// name wins (the child receives that value), so it is not
/// missing. `provider doctor` reports these instead of
/// calling a provider `ok` whose key never arrives.
pub fn missing_env_pass_through(over: &ProviderOverride) -> MissingEnvPassThrough {
    missing_env_pass_through_from(over, |name| std::env::var(name).ok())
}

fn missing_env_pass_through_from(
    over: &ProviderOverride,
    lookup: impl Fn(&str) -> Option<String>,
) -> MissingEnvPassThrough {
    let mut missing = MissingEnvPassThrough::default();
    // Borrowed dedup and counting: a long envPassThrough
    // list must not make the contains scan quadratic, clone
    // per name, or retain past the cap — only the retained
    // names are cloned, the rest are counted from the
    // borrowed set.
    let mut seen: HashSet<&str> = HashSet::new();
    for name in &over.env_pass_through {
        if !seen.insert(name.as_str()) {
            continue;
        }
        let delivered = match over.env.get(name) {
            Some(value) => !value.is_empty(),
            None => {
                env_pass_through_name_valid(name)
                    && !env_pass_through_refused(name)
                    && lookup(name).is_some_and(|value| !value.is_empty())
            }
        };
        if !delivered {
            missing.total += 1;
            if missing.names.len() < MAX_MISSING_ENV_PASS_THROUGH {
                missing.names.push(name.clone());
            }
        }
    }
    missing
}

/// The override ids registry construction considers: the
/// lexicographically smallest [`MAX_PROVIDER_OVERRIDES`]
/// configured ids, sorted. Excess entries are not
/// registered (and a built-in past the cut keeps its
/// defaults), so startup warnings must select through here
/// too instead of warning about entries that never took
/// effect. Partition instead of sorting every configured
/// id: after `select_nth_unstable(255)` the first 256 slots
/// hold exactly the smallest 256 ids (keys are unique), so
/// truncating and sorting only that prefix preserves the
/// selection and registration order.
pub fn selected_provider_override_ids(
    overrides: &HashMap<String, ProviderOverride>,
) -> Vec<&String> {
    let mut ids: Vec<&String> = overrides.keys().collect();
    if ids.len() > MAX_PROVIDER_OVERRIDES {
        ids.select_nth_unstable(MAX_PROVIDER_OVERRIDES - 1);
        ids.truncate(MAX_PROVIDER_OVERRIDES);
    }
    ids.sort();
    ids
}

fn resolved_env_from(
    over: &ProviderOverride,
    lookup: impl Fn(&str) -> Option<String>,
) -> HashMap<String, String> {
    let mut env = over.env.clone();
    for name in &over.env_pass_through {
        if !env_pass_through_name_valid(name) || env_pass_through_refused(name) {
            continue;
        }
        if env.contains_key(name) {
            continue;
        }
        if let Some(value) = lookup(name) {
            env.insert(name.clone(), value);
        }
    }
    env
}

fn metadata(over: &ProviderOverride, label: &str) -> ProviderMetadata {
    ProviderMetadata {
        label: Some(over.label.clone().unwrap_or_else(|| label.to_string())),
        description: over.description.clone(),
        order: over.order,
    }
}

/// Record why an `agents.providers` entry was not registered as
/// written. Diagnostics surface in the daemon log and as the
/// provider's `error` in `provider ls` / `provider.list`; the
/// entry is never silently dropped. Built-ins register first,
/// so a broken entry for a built-in id (typo `enable: false`,
/// unknown `extends`, `extends: "omp"`, empty `command`, …)
/// unregisters that built-in before the diagnostic is recorded:
/// the provider lists unavailable with its `error` and cannot
/// run with default settings the config never asked for
/// (docs/custom-providers.md). The built-in's label carries
/// into the diagnostic when the entry sets none.
fn diagnostic(registry: &mut ProviderRegistry, id: &str, over: &ProviderOverride, error: String) {
    let existing = registry.metadata(id).cloned();
    registry.unregister(id);
    // Bound + sanitize centrally: diagnostics are logged
    // verbatim at daemon/MCP startup and carried in
    // provider listings, and every field here is config
    // data (a hostile id/label/error echo must not inject
    // terminal escapes or build a megabyte log line).
    let capped =
        |value: &str, max: usize| agents_text::log_sanitize::sanitize_log_field_capped(value, max);
    registry.add_diagnostic(ProviderDiagnostic {
        provider: capped(&id.chars().take(64).collect::<String>(), 256),
        error: capped(&error, 2048),
        label: over
            .label
            .as_deref()
            .map(|label| capped(label, 512))
            .or_else(|| {
                existing
                    .as_ref()
                    .and_then(|m| m.label.as_deref())
                    .map(|label| capped(label, 512))
            }),
        description: over
            .description
            .as_deref()
            .map(|description| capped(description, 512))
            .or_else(|| {
                existing
                    .as_ref()
                    .and_then(|m| m.description.as_deref())
                    .map(|description| capped(description, 512))
            }),
        order: over
            .order
            .or_else(|| existing.as_ref().and_then(|m| m.order)),
    });
}

/// Validate the configured catalog (`models` /
/// `additionalModels`) before it publishes: a blank or
/// duplicate model id, more than one `isDefault: true` in
/// one list, or a blank/duplicate `thinkingOptions` id on a
/// model is a config error the entry diagnoses on (listing
/// unavailable) instead of publishing a catalog whose
/// default/selection semantics are ambiguous — a blank id
/// can never be selected, a duplicate shadows its twin in
/// every id lookup, and two defaults leave the effective
/// default to whichever lookup runs first. Duplicates
/// across the two lists are the documented
/// `additionalModels` merge (same id updates in place), and
/// an `additionalModels` default overriding the `models`
/// default is likewise documented, so both validate per
/// list, not across.
fn catalog_config_error(id: &str, over: &ProviderOverride) -> Option<String> {
    for (field, models) in [
        ("models", &over.models),
        ("additionalModels", &over.additional_models),
    ] {
        let mut seen: HashSet<&str> = HashSet::new();
        let mut defaults: Vec<&str> = Vec::new();
        for (i, model) in models.iter().enumerate() {
            let model_id = model.id();
            if model_id.trim().is_empty() {
                return Some(format!(
                    "provider '{id}': '{field}[{i}].id' must not be blank; \
                     the entry is not registered as written — give the \
                     model an id or remove it (docs/custom-providers.md)"
                ));
            }
            if !seen.insert(model_id) {
                return Some(format!(
                    "provider '{id}': duplicate model id '{}' in \
                     '{field}'; the entry is not registered as written — \
                     keep one entry per model id (docs/custom-providers.md)",
                    agents_core::provider::bound_echo_key(model_id)
                ));
            }
            if model.is_default() == Some(true) {
                defaults.push(model_id);
            }
            if let Some(options) = model.thinking_options() {
                let mut seen_options: HashSet<&str> = HashSet::new();
                for (j, option) in options.iter().enumerate() {
                    if option.id.trim().is_empty() {
                        return Some(format!(
                            "provider '{id}': \
                             '{field}[{i}].thinkingOptions[{j}].id' must not \
                             be blank; the entry is not registered as \
                             written — give the thinking option an id or \
                             remove it (docs/custom-providers.md)"
                        ));
                    }
                    if !seen_options.insert(option.id.as_str()) {
                        return Some(format!(
                            "provider '{id}': duplicate thinking option id \
                             '{}' on model '{}' in '{field}'; the \
                             entry is not registered as written — keep one \
                             entry per thinking option id \
                             (docs/custom-providers.md)",
                            agents_core::provider::bound_echo_key(&option.id),
                            agents_core::provider::bound_echo_key(model_id)
                        ));
                    }
                }
            }
        }
        if defaults.len() > 1 {
            return Some(format!(
                "provider '{id}': '{field}' marks more than one model \
                 isDefault ({}) — only one default model can apply; \
                 the entry is not registered as written \
                 (docs/custom-providers.md)",
                {
                    let mut listed: Vec<String> = defaults
                        .iter()
                        .take(agents_core::provider::MAX_ECHO_KEYS)
                        .map(|model_id| {
                            format!("'{}'", agents_core::provider::bound_echo_key(model_id))
                        })
                        .collect();
                    if defaults.len() > agents_core::provider::MAX_ECHO_KEYS {
                        listed.push(format!(
                            "and {} more",
                            defaults.len() - agents_core::provider::MAX_ECHO_KEYS
                        ));
                    }
                    listed.join(", ")
                }
            ));
        }
    }
    None
}

/// Configured `models` as catalog definitions, in config order:
/// label/description/thinkingOptions map through, an explicit
/// `isDefault` wins, otherwise the first configured model is the
/// session default (without one the CLI's own default model
/// leaks to a custom endpoint that may not serve it, dogfood
/// loop 8).
fn configured_models(id: &str, over: &ProviderOverride) -> Vec<AgentModelDefinition> {
    // An explicit default anywhere wins outright: flagging
    // the first model too (the no-explicit-default rule)
    // published two defaults, and `default_model` picked
    // the first — not the one the config marked.
    let any_explicit_default = over.models.iter().any(|m| m.is_default() == Some(true));
    over.models
        .iter()
        .enumerate()
        .map(|(i, m)| AgentModelDefinition {
            provider: id.chars().take(64).collect(),
            id: m.id().to_string(),
            aliases: None,
            is_selectable: Some(true),
            label: m.label().to_string(),
            description: m.description().map(str::to_string),
            is_default: Some(m.is_default().unwrap_or(!any_explicit_default && i == 0)),
            context_window_max_tokens: None,
            thinking_options: m.thinking_options(),
            default_thinking_option_id: m.default_thinking_option_id(),
            legacy: None,
        })
        .collect()
}

/// `additionalModels` merged over the base catalog (`models`
/// when configured, else the built-in/discovered list): a
/// same-id entry updates label/description/thinking in place, a
/// new id appends, and an explicit `isDefault: true` becomes
/// the only default.
fn merged_models(
    id: &str,
    base: Vec<AgentModelDefinition>,
    over: &ProviderOverride,
) -> Vec<AgentModelDefinition> {
    let mut models: Vec<AgentModelDefinition> = base
        .into_iter()
        .map(|mut m| {
            m.provider = id.to_string();
            m
        })
        .collect();
    for extra in &over.additional_models {
        let definition = AgentModelDefinition {
            provider: id.chars().take(64).collect(),
            id: extra.id().to_string(),
            aliases: None,
            is_selectable: Some(true),
            label: extra.label().to_string(),
            description: extra.description().map(str::to_string),
            is_default: extra.is_default(),
            context_window_max_tokens: None,
            thinking_options: extra.thinking_options(),
            default_thinking_option_id: extra.default_thinking_option_id(),
            legacy: None,
        };
        match models.iter_mut().find(|m| m.id == definition.id) {
            Some(existing) => {
                existing.label = definition.label;
                if definition.description.is_some() {
                    existing.description = definition.description;
                }
                if definition.thinking_options.is_some() {
                    existing.thinking_options = definition.thinking_options;
                    existing.default_thinking_option_id = definition.default_thinking_option_id;
                }
                if definition.is_default.is_some() {
                    existing.is_default = definition.is_default;
                }
            }
            None => models.push(definition),
        }
    }
    // additionalModels-only custom provider: the first
    // additional model is the default when neither the base
    // catalog nor an explicit isDefault flags one (same
    // models[0]-is-default rule as configured_models).
    if !over.additional_models.is_empty()
        && !models.iter().any(|m| m.is_default == Some(true))
        && !over
            .additional_models
            .iter()
            .any(|m| m.is_default() == Some(true))
    {
        let first_additional = over.additional_models[0].id().to_string();
        for model in &mut models {
            if model.id == first_additional {
                model.is_default = Some(true);
            }
        }
    }
    if over
        .additional_models
        .iter()
        .any(|m| m.is_default() == Some(true))
    {
        let default_id = over
            .additional_models
            .iter()
            .find(|m| m.is_default() == Some(true))
            .map(|m| m.id().to_string());
        for model in &mut models {
            model.is_default = Some(Some(model.id.as_str()) == default_id.as_deref());
        }
    }
    models
}

/// Cap for `~/.claude/settings.json` reads: a settings file is
/// small; anything larger is not parsed for model discovery.
pub const MAX_CLAUDE_SETTINGS_BYTES: u64 = 1024 * 1024;

/// `env` keys in `~/.claude/settings.json` that name a concrete
/// model, in discovery order (docs/custom-providers.md "Claude
/// settings.json model discovery"). The top-level `model` field
/// is read first.
const CLAUDE_SETTINGS_ENV_MODEL_KEYS: [&str; 6] = [
    "ANTHROPIC_MODEL",
    "ANTHROPIC_SMALL_FAST_MODEL",
    "ANTHROPIC_DEFAULT_FABLE_MODEL",
    "ANTHROPIC_DEFAULT_OPUS_MODEL",
    "ANTHROPIC_DEFAULT_SONNET_MODEL",
    "ANTHROPIC_DEFAULT_HAIKU_MODEL",
];

/// Concrete model ids from Claude settings JSON text: top-level
/// `model`, then the `env` keys above. Non-string, blank, and
/// over-long values are skipped; duplicates collapse keeping
/// first occurrence. Malformed JSON (or a non-object document)
/// yields no ids — discovery must never break provider listing.
pub fn parse_claude_settings_models(text: &str) -> Vec<String> {
    let Ok(document) = serde_json::from_str::<serde_json::Value>(text) else {
        return Vec::new();
    };
    let Some(document) = document.as_object() else {
        return Vec::new();
    };
    let env = document.get("env").and_then(serde_json::Value::as_object);
    let candidates = std::iter::once(document.get("model")).chain(
        CLAUDE_SETTINGS_ENV_MODEL_KEYS
            .iter()
            .map(|key| env.and_then(|env| env.get(*key))),
    );
    let mut models: Vec<String> = Vec::new();
    for candidate in candidates.flatten() {
        let Some(id) = candidate.as_str().map(str::trim) else {
            continue;
        };
        if id.is_empty() || id.len() > 512 || models.iter().any(|seen| seen == id) {
            continue;
        }
        models.push(id.to_string());
    }
    models
}

/// Load discovered model ids from a Claude settings file,
/// capped at [`MAX_CLAUDE_SETTINGS_BYTES`]. A missing,
/// unreadable, oversized, or malformed file yields no ids.
pub fn load_claude_settings_models(path: &Path) -> Vec<String> {
    match agents_core::read_to_string_capped(path, MAX_CLAUDE_SETTINGS_BYTES) {
        Ok(text) => parse_claude_settings_models(&text),
        Err(_) => Vec::new(),
    }
}

/// `~/.claude/settings.json` for the current user, when `$HOME`
/// is set.
fn default_claude_settings_path() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .filter(|home| !home.is_empty())
        .map(|home| PathBuf::from(home).join(".claude").join("settings.json"))
}

/// Append settings-discovered models to the built-in Claude
/// list. An id already in the base list is not duplicated; the
/// explicit id itself is what gets passed to Claude Code when
/// selected (docs/custom-providers.md).
fn append_discovered_claude_models(
    mut base: Vec<AgentModelDefinition>,
    discovered: &[String],
) -> Vec<AgentModelDefinition> {
    for id in discovered {
        if base.iter().any(|model| &model.id == id) {
            continue;
        }
        base.push(AgentModelDefinition {
            provider: "claude".to_string(),
            id: id.clone(),
            aliases: None,
            is_selectable: Some(true),
            label: id.clone(),
            description: None,
            is_default: Some(false),
            context_window_max_tokens: None,
            thinking_options: None,
            default_thinking_option_id: None,
            legacy: None,
        });
    }
    base
}

fn register_cli(registry: &mut ProviderRegistry, spec: ProviderSpec, metadata: ProviderMetadata) {
    // The interactive drivers are the registered clients for
    // their base providers (proven real in the dogfood loops);
    // the one-shot paths stay in cli.rs unregistered.
    let client: Arc<dyn agents_core::AgentClient> = match spec.base_id {
        "codex" => Arc::new(CodexClient::from_spec(spec)),
        "opencode" => Arc::new(OpenCodeClient::from_spec(spec)),
        "claude" => Arc::new(ClaudeClient::from_spec(spec)),
        "pi" => Arc::new(PiClient::from_spec(spec)),
        _ => Arc::new(CliProviderClient::new(spec)),
    };
    registry.register_with_metadata(client, metadata);
}

/// Build the registry with every built-in provider client.
///
/// Registration order is load-bearing: ACP specs register last and take
/// precedence for providers that have both a CLI launch spec and an ACP
/// adapter (`copilot`, `antigravity`). The CLI specs still carry their
/// launch config/catalog, but the ACP client is the real session driver
/// (interactive turns, streaming tool calls, permissions); the CLI
/// one-shot path for those two returns `ProviderUnavailable`.
pub fn builtin_registry() -> ProviderRegistry {
    registry_with_overrides(&HashMap::new())
}

/// Built-ins plus custom providers (`agents.providers` overrides):
/// `extends` a built-in CLI provider (claude/codex/opencode/…), a
/// built-in ACP provider (copilot/antigravity/cursor/…), or
/// `"acp"`, with optional label/description/order/command/args/
/// env/models. An override whose id matches a built-in
/// reconfigures that built-in in place — for ACP built-ins that
/// means an `AcpClient` with the override applied, never a
/// downgrade to the CLI one-shot client.
///
/// An entry that cannot register as written (invalid id, unknown
/// `extends`, `extends: "acp"` without a command, an empty
/// `command`, a near-miss typo key, an invalid catalog
/// config (blank/duplicate model or thinking-option ids,
/// multiple `isDefault` models in one list), a field the
/// base never consumes (mock/muse launch fields, mock models,
/// `options.rpcTimeoutMs` off Pi), the unwired `omp`) is
/// skipped — a typo must not take the daemon down — but recorded
/// as a [`ProviderDiagnostic`] on the registry instead of
/// silently dropped. When the entry's id is a built-in, the
/// built-in client is unregistered too: a broken `claude` entry
/// lists unavailable with its error instead of running the
/// default `claude` behind it. `enabled: false` hides a
/// provider without a diagnostic.
pub fn registry_with_overrides(overrides: &HashMap<String, ProviderOverride>) -> ProviderRegistry {
    let discovered = default_claude_settings_path()
        .map(|path| load_claude_settings_models(&path))
        .unwrap_or_default();
    registry_with_discovered_claude_models(overrides, &discovered)
}

/// [`registry_with_overrides`] with Claude settings discovery
/// read from `settings_path` instead of
/// `~/.claude/settings.json` (`None` disables discovery).
/// Embedders and tests use this to keep discovery explicit.
pub fn registry_with_overrides_and_claude_settings(
    overrides: &HashMap<String, ProviderOverride>,
    settings_path: Option<&Path>,
) -> ProviderRegistry {
    let discovered = settings_path
        .map(load_claude_settings_models)
        .unwrap_or_default();
    registry_with_discovered_claude_models(overrides, &discovered)
}

/// Registry construction with the settings-discovered Claude
/// model ids already resolved. Discovery applies to the
/// built-in `claude` provider only: a custom provider extending
/// `claude` keeps its own configured/discovered list, and
/// `agents.providers.claude.models` replaces both the
/// first-party list and the discovered entries while
/// `additionalModels` appends over them
/// (docs/custom-providers.md).
fn registry_with_discovered_claude_models(
    overrides: &HashMap<String, ProviderOverride>,
    discovered_claude_models: &[String],
) -> ProviderRegistry {
    let mut registry = ProviderRegistry::new();
    registry.register_with_metadata(
        Arc::new(MockClient::new()),
        ProviderMetadata {
            label: Some("Mock".to_string()),
            ..Default::default()
        },
    );
    for mut spec in builtin_specs() {
        if spec.id == "claude" {
            spec.models = append_discovered_claude_models(spec.models, discovered_claude_models);
        }
        let metadata = ProviderMetadata {
            label: Some(spec.label.to_string()),
            ..Default::default()
        };
        register_cli(&mut registry, spec, metadata);
    }
    for spec in builtin_acp_specs() {
        let metadata = ProviderMetadata {
            label: Some(spec.label.to_string()),
            ..Default::default()
        };
        registry.register_with_metadata(Arc::new(AcpClient::new(spec)), metadata);
    }
    if overrides.len() > MAX_PROVIDER_OVERRIDES {
        eprintln!(
            "provider overrides exceed {MAX_PROVIDER_OVERRIDES} entries ({} configured); excess entries are not registered",
            overrides.len()
        );
    }
    let ids = selected_provider_override_ids(overrides);
    for id in ids {
        let over = &overrides[id];
        if !valid_custom_id(id) {
            diagnostic(
                &mut registry,
                id,
                over,
                format!(
                    "invalid provider id '{}': ids must match /^[a-z][a-z0-9-]{{0,63}}$/ \
                     (docs/custom-providers.md)",
                    id.chars().take(64).collect::<String>()
                ),
            );
            continue;
        }
        if over.enabled == Some(false) {
            registry.unregister(id);
            continue;
        }
        let typo_keys = over.typo_keys();
        if !typo_keys.is_empty() {
            // A near-miss key (`extend`, `enable: false`,
            // `envPassthrough`) is preserved in `extra` and
            // ignored: registering as written would run the
            // wrong command/env, or stay enabled. Report it
            // instead; far unknown keys stay forward-compatible.
            let listed = typo_keys
                .iter()
                .take(agents_core::provider::MAX_ECHO_KEYS)
                .map(|(written, suggested)| {
                    format!(
                        "'{}' (did you mean '{}'?)",
                        agents_core::provider::bound_echo_key(written),
                        agents_core::provider::bound_echo_key(suggested)
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");
            diagnostic(
                &mut registry,
                id,
                over,
                format!(
                    "provider '{id}': unknown config key {listed}; \
                     the entry is not registered as written — fix or \
                     remove the key (docs/custom-providers.md)"
                ),
            );
            continue;
        }
        let extends = over.extends.as_deref().unwrap_or(id.as_str());
        if over.command.as_ref().is_some_and(|c| c.is_empty()) {
            diagnostic(
                &mut registry,
                id,
                over,
                format!(
                    "provider '{id}': 'command' is empty; give the launch argv \
                     (e.g. [\"my-agent\", \"acp\"]) or remove the field"
                ),
            );
            continue;
        }
        // Fields the resolved base never reads (mock/muse
        // launch fields, mock models, `options.rpcTimeoutMs`
        // off Pi) must not register as if applied: the entry
        // lists unavailable naming them, like a typo key,
        // instead of running with them silently ignored
        // (docs/custom-providers.md). Unknown/`omp` extends
        // keep their own diagnostic below.
        if matches!(
            extends,
            "claude"
                | "codex"
                | "copilot"
                | "antigravity"
                | "opencode"
                | "pi"
                | "muse"
                | "cursor"
                | "kimi"
                | "kiro"
                | "trae"
                | "opencode-acp"
                | "mock"
                | "acp"
        ) {
            let inert = provider_override_no_consumer_fields(id, over);
            if !inert.is_empty() {
                let listed = inert
                    .iter()
                    .take(agents_core::provider::MAX_ECHO_KEYS)
                    .map(|field| format!("'{}'", agents_core::provider::bound_echo_key(field)))
                    .collect::<Vec<_>>()
                    .join(", ");
                diagnostic(
                    &mut registry,
                    id,
                    over,
                    format!(
 "provider '{id}': {listed} ha{} no consumer for base '{extends}' and would be silently ignored; remove the field{} or extend a provider that consumes {} (docs/custom-providers.md)",
                        if inert.len() == 1 { "s" } else { "ve" },
                        if inert.len() == 1 { "" } else { "s" },
                        if inert.len() == 1 { "it" } else { "them" },
                    ),
                );
                continue;
            }
        }
        if let Some(error) = catalog_config_error(id, over) {
            diagnostic(&mut registry, id, over, error);
            continue;
        }
        if extends == "omp" {
            // Documented upstream as a built-in, but the OMP
            // adapter is not wired in this build; say so instead
            // of dropping the entry (docs/custom-providers.md).
            diagnostic(
                &mut registry,
                id,
                over,
                format!(
                    "provider '{id}': 'omp' is not wired in this build \
                     (the OMP adapter is not ported yet); remove the entry \
                     or set \"enabled\": false"
                ),
            );
            continue;
        }
        if extends == "mock" {
            let metadata = metadata(over, "Mock");
            registry
                .register_with_metadata(Arc::new(MockClient::with_provider(id.clone())), metadata);
            continue;
        }
        if extends == "acp" {
            let Some(command) = over.command.as_ref().and_then(|c| c.binary()) else {
                diagnostic(
                    &mut registry,
                    id,
                    over,
                    format!(
                        "provider '{id}': extends \"acp\" requires a 'command' \
                         (the ACP agent argv, e.g. [\"my-agent\", \"acp\"])"
                    ),
                );
                continue;
            };
            let mut extra_args = over.command.as_ref().map(|c| c.args()).unwrap_or_default();
            extra_args.extend(over.args.clone());
            let metadata = metadata(over, id);
            registry.register_with_metadata(
                Arc::new(AcpClient::new(AcpSpec {
                    id: std::borrow::Cow::Owned(id.to_string()),
                    label: std::borrow::Cow::Owned(
                        metadata.label.as_deref().unwrap_or(id).to_string(),
                    ),
                    binary: std::borrow::Cow::Owned(command.to_string()),
                    args: Vec::new(),
                    env: resolved_env(over),
                    extra_args,
                    models: merged_models(id, configured_models(id, over), over),
                    models_configured: !over.models.is_empty(),
                })),
                metadata,
            );
            continue;
        }
        // Built-in ACP providers (copilot, antigravity, cursor,
        // kimi, kiro, trae, opencode-acp): an override or a
        // profile extending one stays on the ACP driver with the
        // override applied — routing it through the CLI spec
        // would downgrade copilot/antigravity to the one-shot
        // client, and the other ACP ids have no CLI spec at all.
        if let Some(mut spec) = builtin_acp_specs().into_iter().find(|s| s.id == extends) {
            spec.id = std::borrow::Cow::Owned(id.to_string());
            if let Some(label) = &over.label {
                spec.label = std::borrow::Cow::Owned(label.to_string());
            }
            if let Some(command) = over.command.as_ref() {
                if let Some(binary) = command.binary() {
                    spec.binary = std::borrow::Cow::Owned(binary.to_string());
                }
                let command_args = command.args();
                if !command_args.is_empty() {
                    // A command with args is the complete argv
                    // and replaces the built-in ACP args; a
                    // binary-only command keeps them (`copilot`
                    // still needs `--acp`).
                    spec.args = command_args
                        .iter()
                        .map(|arg| std::borrow::Cow::Owned(arg.to_string()))
                        .collect();
                }
            }
            spec.extra_args = over.args.clone();
            spec.env.extend(resolved_env(over));
            if !over.models.is_empty() || !over.additional_models.is_empty() {
                let base = if over.models.is_empty() {
                    spec.models.clone()
                } else {
                    configured_models(id, over)
                };
                spec.models = merged_models(id, base, over);
                spec.models_configured = !over.models.is_empty();
            }
            let metadata = metadata(over, &spec.label);
            registry.register_with_metadata(Arc::new(AcpClient::new(spec)), metadata);
            continue;
        }
        let Some(mut spec) = builtin_specs().into_iter().find(|s| s.id == extends) else {
            diagnostic(
                &mut registry,
                id,
                over,
                format!(
                    "provider '{id}': unknown extends '{}'; valid values are \
                     claude, codex, copilot, antigravity, opencode, pi, muse, \
                     cursor, kimi, kiro, trae, opencode-acp, mock, and \"acp\" \
                     (docs/custom-providers.md)",
                    agents_core::provider::bound_echo_key(extends)
                ),
            );
            continue;
        };
        spec.id = std::borrow::Cow::Owned(id.to_string());
        if let Some(label) = &over.label {
            spec.label = std::borrow::Cow::Owned(label.to_string());
        }
        if let Some(command) = over.command.as_ref().and_then(|c| c.binary()) {
            spec.binary = std::borrow::Cow::Owned(command.to_string());
        }
        spec.extra_args = over.command.as_ref().map(|c| c.args()).unwrap_or_default();
        spec.extra_args.extend(over.args.clone());
        spec.env.extend(resolved_env(over));
        spec.env_pass_through = over.env_pass_through.clone();
        // options.rpcTimeoutMs (Pi/OMP control-plane deadline,
        // docs/custom-providers.md); non-positive/non-numeric
        // values keep the driver default.
        spec.rpc_timeout_ms = over
            .options
            .as_ref()
            .and_then(|o| o.get("rpcTimeoutMs"))
            .and_then(|v| v.as_u64())
            .filter(|ms| *ms > 0);
        spec.models_configured = !over.models.is_empty();
        if id == "claude" && over.models.is_empty() {
            // Built-in claude reconfigured in place: the base is
            // the first-party list plus settings-discovered ids;
            // `additionalModels` appends over both. A non-empty
            // `models` (below) replaces both instead.
            let base =
                append_discovered_claude_models(spec.models.clone(), discovered_claude_models);
            spec.models = merged_models(id, base, over);
        } else if !over.models.is_empty() || !over.additional_models.is_empty() {
            let base = if over.models.is_empty() {
                spec.models.clone()
            } else {
                configured_models(id, over)
            };
            spec.models = merged_models(id, base, over);
        }
        let metadata = metadata(over, &spec.label);
        register_cli(&mut registry, spec, metadata);
    }
    // Per-provider config fingerprints for registry-replace
    // eviction: hash of override JSON + resolved extends,
    // plus resolved env (envPassThrough values can change
    // without a config edit) and, for built-in claude, the
    // settings-discovered models. Rebuild-all with the same
    // config yields identical fingerprints, so live sessions
    // of unchanged providers are kept; a changed provider's
    // idle sessions respawn under the new config.
    for id in registry.listing_ids() {
        let over = overrides.get(&id);
        let extra = serde_json::json!({
            "resolvedEnv": over.map(resolved_env).unwrap_or_default(),
            "discoveredClaudeModels": if id == "claude" {
                discovered_claude_models
            } else {
                &[][..]
            },
        });
        let fingerprint = provider_config_fingerprint(&id, over, extra);
        registry.set_fingerprint(&id, fingerprint);
    }
    registry
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn env_pass_through_resolves_declared_names_only() {
        let over = ProviderOverride {
            env: HashMap::from([("ULTRA_API_KEY".to_string(), "explicit".to_string())]),
            env_pass_through: vec![
                "ULTRA_API_KEY".into(),
                "OTHER_TOKEN".into(),
                "GH_TOKEN".into(),
                "MISSING_KEY".into(),
                "bad-name".into(),
            ],
            ..Default::default()
        };
        let env = resolved_env_from(&over, |name| match name {
            "ULTRA_API_KEY" => Some("from-daemon".into()),
            "OTHER_TOKEN" => Some("tok".into()),
            "GH_TOKEN" => Some("forge-secret".into()),
            _ => None,
        });
        // Explicit env wins; declared custom secret passes;
        // daemon secret refused even when declared; missing and
        // invalid names skipped.
        assert_eq!(env["ULTRA_API_KEY"], "explicit");
        assert_eq!(env["OTHER_TOKEN"], "tok");
        assert!(!env.contains_key("GH_TOKEN"));
        assert!(!env.contains_key("MISSING_KEY"));
        assert_eq!(env.len(), 2);
    }

    #[test]
    fn missing_env_pass_through_reports_undelivered_names() {
        let over = ProviderOverride {
            env: HashMap::from([
                ("EXPLICIT_KEY".to_string(), "explicit".to_string()),
                ("EMPTY_EXPLICIT".to_string(), String::new()),
            ]),
            env_pass_through: vec![
                "EXPLICIT_KEY".into(),
                "PRESENT_KEY".into(),
                "EMPTY_KEY".into(),
                "MISSING_KEY".into(),
                "MISSING_KEY".into(),
                "GH_TOKEN".into(),
                "bad-name".into(),
                "EMPTY_EXPLICIT".into(),
            ],
            ..Default::default()
        };
        let missing = missing_env_pass_through_from(&over, |name| match name {
            "PRESENT_KEY" => Some("tok".into()),
            "EMPTY_KEY" => Some(String::new()),
            "GH_TOKEN" => Some("forge-secret".into()),
            _ => None,
        });
        // Explicit non-empty env and a present variable deliver;
        // empty/unset/refused/invalid/empty-explicit do not,
        // deduplicated in config order.
        assert_eq!(
            missing.names,
            vec![
                "EMPTY_KEY",
                "MISSING_KEY",
                "GH_TOKEN",
                "bad-name",
                "EMPTY_EXPLICIT"
            ]
        );
        assert_eq!(missing.total, 5);
        assert_eq!(missing.hidden(), 0);
    }

    #[test]
    fn missing_env_pass_through_caps_retained_and_counts_borrowed() {
        // Past the retained cap names are counted, not
        // cloned/retained; duplicates and delivered names
        // never consume a retained slot or inflate the total.
        let mut declared: Vec<String> = vec!["PRESENT_KEY".into()];
        for i in 0..MAX_MISSING_ENV_PASS_THROUGH + 36 {
            declared.push(format!("MISSING_{i}"));
            declared.push(format!("MISSING_{i}"));
        }
        declared.push("PRESENT_KEY".into());
        // A long refused-prefix name is missing without an
        // uppercase clone of the whole name.
        declared.push(format!("aws_{}", "x".repeat(4096)));
        let over = ProviderOverride {
            env_pass_through: declared,
            ..Default::default()
        };
        let missing = missing_env_pass_through_from(&over, |name| {
            (name == "PRESENT_KEY").then(|| "tok".to_string())
        });
        assert_eq!(missing.names.len(), MAX_MISSING_ENV_PASS_THROUGH);
        assert_eq!(missing.names[0], "MISSING_0");
        assert_eq!(
            missing.names[MAX_MISSING_ENV_PASS_THROUGH - 1],
            format!("MISSING_{}", MAX_MISSING_ENV_PASS_THROUGH - 1)
        );
        assert_eq!(missing.total, MAX_MISSING_ENV_PASS_THROUGH + 37);
        assert_eq!(missing.hidden(), 37);
        assert!(!missing.is_empty());
    }

    #[test]
    fn selected_override_ids_are_the_smallest_capped_set() {
        let overrides: HashMap<String, ProviderOverride> = (0..MAX_PROVIDER_OVERRIDES + 44)
            .map(|i| (format!("p{i:04}"), ProviderOverride::default()))
            .collect();
        let ids = selected_provider_override_ids(&overrides);
        assert_eq!(ids.len(), MAX_PROVIDER_OVERRIDES);
        assert_eq!(ids[0], "p0000");
        assert_eq!(
            ids[MAX_PROVIDER_OVERRIDES - 1],
            &format!("p{:04}", MAX_PROVIDER_OVERRIDES - 1)
        );
        // Below the cap every id is selected, sorted.
        let small: HashMap<String, ProviderOverride> = ["b", "a"]
            .into_iter()
            .map(|id| (id.to_string(), ProviderOverride::default()))
            .collect();
        assert_eq!(selected_provider_override_ids(&small), vec!["a", "b"]);
    }

    #[tokio::test]
    async fn opencode_acp_registered_beside_serve_default() {
        let registry = builtin_registry();
        // `opencode` stays the serve driver; `opencode-acp` is the
        // separate ACP provider over the same binary.
        assert!(registry.get("opencode").is_some());
        let acp = registry.get("opencode-acp").expect("opencode-acp");
        let catalog = acp.fetch_catalog().await.unwrap();
        assert_eq!(catalog.models[0].provider, "opencode-acp");
        assert_eq!(catalog.models[0].label, "OpenCode (ACP)");
    }

    #[tokio::test]
    async fn catalog_modes_publish_honest_is_unattended() {
        // Known unattended modes publish `true`, known
        // attended modes `false`, and modes whose semantics
        // are unknown (ACP-advertised/synthetic, catalog-only
        // muse) publish absent (`None`) — never a guessed
        // `false` a consumer could read as attended.
        let registry = builtin_registry();
        type ExpectedModes = &'static [(&'static str, &'static [(&'static str, Option<bool>)])];
        let expected: ExpectedModes = &[
            (
                "claude",
                &[
                    ("default", Some(false)),
                    ("plan", Some(false)),
                    ("acceptEdits", Some(false)),
                    ("bypassPermissions", Some(true)),
                ],
            ),
            (
                "codex",
                &[
                    ("auto", Some(false)),
                    ("plan", Some(false)),
                    ("full-access", Some(true)),
                ],
            ),
            (
                "opencode",
                &[
                    ("build", Some(false)),
                    ("plan", Some(false)),
                    ("full-access", Some(true)),
                ],
            ),
            ("pi", &[("default", Some(false))]),
            ("mock", &[("default", Some(false)), ("plan", Some(false))]),
            // ACP clients: no modes before a session
            // advertises real ones (empty = unknown, never a
            // synthetic `default` blocking real modes).
            ("copilot", &[]),
            ("antigravity", &[]),
            ("cursor", &[]),
            ("opencode-acp", &[]),
            // Catalog-only muse spec.
            ("muse", &[("default", None)]),
        ];
        for (provider, modes) in expected {
            let catalog = registry
                .get(provider)
                .unwrap_or_else(|| panic!("{provider} registered"))
                .fetch_catalog()
                .await
                .unwrap();
            let actual: Vec<(&str, Option<bool>)> = catalog
                .modes
                .iter()
                .map(|m| (m.id.as_str(), m.is_unattended))
                .collect();
            assert_eq!(&actual, modes, "{provider} catalog modes");
            // Wire shape: `isUnattended` present exactly when
            // the semantics are known.
            for mode in &catalog.modes {
                let wire = serde_json::to_value(mode).unwrap();
                assert_eq!(
                    wire.get("isUnattended").and_then(|v| v.as_bool()),
                    mode.is_unattended,
                    "{provider} mode {} wire isUnattended",
                    mode.id
                );
            }
        }
    }

    #[test]
    fn capability_matrix_matches_constructors() {
        // docs/providers.md capability matrix vs the actual
        // client constructors (pre-spawn snapshot): a flag
        // change without a matrix update (or vice versa)
        // fails here. `unknown` is ACP fork/http-MCP (flags
        // absent) and ACP persistence/dynamic modes
        // (unproven, reported false) before the first spawn
        // teaches the client; every other driver's
        // http-MCP flag is likewise absent (unknown, never
        // unsupported — delivery rules are the MCP note).
        let docs = include_str!("../../../docs/providers.md");
        let section = docs
            .split("## Capability matrix")
            .nth(1)
            .expect("capability matrix section")
            .split("\n## ")
            .next()
            .unwrap();
        let mut rows: HashMap<String, Vec<String>> = HashMap::new();
        for line in section.lines() {
            let line = line.trim();
            if !line.starts_with("| `") {
                continue;
            }
            let cells: Vec<String> = line
                .trim_matches('|')
                .split('|')
                .map(|cell| cell.trim().trim_matches('`').to_string())
                .collect();
            assert_eq!(cells.len(), 11, "matrix row: {line}");
            rows.insert(cells[0].clone(), cells[1..].to_vec());
        }
        let registry = builtin_registry();
        let mut ids = registry.providers();
        ids.sort();
        let mut documented: Vec<String> = rows.keys().cloned().collect();
        documented.sort();
        assert_eq!(documented, ids, "matrix must cover exactly the built-ins");
        let opt = |cell: &str| match cell {
            "yes" => Some(true),
            "no" => Some(false),
            "unknown" => None,
            other => panic!("matrix cell {other:?}"),
        };
        let flag = |cell: &str| match cell {
            "yes" => true,
            // Persistence/dynamic-modes unknown is reported
            // false pre-spawn (bools have no unknown).
            "no" | "unknown" => false,
            other => panic!("matrix cell {other:?}"),
        };
        for id in &ids {
            let caps = registry.get(id).unwrap().capabilities_snapshot();
            let row = &rows[id];
            assert_eq!(
                caps.supports_rewind_conversation,
                opt(&row[0]),
                "{id} rewind"
            );
            assert_eq!(caps.supports_fork_current, opt(&row[1]), "{id} fork");
            assert_eq!(caps.supports_dynamic_modes, flag(&row[2]), "{id} dynamic");
            assert_eq!(caps.supports_mcp_servers, flag(&row[3]), "{id} mcp");
            assert_eq!(
                caps.supports_session_persistence,
                flag(&row[4]),
                "{id} persistence"
            );
            assert_eq!(
                caps.supports_reasoning_stream,
                flag(&row[5]),
                "{id} reasoning"
            );
            assert_eq!(
                caps.supports_system_prompt,
                opt(&row[6]),
                "{id} system prompt"
            );
            assert_eq!(
                caps.supports_thinking_option,
                opt(&row[7]),
                "{id} thinking option"
            );
            assert_eq!(
                caps.supports_provider_options,
                opt(&row[8]),
                "{id} provider options"
            );
            assert_eq!(
                caps.supports_http_mcp_servers,
                opt(&row[9]),
                "{id} http mcp"
            );
            // Not matrix columns: no built-in wires file
            // rewind, session listing, or native core-tools
            // delivery, so all four are provable `false`,
            // never absent/unknown (docs/providers.md).
            assert_eq!(caps.supports_rewind_files, Some(false), "{id} rewind files");
            assert_eq!(caps.supports_rewind_both, Some(false), "{id} rewind both");
            assert_eq!(
                caps.supports_session_listing,
                Some(false),
                "{id} session listing"
            );
            assert_eq!(
                caps.supports_native_agents_tools,
                Some(false),
                "{id} native tools"
            );
        }
        // Acceptance spot-checks, spelled out.
        for id in ["pi", "codex"] {
            let caps = registry.get(id).unwrap().capabilities_snapshot();
            assert_eq!(caps.supports_rewind_conversation, Some(true), "{id}");
            assert_eq!(caps.supports_fork_current, Some(true), "{id}");
        }
        for id in ["claude", "opencode"] {
            let caps = registry.get(id).unwrap().capabilities_snapshot();
            assert_eq!(caps.supports_rewind_conversation, Some(false), "{id}");
            assert_eq!(caps.supports_fork_current, Some(false), "{id}");
        }
        assert!(
            registry
                .get("claude")
                .unwrap()
                .capabilities_snapshot()
                .supports_dynamic_modes
        );
    }

    #[test]
    fn custom_extends_inherits_system_prompt_capability() {
        // `extends` inherits the base driver's prompt surface:
        // claude/opencode profiles accept a system prompt,
        // every other base (codex/pi/acp/mock/muse and the ACP
        // built-ins, opencode-acp included) rejects it.
        let mut overrides = HashMap::new();
        for (id, extends) in [
            ("my-claude", "claude"),
            ("my-opencode", "opencode"),
            ("my-codex", "codex"),
            ("my-pi", "pi"),
            ("my-mock", "mock"),
            ("my-muse", "muse"),
            ("my-cursor", "cursor"),
            ("my-opencode-acp", "opencode-acp"),
        ] {
            overrides.insert(
                id.to_string(),
                ProviderOverride {
                    extends: Some(extends.to_string()),
                    ..Default::default()
                },
            );
        }
        overrides.insert(
            "my-acp".to_string(),
            ProviderOverride {
                extends: Some("acp".to_string()),
                command: Some(agents_core::ProviderCommand::Argv(vec![
                    "my-agent".into(),
                    "acp".into(),
                ])),
                ..Default::default()
            },
        );
        let registry = registry_with_overrides(&overrides);
        for (id, expected) in [
            ("my-claude", Some(true)),
            ("my-opencode", Some(true)),
            ("my-codex", Some(false)),
            ("my-pi", Some(false)),
            ("my-mock", Some(false)),
            ("my-muse", Some(false)),
            ("my-cursor", Some(false)),
            ("my-opencode-acp", Some(false)),
            ("my-acp", Some(false)),
        ] {
            let client = registry
                .get(id)
                .unwrap_or_else(|| panic!("{id} registered"));
            assert_eq!(
                client.capabilities_snapshot().supports_system_prompt,
                expected,
                "{id}"
            );
            // The trait validation follows the same flag.
            assert_eq!(
                client.validate_system_prompt(Some("be terse")).is_ok(),
                expected == Some(true),
                "{id} validate"
            );
            assert!(
                client.validate_system_prompt(Some("  ")).is_ok(),
                "{id} blank"
            );
            assert!(client.validate_system_prompt(None).is_ok(), "{id} absent");
        }
    }

    #[tokio::test]
    async fn unsupported_builtins_reject_system_prompt_at_session_creation() {
        // Capability honesty: a non-blank composed prompt on a
        // driver with no proven prompt surface is an explicit
        // InvalidConfig at create AND resume (before any
        // spawn), never a silently dropped prompt. Claude and
        // OpenCode serve are the supporting drivers (argv/body
        // merge tests in their modules).
        let registry = builtin_registry();
        for id in [
            "mock",
            "codex",
            "pi",
            "muse",
            "cursor",
            "kimi",
            "kiro",
            "trae",
            "copilot",
            "antigravity",
            "opencode-acp",
        ] {
            let client = registry
                .get(id)
                .unwrap_or_else(|| panic!("{id} registered"));
            let config = agents_core::AgentSessionConfig {
                provider: id.chars().take(64).collect(),
                cwd: "/tmp".into(),
                system_prompt: Some("be terse".into()),
                ..Default::default()
            };
            let err = client.create_session(&config).await.err().unwrap();
            assert!(
                matches!(err, agents_core::AgentsError::InvalidConfig(_)),
                "{id} create: {err:?}"
            );
            assert!(
                err.to_string().contains("systemPrompt")
                    && err.to_string().contains(&format!("'{id}'")),
                "{id} create: {err}"
            );
            let handle = agents_core::PersistenceHandle {
                provider: id.chars().take(64).collect(),
                session_id: "sess-1".into(),
                native_handle: None,
                metadata: None,
            };
            let err = client.resume_session(&handle, &config).await.err().unwrap();
            assert!(
                matches!(err, agents_core::AgentsError::InvalidConfig(_)),
                "{id} resume: {err:?}"
            );
            assert!(
                err.to_string().contains("systemPrompt"),
                "{id} resume: {err}"
            );
        }
    }

    #[test]
    fn custom_extends_inherits_thinking_option_capability() {
        // `extends` inherits the base driver's thinking
        // surface: claude/codex/pi/acp/mock profiles accept a
        // selection, opencode/muse profiles reject it
        // (opencode-acp accepts via thought_level, unlike
        // the serve driver).
        let mut overrides = HashMap::new();
        for (id, extends) in [
            ("my-claude", "claude"),
            ("my-codex", "codex"),
            ("my-pi", "pi"),
            ("my-mock", "mock"),
            ("my-opencode", "opencode"),
            ("my-muse", "muse"),
            ("my-cursor", "cursor"),
            ("my-opencode-acp", "opencode-acp"),
        ] {
            overrides.insert(
                id.to_string(),
                ProviderOverride {
                    extends: Some(extends.to_string()),
                    ..Default::default()
                },
            );
        }
        overrides.insert(
            "my-acp".to_string(),
            ProviderOverride {
                extends: Some("acp".to_string()),
                command: Some(agents_core::ProviderCommand::Argv(vec![
                    "my-agent".into(),
                    "acp".into(),
                ])),
                ..Default::default()
            },
        );
        let registry = registry_with_overrides(&overrides);
        for (id, expected) in [
            ("my-claude", Some(true)),
            ("my-codex", Some(true)),
            ("my-pi", Some(true)),
            ("my-mock", Some(true)),
            ("my-opencode", Some(false)),
            ("my-muse", Some(false)),
            ("my-cursor", Some(true)),
            ("my-opencode-acp", Some(true)),
            ("my-acp", Some(true)),
        ] {
            let client = registry
                .get(id)
                .unwrap_or_else(|| panic!("{id} registered"));
            assert_eq!(
                client.capabilities_snapshot().supports_thinking_option,
                expected,
                "{id}"
            );
            assert_eq!(
                client
                    .validate_thinking_option(Some("high"), None, None)
                    .is_ok(),
                expected == Some(true),
                "{id} validate"
            );
            assert!(
                client.validate_thinking_option(None, None, None).is_ok(),
                "{id} absent"
            );
        }
    }

    #[tokio::test]
    async fn unsupported_builtins_reject_thinking_option_at_session_creation() {
        // OpenCode serve and Muse have no proven thinking
        // shape wired: explicit InvalidConfig at create AND
        // resume, before any spawn/server contact.
        let registry = builtin_registry();
        for id in ["opencode", "muse"] {
            let client = registry
                .get(id)
                .unwrap_or_else(|| panic!("{id} registered"));
            let config = agents_core::AgentSessionConfig {
                provider: id.chars().take(64).collect(),
                cwd: "/tmp".into(),
                thinking_option_id: Some("high".into()),
                ..Default::default()
            };
            let err = client.create_session(&config).await.err().unwrap();
            assert!(
                matches!(err, agents_core::AgentsError::InvalidConfig(_))
                    && err.to_string().contains("thinkingOptionId")
                    && err.to_string().contains(&format!("'{id}'")),
                "{id} create: {err:?}"
            );
            let handle = agents_core::PersistenceHandle {
                provider: id.chars().take(64).collect(),
                session_id: "sess-1".into(),
                native_handle: None,
                metadata: None,
            };
            let err = client.resume_session(&handle, &config).await.err().unwrap();
            assert!(
                matches!(err, agents_core::AgentsError::InvalidConfig(_))
                    && err.to_string().contains("thinkingOptionId"),
                "{id} resume: {err:?}"
            );
        }
    }

    #[test]
    fn custom_extends_inherits_provider_options_capability() {
        // `extends` inherits the base driver's options surface:
        // claude/codex/opencode profiles accept their known set,
        // every other base (pi/acp/mock/muse and the ACP
        // built-ins, opencode-acp included) rejects any
        // non-null value key-specific; null-only passes all.
        let mut overrides = HashMap::new();
        for (id, extends) in [
            ("my-claude", "claude"),
            ("my-codex", "codex"),
            ("my-opencode", "opencode"),
            ("my-pi", "pi"),
            ("my-mock", "mock"),
            ("my-muse", "muse"),
            ("my-cursor", "cursor"),
            ("my-opencode-acp", "opencode-acp"),
        ] {
            overrides.insert(
                id.to_string(),
                ProviderOverride {
                    extends: Some(extends.to_string()),
                    ..Default::default()
                },
            );
        }
        overrides.insert(
            "my-acp".to_string(),
            ProviderOverride {
                extends: Some("acp".to_string()),
                command: Some(agents_core::ProviderCommand::Argv(vec![
                    "my-agent".into(),
                    "acp".into(),
                ])),
                ..Default::default()
            },
        );
        let registry = registry_with_overrides(&overrides);
        let known: HashMap<String, HashMap<String, serde_json::Value>> = HashMap::from([
            (
                "my-claude".to_string(),
                HashMap::from([("effort".to_string(), serde_json::json!("high"))]),
            ),
            (
                "my-codex".to_string(),
                HashMap::from([("plan_mode".to_string(), serde_json::json!(true))]),
            ),
            (
                "my-opencode".to_string(),
                HashMap::from([("variant".to_string(), serde_json::json!("high"))]),
            ),
        ]);
        for (id, expected) in [
            ("my-claude", Some(true)),
            ("my-codex", Some(true)),
            ("my-opencode", Some(true)),
            ("my-pi", Some(false)),
            ("my-mock", Some(false)),
            ("my-muse", Some(false)),
            ("my-cursor", Some(false)),
            ("my-opencode-acp", Some(false)),
            ("my-acp", Some(false)),
        ] {
            let client = registry
                .get(id)
                .unwrap_or_else(|| panic!("{id} registered"));
            assert_eq!(
                client.capabilities_snapshot().supports_provider_options,
                expected,
                "{id}"
            );
            let options = known
                .get(id)
                .cloned()
                .unwrap_or_else(|| HashMap::from([("fast".to_string(), serde_json::json!(true))]));
            let result = client.validate_provider_options(Some(&options));
            assert_eq!(result.is_ok(), expected == Some(true), "{id}: {result:?}");
            if expected != Some(true) {
                let err = result.unwrap_err();
                assert!(
                    err.to_string().contains("providerOptions.fast")
                        && err.to_string().contains(&format!("'{id}'")),
                    "{id}: {err}"
                );
            }
            // Null-only passes: a known key for consuming
            // drivers (unknown keys reject even when null), any
            // key for non-consuming drivers.
            let null_key = known
                .get(id)
                .and_then(|options| options.keys().next().cloned())
                .unwrap_or_else(|| "fast".to_string());
            let null_only = HashMap::from([(null_key, serde_json::Value::Null)]);
            assert!(
                client.validate_provider_options(Some(&null_only)).is_ok(),
                "{id} null-only"
            );
            assert!(
                client.validate_provider_options(None).is_ok(),
                "{id} absent"
            );
        }
    }

    #[tokio::test]
    async fn unsupported_builtins_reject_provider_options_at_session_creation() {
        // Pi/ACP/mock/muse consume no providerOptions: explicit
        // InvalidConfig at create AND resume, before any spawn,
        // never a silently dropped record. Claude/Codex/OpenCode
        // are the consuming drivers (known-set tests in their
        // modules).
        let registry = builtin_registry();
        for id in [
            "mock",
            "pi",
            "muse",
            "cursor",
            "kimi",
            "kiro",
            "trae",
            "copilot",
            "antigravity",
            "opencode-acp",
        ] {
            let client = registry
                .get(id)
                .unwrap_or_else(|| panic!("{id} registered"));
            let config = agents_core::AgentSessionConfig {
                provider: id.chars().take(64).collect(),
                cwd: "/tmp".into(),
                provider_options: Some(HashMap::from([(
                    "fast".to_string(),
                    serde_json::json!(true),
                )])),
                ..Default::default()
            };
            let err = client.create_session(&config).await.err().unwrap();
            assert!(
                matches!(err, agents_core::AgentsError::InvalidConfig(_))
                    && err.to_string().contains("providerOptions.fast")
                    && err.to_string().contains(&format!("'{id}'")),
                "{id} create: {err:?}"
            );
            let handle = agents_core::PersistenceHandle {
                provider: id.chars().take(64).collect(),
                session_id: "sess-1".into(),
                native_handle: None,
                metadata: None,
            };
            let err = client.resume_session(&handle, &config).await.err().unwrap();
            assert!(
                matches!(err, agents_core::AgentsError::InvalidConfig(_))
                    && err.to_string().contains("providerOptions.fast"),
                "{id} resume: {err:?}"
            );
        }
    }

    #[tokio::test]
    async fn mcp_server_fields_validated_per_driver_format() {
        // Only proven wire shapes deliver mcpServers fields:
        // Claude carries sse/headers/alwaysLoad, Codex (stdio
        // + http url only) rejects all three key-specific,
        // ACP rejects alwaysLoad (http/sse pass this
        // pre-spawn validate while mcpCapabilities is
        // unknown; the learned gate at create/resume is
        // covered in acp.rs), and no-MCP drivers
        // (opencode serve/pi/muse) reject any server. Mock
        // records the config, so it accepts. Rejection is an
        // explicit InvalidConfig at session create AND resume,
        // before any spawn; `extends` inherits the base
        // driver's format.
        use agents_core::provider::McpServerConfig;
        let stdio = |always_load| {
            HashMap::from([(
                "docs".to_string(),
                McpServerConfig::Stdio {
                    command: "docs-mcp".into(),
                    args: None,
                    env: None,
                    always_load,
                },
            )])
        };
        let http_headers = HashMap::from([(
            "docs".to_string(),
            McpServerConfig::Http {
                url: "https://example.invalid/mcp".into(),
                headers: Some(HashMap::from([(
                    "Authorization".to_string(),
                    "Bearer secret".to_string(),
                )])),
                always_load: None,
            },
        )]);
        let sse = HashMap::from([(
            "docs".to_string(),
            McpServerConfig::Sse {
                url: "https://example.invalid/sse".into(),
                headers: None,
                always_load: None,
            },
        )]);
        let registry = builtin_registry();
        // (provider, servers, accepted, error key fragment)
        let cases: Vec<(&str, HashMap<String, McpServerConfig>, bool, &str)> = vec![
            ("claude", stdio(Some(true)), true, ""),
            ("claude", http_headers.clone(), true, ""),
            ("claude", sse.clone(), true, ""),
            ("mock", stdio(Some(true)), true, ""),
            ("codex", stdio(None), true, ""),
            ("codex", stdio(Some(true)), false, ".alwaysLoad"),
            ("codex", http_headers.clone(), false, ".headers"),
            ("codex", sse.clone(), false, ".type"),
            ("cursor", http_headers.clone(), true, ""),
            ("cursor", sse.clone(), true, ""),
            ("cursor", stdio(Some(true)), false, ".alwaysLoad"),
            ("opencode-acp", stdio(Some(true)), false, ".alwaysLoad"),
            ("opencode", stdio(None), false, "mcpServers"),
            ("pi", stdio(None), false, "mcpServers"),
            ("muse", stdio(None), false, "mcpServers"),
        ];
        for (id, servers, accepted, fragment) in &cases {
            let client = registry
                .get(id)
                .unwrap_or_else(|| panic!("{id} registered"));
            let result = client.validate_mcp_servers(Some(servers));
            assert_eq!(result.is_ok(), *accepted, "{id}: {result:?}");
            if !accepted {
                let err = result.unwrap_err();
                assert!(
                    matches!(err, agents_core::AgentsError::InvalidConfig(_))
                        && err.to_string().contains(fragment)
                        && err.to_string().contains(&format!("'{id}'"))
                        && !err.to_string().contains("secret"),
                    "{id}: {err}"
                );
                // Session create/resume reject the same way,
                // before any spawn/server contact.
                let config = agents_core::AgentSessionConfig {
                    provider: id.chars().take(64).collect(),
                    cwd: "/tmp".into(),
                    mcp_servers: Some(servers.clone()),
                    ..Default::default()
                };
                let err = client.create_session(&config).await.err().unwrap();
                assert!(
                    matches!(err, agents_core::AgentsError::InvalidConfig(_))
                        && err.to_string().contains(fragment),
                    "{id} create: {err:?}"
                );
                let handle = agents_core::PersistenceHandle {
                    provider: id.chars().take(64).collect(),
                    session_id: "sess-1".into(),
                    native_handle: None,
                    metadata: None,
                };
                let err = client.resume_session(&handle, &config).await.err().unwrap();
                assert!(
                    matches!(err, agents_core::AgentsError::InvalidConfig(_))
                        && err.to_string().contains(fragment),
                    "{id} resume: {err:?}"
                );
            }
        }
        // Custom profiles inherit the base driver's format.
        let mut overrides = HashMap::new();
        for (id, extends) in [
            ("my-claude", "claude"),
            ("my-codex", "codex"),
            ("my-cursor", "cursor"),
            ("my-pi", "pi"),
            ("my-muse", "muse"),
        ] {
            overrides.insert(
                id.to_string(),
                ProviderOverride {
                    extends: Some(extends.to_string()),
                    ..Default::default()
                },
            );
        }
        let registry = registry_with_overrides(&overrides);
        for (id, servers, accepted) in [
            ("my-claude", stdio(Some(true)), true),
            ("my-codex", http_headers.clone(), false),
            ("my-codex", stdio(None), true),
            ("my-cursor", stdio(Some(true)), false),
            ("my-pi", stdio(None), false),
            ("my-muse", stdio(None), false),
        ] {
            let client = registry
                .get(id)
                .unwrap_or_else(|| panic!("{id} registered"));
            assert_eq!(
                client.validate_mcp_servers(Some(&servers)).is_ok(),
                accepted,
                "{id}"
            );
        }
    }

    #[tokio::test]
    async fn custom_provider_first_model_is_catalog_default() {
        // A custom provider's first configured model is the
        // session default; without it the CLI's own default
        // model leaks to a custom endpoint that may not serve
        // it (dogfood loop 8, claude-ultra).
        let mut overrides = HashMap::new();
        overrides.insert(
            "claude-ultra".to_string(),
            ProviderOverride {
                extends: Some("claude".to_string()),
                models: vec!["xxx".into(), "yyy".into()],
                ..Default::default()
            },
        );
        let registry = registry_with_overrides(&overrides);
        let catalog = registry
            .get("claude-ultra")
            .unwrap()
            .fetch_catalog()
            .await
            .unwrap();
        assert_eq!(catalog.models[0].id, "xxx");
        assert_eq!(catalog.models[0].is_default, Some(true));
        assert_eq!(catalog.models[1].is_default, Some(false));
        // Built-in catalogs flag no default: CLI default stands.
        let builtin = registry
            .get("claude")
            .unwrap()
            .fetch_catalog()
            .await
            .unwrap();
        assert!(builtin.models.iter().all(|m| m.is_default != Some(true)));
    }

    #[tokio::test]
    async fn additional_models_merge_relabel_append_and_default() {
        let over: ProviderOverride = serde_json::from_value(serde_json::json!({
            "extends": "claude",
            "models": [{ "id": "base-1", "label": "Base" }],
            "additionalModels": [
                { "id": "base-1", "label": "Relabeled" },
                { "id": "experimental", "label": "Experimental", "isDefault": true }
            ]
        }))
        .unwrap();
        let mut overrides = HashMap::new();
        overrides.insert("claude-plus".to_string(), over);
        let registry = registry_with_overrides(&overrides);
        let catalog = registry
            .get("claude-plus")
            .unwrap()
            .fetch_catalog()
            .await
            .unwrap();
        assert_eq!(catalog.models.len(), 2);
        assert_eq!(catalog.models[0].label, "Relabeled");
        assert_eq!(catalog.models[0].is_default, Some(false));
        assert_eq!(catalog.models[1].id, "experimental");
        assert_eq!(catalog.models[1].is_default, Some(true));
        assert!(catalog.models.iter().all(|m| m.provider == "claude-plus"));
    }

    #[test]
    fn custom_provider_extends_codex_with_env_and_models() {
        let mut overrides = HashMap::new();
        overrides.insert(
            "codex-ultra".to_string(),
            ProviderOverride {
                extends: Some("codex".to_string()),
                label: Some("Codex Ultra".to_string()),
                command: None,
                args: vec![
                    std::borrow::Cow::Borrowed("--profile").to_string(),
                    std::borrow::Cow::Borrowed("ultra").to_string(),
                ],
                env: HashMap::from([("CODEX_HOME".to_string(), "/tmp/x".to_string())]),
                models: vec!["xxx".into()],
                agents_tools: None,
                ..Default::default()
            },
        );
        overrides.insert(
            "Bad Id".to_string(),
            ProviderOverride {
                extends: Some("codex".to_string()),
                ..Default::default()
            },
        );
        overrides.insert(
            "mystery".to_string(),
            ProviderOverride {
                extends: Some("nope".to_string()),
                ..Default::default()
            },
        );
        let registry = registry_with_overrides(&overrides);
        assert!(registry.get("codex-ultra").is_some());
        assert!(registry.get("Bad Id").is_none());
        assert!(registry.get("mystery").is_none());
        assert!(registry.get("codex").is_some());
    }

    #[test]
    fn disabled_provider_is_hidden_from_registry() {
        let mut overrides = HashMap::new();
        overrides.insert(
            "claude".to_string(),
            ProviderOverride {
                enabled: Some(false),
                ..Default::default()
            },
        );
        overrides.insert(
            "hidden-ultra".to_string(),
            ProviderOverride {
                extends: Some("codex".to_string()),
                enabled: Some(false),
                ..Default::default()
            },
        );
        let registry = registry_with_overrides(&overrides);
        assert!(registry.get("claude").is_none());
        assert!(registry.get("hidden-ultra").is_none());
        assert!(registry.get("codex").is_some());
        // Disabled providers never appear in a catalog listing.
        assert!(!registry.providers().iter().any(|id| id == "claude"));
        assert!(!registry.providers().iter().any(|id| id == "hidden-ultra"));
    }

    fn overrides_from_json(json: serde_json::Value) -> HashMap<String, ProviderOverride> {
        serde_json::from_value(json).unwrap()
    }

    #[test]
    fn provider_fingerprints_stable_across_rebuild_and_change_with_env() {
        // Rebuild-all (daemon patch / MCP reload) with the
        // same config yields identical fingerprints, so live
        // sessions are kept; changing one provider's env
        // changes only that provider's fingerprint.
        let build = |env: &str| {
            registry_with_overrides_and_claude_settings(
                &overrides_from_json(serde_json::json!({
                    "prov-a": { "extends": "claude", "env": { "TOKEN": env } },
                    "prov-b": { "extends": "claude", "env": { "TOKEN": "same" } }
                })),
                None,
            )
        };
        let first = build("old");
        let rebuilt = build("old");
        for id in ["prov-a", "prov-b", "claude", "codex"] {
            assert!(first.fingerprint(id).is_some(), "{id}");
            assert_eq!(first.fingerprint(id), rebuilt.fingerprint(id), "{id}");
        }
        let changed = build("new");
        assert_ne!(first.fingerprint("prov-a"), changed.fingerprint("prov-a"));
        assert_eq!(first.fingerprint("prov-b"), changed.fingerprint("prov-b"));
        assert_eq!(first.fingerprint("claude"), changed.fingerprint("claude"));
    }

    #[tokio::test]
    async fn unknown_mode_rejected_at_create_and_resume_static_drivers() {
        // Every static-spec driver validates the mode at
        // session create/resume against its own spec, so a
        // legacy record carrying a typo fails explicitly
        // instead of landing on the driver default
        // (workspace-write / build / Pi ignoring it) while
        // runtime info stamps the typo. ACP ids are excluded:
        // pre-spawn their modes are unknown (empty catalog,
        // incomplete) and validation runs against the
        // advertised values after spawn (acp.rs tests).
        let registry = registry_with_overrides_and_claude_settings(&HashMap::new(), None);
        for id in ["mock", "claude", "codex", "opencode", "pi", "muse"] {
            let client = registry.get(id).unwrap();
            let bad = agents_core::AgentSessionConfig {
                provider: id.into(),
                cwd: "/tmp".into(),
                mode_id: Some("paln".into()),
                ..Default::default()
            };
            let err = client.create_session(&bad).await.err().unwrap();
            assert!(
                matches!(err, agents_core::AgentsError::InvalidConfig(_))
                    && err
                        .to_string()
                        .contains(&format!("unknown mode 'paln' for provider '{id}'")),
                "{id} create: {err:?}"
            );
            let handle = agents_core::PersistenceHandle {
                provider: id.into(),
                session_id: "sess-1".into(),
                native_handle: None,
                metadata: None,
            };
            let err = client.resume_session(&handle, &bad).await.err().unwrap();
            assert!(
                matches!(err, agents_core::AgentsError::InvalidConfig(_)),
                "{id} resume: {err:?}"
            );
        }
        // ACP pre-spawn catalogs publish no synthetic mode:
        // modes empty, no default, incomplete — so a real
        // advertised mode (plan/build/...) is not blocked by
        // core catalog validation before the first spawn.
        for id in ["copilot", "antigravity", "cursor", "opencode-acp"] {
            let catalog = registry.get(id).unwrap().fetch_catalog().await.unwrap();
            assert!(catalog.modes.is_empty(), "{id} pre-spawn modes");
            assert_eq!(catalog.default_mode_id, None, "{id} default mode");
            assert_eq!(catalog.incomplete, Some(true), "{id} incomplete");
        }
    }

    #[tokio::test]
    async fn static_catalogs_incomplete_until_models_configured() {
        // Claude/Codex static lists are partial
        // (incomplete: true); explicit `models` replaces them
        // and is complete; `additionalModels` over the static
        // base stays incomplete. Pi/OpenCode/ACP have empty
        // built-in model lists, so an `additionalModels`-only
        // entry is a non-empty list that must still stay
        // incomplete — only explicit `models` completes it
        // (ACP also needs advertised modes, below). The mock
        // catalog is fixed in-process and complete.
        let registry = registry_with_overrides_and_claude_settings(&HashMap::new(), None);
        for id in ["claude", "codex", "pi", "opencode"] {
            let catalog = registry.get(id).unwrap().fetch_catalog().await.unwrap();
            assert_eq!(catalog.incomplete, Some(true), "{id} static");
        }
        for id in ["claude", "codex"] {
            let catalog = registry.get(id).unwrap().fetch_catalog().await.unwrap();
            assert!(!catalog.models.is_empty(), "{id} static models");
        }
        let catalog = registry.get("mock").unwrap().fetch_catalog().await.unwrap();
        assert_eq!(catalog.incomplete, Some(false), "mock complete");
        let registry = registry_with_overrides_and_claude_settings(
            &overrides_from_json(serde_json::json!({
                "claude": { "models": ["xxx"] },
                "codex": { "models": ["yyy"] },
                "claude-plus": {
                    "extends": "claude",
                    "additionalModels": ["zzz"]
                },
                "codex-plus": {
                    "extends": "codex",
                    "additionalModels": ["www"]
                },
                "pi": { "models": ["ultra/xxx"] },
                "opencode": { "models": ["ultra/xxx"] },
                "pi-plus": {
                    "extends": "pi",
                    "additionalModels": ["ultra/yyy"]
                },
                "opencode-plus": {
                    "extends": "opencode",
                    "additionalModels": ["ultra/yyy"]
                },
                "acp-custom": {
                    "extends": "acp",
                    "command": ["my-agent", "acp"],
                    "models": ["fast"]
                },
                "acp-plus": {
                    "extends": "acp",
                    "command": ["my-agent", "acp"],
                    "additionalModels": ["experimental"]
                },
                "cursor": { "models": ["fast"] },
                "cursor-plus": {
                    "extends": "cursor",
                    "additionalModels": ["experimental"]
                }
            })),
            None,
        );
        for (id, incomplete) in [
            ("claude", false),
            ("codex", false),
            ("claude-plus", true),
            ("codex-plus", true),
            ("pi", false),
            ("opencode", false),
            // Additional-only over an empty base: non-empty
            // list, still incomplete.
            ("pi-plus", true),
            ("opencode-plus", true),
            // ACP pre-spawn: modes are unknown until a
            // session advertises them, so even explicit
            // `models` stays incomplete here; the
            // explicit-vs-additional split lands once modes
            // are known (acp.rs catalog tests).
            ("acp-custom", true),
            ("acp-plus", true),
            ("cursor", true),
            ("cursor-plus", true),
        ] {
            let catalog = registry.get(id).unwrap().fetch_catalog().await.unwrap();
            assert_eq!(catalog.incomplete, Some(incomplete), "{id}");
            assert!(!catalog.models.is_empty(), "{id} models present");
        }
    }

    #[test]
    fn typo_config_keys_diagnose_instead_of_registering_as_written() {
        // `extend` / `enable: false` / `envPassthrough` would
        // otherwise be preserved-and-ignored: the provider runs
        // with the wrong base, stays enabled, or never receives
        // its key. Near misses diagnose and do not register; a
        // far unknown key stays forward-compatible.
        let registry = registry_with_overrides(&overrides_from_json(serde_json::json!({
            "typo-extend": { "extend": "claude", "models": ["xxx"] },
            "typo-enable": { "extends": "claude", "enable": false },
            "typo-env": { "extends": "claude", "envPassthrough": ["ULTRA_API_KEY"] },
            "typo-model": { "extends": "claude", "models": [{ "id": "xxx", "isdefault": true }] },
            "future": { "extends": "claude", "futureKnob": { "x": 1 }, "models": ["xxx"] }
        })));
        for id in ["typo-extend", "typo-enable", "typo-env", "typo-model"] {
            assert!(registry.get(id).is_none(), "{id} must not register");
        }
        assert!(registry.get("future").is_some());
        let diagnostics: HashMap<&str, &str> = registry
            .diagnostics()
            .iter()
            .map(|d| (d.provider.as_str(), d.error.as_str()))
            .collect();
        assert!(
            diagnostics["typo-extend"].contains("'extend' (did you mean 'extends'?)"),
            "{diagnostics:?}"
        );
        assert!(diagnostics["typo-enable"].contains("'enable' (did you mean 'enabled'?)"));
        assert!(
            diagnostics["typo-env"].contains("'envPassthrough' (did you mean 'envPassThrough'?)")
        );
        assert!(
            diagnostics["typo-model"].contains("'models[].isdefault' (did you mean 'isDefault'?)")
        );
        assert!(!diagnostics.contains_key("future"));
    }

    #[test]
    fn invalid_catalog_config_diagnoses_instead_of_publishing() {
        // Blank/duplicate model ids, multiple defaults in
        // one list, and blank/duplicate thinking-option ids
        // publish an ambiguous catalog; each entry diagnoses
        // and lists unavailable instead. The documented
        // cross-list shapes still register: an
        // additionalModels entry updating a models id, and
        // its isDefault overriding the models default.
        let registry = registry_with_overrides(&overrides_from_json(serde_json::json!({
            "blank-model": { "extends": "claude", "models": ["xxx", "  "] },
            "dup-model": { "extends": "claude", "models": ["xxx", { "id": "xxx", "label": "Again" }] },
            "multi-default": {
                "extends": "claude",
                "models": [
                    { "id": "xxx", "isDefault": true },
                    { "id": "yyy", "isDefault": true }
                ]
            },
            "blank-thinking": {
                "extends": "claude",
                "models": [{ "id": "xxx", "thinkingOptions": [{ "id": "" }] }]
            },
            "dup-thinking": {
                "extends": "claude",
                "additionalModels": [{
                    "id": "xxx",
                    "thinkingOptions": [{ "id": "high" }, { "id": "high", "label": "Higher" }]
                }]
            },
            "dup-additional": {
                "extends": "claude",
                "additionalModels": ["xxx", "xxx"]
            },
            "merge-ok": {
                "extends": "claude",
                "models": [{ "id": "xxx", "isDefault": true }],
                "additionalModels": [{ "id": "xxx", "label": "Relabeled" }, { "id": "yyy", "isDefault": true }]
            }
        })));
        for id in [
            "blank-model",
            "dup-model",
            "multi-default",
            "blank-thinking",
            "dup-thinking",
            "dup-additional",
        ] {
            assert!(registry.get(id).is_none(), "{id} must not register");
        }
        assert!(registry.get("merge-ok").is_some());
        let diagnostics: HashMap<&str, &str> = registry
            .diagnostics()
            .iter()
            .map(|d| (d.provider.as_str(), d.error.as_str()))
            .collect();
        assert!(
            diagnostics["blank-model"].contains("'models[1].id' must not be blank"),
            "{diagnostics:?}"
        );
        assert!(
            diagnostics["dup-model"].contains("duplicate model id 'xxx' in 'models'"),
            "{diagnostics:?}"
        );
        assert!(
            diagnostics["multi-default"].contains("more than one model isDefault ('xxx', 'yyy')"),
            "{diagnostics:?}"
        );
        assert!(
            diagnostics["blank-thinking"]
                .contains("'models[0].thinkingOptions[0].id' must not be blank"),
            "{diagnostics:?}"
        );
        assert!(
            diagnostics["dup-thinking"]
                .contains("duplicate thinking option id 'high' on model 'xxx'"),
            "{diagnostics:?}"
        );
        assert!(
            diagnostics["dup-additional"]
                .contains("duplicate model id 'xxx' in 'additionalModels'"),
            "{diagnostics:?}"
        );
        assert!(!diagnostics.contains_key("merge-ok"));
    }

    #[tokio::test]
    async fn explicit_default_model_is_the_only_default() {
        // The first-model default rule applies only when no
        // model is marked: an explicit default later in the
        // list must not publish alongside a flagged first.
        let registry = registry_with_overrides(&overrides_from_json(serde_json::json!({
            "picked": {
                "extends": "claude",
                "models": ["xxx", { "id": "yyy", "isDefault": true }]
            }
        })));
        let catalog = registry
            .get("picked")
            .unwrap()
            .fetch_catalog()
            .await
            .unwrap();
        assert_eq!(catalog.models[0].is_default, Some(false));
        assert_eq!(catalog.models[1].is_default, Some(true));
    }

    #[test]
    fn no_consumer_override_fields_diagnose_per_base() {
        // Fields the resolved base never reads must not
        // register as if applied: mock launch/models, muse
        // launch fields, and options.rpcTimeoutMs off Pi
        // diagnose naming the fields, as do ill-typed
        // rpcTimeoutMs/supportsMcpServers values. The same
        // fields on a consuming base (claude env/models,
        // muse models, Pi rpcTimeoutMs, boolean/null
        // supportsMcpServers, clientCapabilities storage)
        // register.
        let registry = registry_with_overrides(&overrides_from_json(serde_json::json!({
            "mocky": {
                "extends": "mock",
                "command": ["mock-bin"],
                "env": { "TOKEN": "x" },
                "models": ["m1"]
            },
            "musey": { "extends": "muse", "env": { "TOKEN": "x" } },
            "claude-rpc": {
                "extends": "claude",
                "options": { "rpcTimeoutMs": 5000 }
            },
            "pi-rpc-bad": {
                "extends": "pi",
                "options": { "rpcTimeoutMs": "soon" }
            },
            "mcp-string": {
                "extends": "acp",
                "command": ["my-agent", "acp"],
                "options": { "supportsMcpServers": "false" }
            },
            "mcp-zero": {
                "extends": "claude",
                "options": { "supportsMcpServers": 0 }
            },
            "claude-ok": {
                "extends": "claude",
                "env": { "TOKEN": "x" },
                "models": ["m1"],
                "options": { "clientCapabilities": { "fs": true } }
            },
            "muse-ok": { "extends": "muse", "models": ["m1"] },
            "pi-ok": {
                "extends": "pi",
                "options": { "rpcTimeoutMs": 5000 }
            },
            "mcp-ok": {
                "extends": "acp",
                "command": ["my-agent", "acp"],
                "options": { "supportsMcpServers": false }
            },
            "mcp-null": {
                "extends": "claude",
                "options": { "supportsMcpServers": null }
            },
            "mock-off": {
                "extends": "mock",
                "env": { "TOKEN": "x" },
                "enabled": false
            }
        })));
        for id in [
            "mocky",
            "musey",
            "claude-rpc",
            "pi-rpc-bad",
            "mcp-string",
            "mcp-zero",
        ] {
            assert!(registry.get(id).is_none(), "{id} must not register");
            assert!(
                registry.listing_ids().iter().any(|listed| listed == id),
                "{id} lists with its error"
            );
        }
        for id in ["claude-ok", "muse-ok", "pi-ok", "mcp-ok", "mcp-null"] {
            assert!(registry.get(id).is_some(), "{id} registers");
            assert!(registry.diagnostic(id).is_none(), "{id} no diagnostic");
        }
        assert!(registry.diagnostic("mock-off").is_none());
        let diagnostics: HashMap<&str, &str> = registry
            .diagnostics()
            .iter()
            .map(|d| (d.provider.as_str(), d.error.as_str()))
            .collect();
        assert!(
            diagnostics["mocky"].contains("'command', 'env', 'models'")
                && diagnostics["mocky"].contains("no consumer for base 'mock'"),
            "{diagnostics:?}"
        );
        assert!(diagnostics["musey"].contains("'env'"));
        assert!(diagnostics["musey"].contains("base 'muse'"));
        assert!(diagnostics["claude-rpc"].contains("'options.rpcTimeoutMs'"));
        assert!(diagnostics["claude-rpc"].contains("base 'claude'"));
        assert!(diagnostics["pi-rpc-bad"].contains("positive integer"));
        // Ill-typed supportsMcpServers would silently read
        // as supported (MCP injected despite the intended
        // opt-out): diagnose like ill-typed rpcTimeoutMs.
        // Boolean false and null (unset) register.
        assert!(
            diagnostics["mcp-string"].contains("'options.supportsMcpServers (must be a boolean)'"),
            "{diagnostics:?}"
        );
        assert!(
            diagnostics["mcp-zero"].contains("'options.supportsMcpServers (must be a boolean)'"),
            "{diagnostics:?}"
        );
    }

    #[test]
    fn diagnostics_bound_and_sanitize_config_echoes() {
        // Diagnostics are logged verbatim and listed: a
        // hostile extends/label/description must not inject
        // escapes or build an unbounded log line.
        let long = format!("{}\u{1b}[31m{}", "x".repeat(4096), "y".repeat(4096));
        let registry = registry_with_overrides(&overrides_from_json(serde_json::json!({
            "hostile": {
                "extends": long,
                "label": long,
                "description": long
            }
        })));
        let diagnostic = registry.diagnostic("hostile").unwrap();
        assert!(diagnostic.error.len() < 2200, "{}", diagnostic.error.len());
        assert!(
            !diagnostic.error.contains('\u{1b}'),
            "{:?}",
            diagnostic.error
        );
        assert!(
            diagnostic.error.contains("[truncated"),
            "{:?}",
            diagnostic.error
        );
        let label = diagnostic.label.as_deref().unwrap();
        assert!(label.len() < 600, "{}", label.len());
        assert!(!label.contains('\u{1b}'), "{label:?}");
        let description = diagnostic.description.as_deref().unwrap();
        assert!(description.len() < 600, "{}", description.len());
        assert!(!description.contains('\u{1b}'), "{description:?}");
    }

    #[test]
    fn invalid_entries_collect_diagnostics_not_silent_drops() {
        let registry = registry_with_overrides(&overrides_from_json(serde_json::json!({
            "Bad Id": { "extends": "codex" },
            "mystery": { "extends": "nope", "label": "Mystery", "order": 5 },
            "no-command": { "extends": "acp", "label": "No Command" },
            "empty-command": { "extends": "claude", "command": [] },
            "blank-command": { "extends": "acp", "command": [""] },
            "omp": { "enabled": true },
            "omp-work": { "extends": "omp", "command": ["omp"] },
            "claude": { "command": "" },
            "hidden": { "extends": "nope", "enabled": false },
            "omp-off": { "extends": "omp", "enabled": false }
        })));
        let diagnostics: HashMap<&str, &str> = registry
            .diagnostics()
            .iter()
            .map(|d| (d.provider.as_str(), d.error.as_str()))
            .collect();
        assert!(
            diagnostics["Bad Id"].contains("invalid provider id"),
            "{diagnostics:?}"
        );
        assert!(diagnostics["mystery"].contains("unknown extends 'nope'"));
        assert!(diagnostics["no-command"].contains("requires a 'command'"));
        assert!(diagnostics["empty-command"].contains("'command' is empty"));
        assert!(diagnostics["blank-command"].contains("'command' is empty"));
        assert!(diagnostics["omp"].contains("'omp' is not wired"));
        assert!(diagnostics["omp-work"].contains("'omp' is not wired"));
        // Empty command on a built-in: the built-in is
        // unregistered, not left running its default binary
        // behind the diagnostic.
        assert!(diagnostics["claude"].contains("'command' is empty"));
        assert!(registry.get("claude").is_none());
        assert_eq!(
            registry.diagnostic("claude").unwrap().label.as_deref(),
            Some("Claude Code")
        );
        // Disabled entries are intentional: no diagnostic, hidden.
        assert!(!diagnostics.contains_key("hidden"));
        assert!(!diagnostics.contains_key("omp-off"));
        assert!(registry.get("hidden").is_none());
        // Broken customs do not register, but list with their error.
        for id in ["mystery", "no-command", "empty-command", "omp", "claude"] {
            assert!(registry.get(id).is_none(), "{id}");
            assert!(registry.listing_ids().iter().any(|listed| listed == id));
            assert!(!registry.providers().iter().any(|listed| listed == id));
        }
        // Diagnostic metadata (label/order) is preserved for listings.
        let mystery = registry.diagnostic("mystery").unwrap();
        assert_eq!(mystery.label.as_deref(), Some("Mystery"));
        assert_eq!(mystery.order, Some(5.0));
    }

    #[tokio::test]
    async fn diagnostics_and_order_surface_in_provider_catalogs() {
        let registry = registry_with_overrides(&overrides_from_json(serde_json::json!({
            "zeta": { "extends": "claude", "label": "Zeta", "description": "Last custom", "order": 2 },
            "alpha": { "extends": "codex", "label": "Alpha", "description": "First custom", "order": 1 },
            "mystery": { "extends": "nope", "order": 0 }
        })));
        let home = tempfile::tempdir().unwrap();
        let core =
            agents_core::AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf()));
        core.register_provider_registry(registry).await;
        assert_eq!(core.provider_diagnostics().await.len(), 1);
        let entries = core.provider_catalogs(None).await.unwrap();
        let ids: Vec<&str> = entries.iter().map(|e| e.provider.as_str()).collect();
        // Explicit orders first (mystery 0, alpha 1, zeta 2),
        // then unordered built-ins alphabetically.
        assert_eq!(&ids[..3], ["mystery", "alpha", "zeta"], "{ids:?}");
        assert_eq!(ids[3], "antigravity");
        let mystery = &entries[0];
        assert!(!mystery.available);
        assert!(!mystery.runnable);
        assert!(mystery
            .error
            .as_deref()
            .unwrap()
            .contains("unknown extends"));
        let alpha = &entries[1];
        assert_eq!(alpha.label.as_deref(), Some("Alpha"));
        assert_eq!(alpha.description.as_deref(), Some("First custom"));
        assert_eq!(alpha.order, Some(1.0));
        assert!(alpha.error.is_none());
        assert!(alpha.runnable);
        // A single diagnostic id lists its error entry instead of
        // provider_unavailable; a truly unknown id still errors.
        let one = core.provider_catalogs(Some("mystery")).await.unwrap();
        assert_eq!(one.len(), 1);
        assert!(one[0].error.is_some());
        assert!(core.provider_catalogs(Some("nope")).await.is_err());
    }

    #[tokio::test]
    async fn broken_builtin_entry_unregisters_default_client() {
        // Every diagnostic kind on a built-in id — typo
        // `enable: false` (the user meant to disable it),
        // unknown `extends`, `extends: "omp"`, empty `command`,
        // `extends: "acp"` without a command — unregisters the
        // built-in instead of leaving the default client
        // runnable behind an `error` listing. ACP built-ins
        // (copilot) behave the same as CLI built-ins (claude).
        for (id, entry, needle) in [
            ("claude", serde_json::json!({ "enable": false }), "'enable'"),
            (
                "claude",
                serde_json::json!({ "extends": "nope" }),
                "unknown extends 'nope'",
            ),
            (
                "claude",
                serde_json::json!({ "extends": "omp" }),
                "'omp' is not wired",
            ),
            (
                "claude",
                serde_json::json!({ "command": "" }),
                "'command' is empty",
            ),
            (
                "codex",
                serde_json::json!({ "extends": "acp" }),
                "requires a 'command'",
            ),
            (
                "copilot",
                serde_json::json!({ "enable": false }),
                "'enable'",
            ),
        ] {
            let registry =
                registry_with_overrides(&overrides_from_json(serde_json::json!({ id: entry })));
            assert!(registry.get(id).is_none(), "{id} {entry} must not run");
            assert!(
                !registry.providers().iter().any(|listed| listed == id),
                "{id} {entry}"
            );
            assert!(
                registry.listing_ids().iter().any(|listed| listed == id),
                "{id} {entry} must still list"
            );
            let diagnostic = registry.diagnostic(id).expect("diagnostic");
            assert!(
                diagnostic.error.contains(needle),
                "{id} {entry}: {}",
                diagnostic.error
            );
            // The catalog entry is unavailable + non-runnable
            // with the error, never available:true + error.
            let home = tempfile::tempdir().unwrap();
            let core = agents_core::AgentsCore::new(agents_core::CoreConfig::new(
                home.path().to_path_buf(),
            ));
            core.register_provider_registry(registry).await;
            let entries = core.provider_catalogs(Some(id)).await.unwrap();
            assert_eq!(entries.len(), 1);
            assert!(!entries[0].available, "{id} {entry}");
            assert!(!entries[0].runnable, "{id} {entry}");
            assert!(entries[0].error.as_deref().unwrap().contains(needle));
            let json = serde_json::to_value(&entries[0]).unwrap();
            assert_eq!(json["available"], false, "{id} {entry}: {json}");
            assert_eq!(json["runnable"], false, "{id} {entry}: {json}");
        }
        // A valid entry for the same built-in still registers.
        let registry = registry_with_overrides(&overrides_from_json(serde_json::json!({
            "claude": { "label": "Claude Work" }
        })));
        assert!(registry.get("claude").is_some());
        assert!(registry.diagnostics().is_empty());
    }

    #[tokio::test]
    async fn muse_base_catalog_only_runnable_false() {
        // Muse (and a custom extending it) is catalog-only:
        // `available` tracks the binary, but `runnable` is
        // false so JSON consumers do not read available:true +
        // empty models as a runnable provider.
        let registry = registry_with_overrides(&overrides_from_json(serde_json::json!({
            "musey": { "extends": "muse", "label": "Musey" }
        })));
        assert!(registry.diagnostics().is_empty());
        for id in ["muse", "musey"] {
            let client = registry.get(id).expect(id);
            assert!(!client.runnable(), "{id}");
        }
        assert!(registry.get("mock").unwrap().runnable());
        assert!(registry.get("claude").unwrap().runnable());
        let home = tempfile::tempdir().unwrap();
        let core =
            agents_core::AgentsCore::new(agents_core::CoreConfig::new(home.path().to_path_buf()));
        core.register_provider_registry(registry).await;
        for id in ["muse", "musey"] {
            let entries = core.provider_catalogs(Some(id)).await.unwrap();
            assert_eq!(entries.len(), 1);
            assert!(!entries[0].runnable, "{id}");
            assert!(entries[0].models.is_empty(), "{id}");
            assert!(entries[0].error.is_none(), "{id}");
            let json = serde_json::to_value(&entries[0]).unwrap();
            assert_eq!(json["runnable"], false, "{id}: {json}");
        }
        let entries = core.provider_catalogs(Some("mock")).await.unwrap();
        assert!(entries[0].runnable);
        assert_eq!(serde_json::to_value(&entries[0]).unwrap()["runnable"], true);
    }

    #[tokio::test]
    async fn acp_models_override_and_builtin_acp_routing() {
        let registry = registry_with_overrides(&overrides_from_json(serde_json::json!({
            "my-agent": {
                "extends": "acp",
                "label": "My Agent",
                "command": ["/bin/true", "acp"],
                "models": [
                    { "id": "fast", "label": "Fast", "description": "Quick", "isDefault": true,
                      "thinkingOptions": [{ "id": "low", "label": "Low", "isDefault": true }] },
                    "smart"
                ]
            },
            "copilot": {
                "label": "Copilot Custom",
                "description": "Reconfigured built-in",
                "command": ["/bin/true"],
                "models": [{ "id": "gpt-x", "label": "GPT X" }]
            },
            "copilot-work": { "extends": "copilot", "label": "Copilot Work" },
            "antigravity": { "env": { "AGY_HOME": "/tmp/agy" } },
            "agy-work": { "extends": "antigravity", "command": ["/bin/true", "acp", "--flag"] },
            "cursor": { "label": "Cursor Custom", "models": ["cursor-model"] }
        })));
        assert!(
            registry.diagnostics().is_empty(),
            "{:?}",
            registry.diagnostics()
        );
        // Generic ACP: configured models replace the synthetic catalog.
        let catalog = registry
            .get("my-agent")
            .unwrap()
            .fetch_catalog()
            .await
            .unwrap();
        assert_eq!(catalog.models.len(), 2);
        assert_eq!(catalog.models[0].id, "fast");
        assert_eq!(catalog.models[0].description.as_deref(), Some("Quick"));
        assert_eq!(catalog.models[0].is_default, Some(true));
        assert_eq!(
            catalog.models[0].thinking_options.as_ref().unwrap()[0].id,
            "low"
        );
        assert_eq!(
            catalog.models[0].default_thinking_option_id.as_deref(),
            Some("low")
        );
        assert_eq!(catalog.models[1].is_default, Some(false));
        // Configured models alone do not complete the
        // catalog: modes unknown pre-spawn (empty, no
        // default, incomplete), never synthetic `default`
        // with `incomplete: false`.
        assert!(catalog.modes.is_empty(), "{catalog:?}");
        assert_eq!(catalog.default_mode_id, None);
        assert_eq!(catalog.incomplete, Some(true));
        // Built-in ACP override stays ACP (synthetic/configured
        // catalog, ACP capabilities), never the CLI one-shot client
        // whose copilot catalog has no models and plan mode.
        let copilot = registry.get("copilot").unwrap();
        // Pre-spawn ACP dynamic modes are unproven (the mode
        // select is learned per session), reported false;
        // the ACP catalog below is what proves the routing.
        assert!(!copilot.capabilities().supports_dynamic_modes);
        assert_eq!(copilot.capabilities().supports_http_mcp_servers, None);
        let catalog = copilot.fetch_catalog().await.unwrap();
        assert_eq!(catalog.models[0].id, "gpt-x");
        assert_eq!(catalog.models[0].provider, "copilot");
        assert_eq!(
            registry.metadata("copilot").unwrap().description.as_deref(),
            Some("Reconfigured built-in")
        );
        // Extending copilot/antigravity routes to ACP too: the
        // synthetic ACP catalog names the profile, and a
        // binary-only command keeps the built-in ACP args while a
        // full argv replaces them.
        let catalog = registry
            .get("copilot-work")
            .unwrap()
            .fetch_catalog()
            .await
            .unwrap();
        assert_eq!(catalog.models[0].id, "copilot-work-default");
        assert_eq!(catalog.models[0].label, "Copilot Work");
        let catalog = registry
            .get("antigravity")
            .unwrap()
            .fetch_catalog()
            .await
            .unwrap();
        assert_eq!(catalog.models[0].id, "antigravity-default");
        let catalog = registry
            .get("agy-work")
            .unwrap()
            .fetch_catalog()
            .await
            .unwrap();
        assert_eq!(catalog.models[0].id, "agy-work-default");
        // Built-in ACP ids without a CLI spec (cursor) accept
        // overrides instead of dropping them.
        let catalog = registry
            .get("cursor")
            .unwrap()
            .fetch_catalog()
            .await
            .unwrap();
        assert_eq!(catalog.models[0].id, "cursor-model");
        assert_eq!(
            registry.metadata("cursor").unwrap().label.as_deref(),
            Some("Cursor Custom")
        );
    }

    #[tokio::test]
    async fn detailed_model_description_and_thinking_reach_catalog() {
        let registry = registry_with_overrides(&overrides_from_json(serde_json::json!({
            "claude-ultra": {
                "extends": "claude",
                "models": [{
                    "id": "xxx",
                    "label": "XXX",
                    "description": "Ultra model",
                    "thinkingOptions": [
                        { "id": "low", "label": "Low" },
                        { "id": "high", "label": "High", "description": "Think hard", "isDefault": true }
                    ]
                }]
            }
        })));
        let catalog = registry
            .get("claude-ultra")
            .unwrap()
            .fetch_catalog()
            .await
            .unwrap();
        let model = &catalog.models[0];
        assert_eq!(model.description.as_deref(), Some("Ultra model"));
        let thinking = model.thinking_options.as_ref().unwrap();
        assert_eq!(thinking[1].description.as_deref(), Some("Think hard"));
        assert!(thinking[1].is_default);
        assert_eq!(model.default_thinking_option_id.as_deref(), Some("high"));
    }
    #[test]
    fn claude_settings_parser_reads_seven_keys_in_order() {
        let models = parse_claude_settings_models(
            r#"{
                "model": " top-model ",
                "effortLevel": "high",
                "env": {
                    "ANTHROPIC_MODEL": "env-model",
                    "ANTHROPIC_SMALL_FAST_MODEL": "small-fast",
                    "ANTHROPIC_DEFAULT_FABLE_MODEL": "fable-x",
                    "ANTHROPIC_DEFAULT_OPUS_MODEL": "opus-x",
                    "ANTHROPIC_DEFAULT_SONNET_MODEL": "sonnet-x",
                    "ANTHROPIC_DEFAULT_HAIKU_MODEL": "haiku-x",
                    "ANTHROPIC_BASE_URL": "https://example.invalid"
                }
            }"#,
        );
        assert_eq!(
            models,
            [
                "top-model",
                "env-model",
                "small-fast",
                "fable-x",
                "opus-x",
                "sonnet-x",
                "haiku-x"
            ]
        );
        // Duplicates collapse, blanks/non-strings/over-long skip.
        let long = "x".repeat(513);
        let models = parse_claude_settings_models(&format!(
            r#"{{"model":"dup","env":{{"ANTHROPIC_MODEL":"dup","ANTHROPIC_SMALL_FAST_MODEL":"  ","ANTHROPIC_DEFAULT_OPUS_MODEL":42,"ANTHROPIC_DEFAULT_SONNET_MODEL":"{long}","ANTHROPIC_DEFAULT_HAIKU_MODEL":"kept"}}}}"#
        ));
        assert_eq!(models, ["dup", "kept"]);
        // Malformed / non-object / env-not-object: no ids, no error.
        for text in ["{not json", "[]", "\"model\"", ""] {
            assert!(parse_claude_settings_models(text).is_empty(), "{text}");
        }
        assert_eq!(
            parse_claude_settings_models(r#"{"model":"m","env":"nope"}"#),
            ["m"]
        );
    }

    #[test]
    fn claude_settings_loader_is_capped_and_forgiving() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        assert!(load_claude_settings_models(&path).is_empty(), "missing");
        std::fs::write(&path, r#"{"model":"from-file"}"#).unwrap();
        assert_eq!(load_claude_settings_models(&path), ["from-file"]);
        std::fs::write(&path, "{malformed").unwrap();
        assert!(load_claude_settings_models(&path).is_empty());
        // Oversized: refused whole, never partially parsed.
        let mut big = String::from(r#"{"model":"too-big","pad":""#);
        big.push_str(&"x".repeat(MAX_CLAUDE_SETTINGS_BYTES as usize));
        big.push_str(r#""}"#);
        std::fs::write(&path, big).unwrap();
        assert!(load_claude_settings_models(&path).is_empty());
    }

    async fn catalog_model_ids(registry: &ProviderRegistry, id: &str) -> Vec<String> {
        registry
            .get(id)
            .unwrap()
            .fetch_catalog()
            .await
            .unwrap()
            .models
            .iter()
            .map(|model| model.id.clone())
            .collect()
    }

    #[tokio::test]
    async fn claude_settings_discovery_builtin_only_replace_and_append() {
        let discovered = vec!["gateway-model".to_string(), "claude-opus-4-6".to_string()];
        // Built-in only: appended after the first-party list,
        // an id already listed is not duplicated, and a custom
        // provider extending claude does not inherit discovery.
        let registry = registry_with_discovered_claude_models(
            &overrides_from_json(serde_json::json!({
                "claude-gateway": { "extends": "claude", "label": "Gateway" }
            })),
            &discovered,
        );
        assert_eq!(
            catalog_model_ids(&registry, "claude").await,
            ["claude-opus-4-6", "gateway-model"]
        );
        assert_eq!(
            catalog_model_ids(&registry, "claude-gateway").await,
            ["claude-opus-4-6"]
        );
        let catalog = registry
            .get("claude")
            .unwrap()
            .fetch_catalog()
            .await
            .unwrap();
        assert!(catalog.models.iter().all(|m| m.is_default != Some(true)));
        assert_eq!(catalog.models[1].label, "gateway-model");

        // `models` on built-in claude replaces first-party +
        // discovered; `additionalModels` appends over `models`.
        let registry = registry_with_discovered_claude_models(
            &overrides_from_json(serde_json::json!({
                "claude": {
                    "models": [{ "id": "only-this", "label": "Only" }],
                    "additionalModels": [{ "id": "plus-this", "label": "Plus" }]
                }
            })),
            &discovered,
        );
        assert_eq!(
            catalog_model_ids(&registry, "claude").await,
            ["only-this", "plus-this"]
        );

        // `additionalModels` alone appends over first-party +
        // discovered; a label-only override keeps discovery.
        let registry = registry_with_discovered_claude_models(
            &overrides_from_json(serde_json::json!({
                "claude": {
                    "label": "Claude Renamed",
                    "additionalModels": [{ "id": "curated", "label": "Curated" }]
                }
            })),
            &discovered,
        );
        assert_eq!(
            catalog_model_ids(&registry, "claude").await,
            ["claude-opus-4-6", "gateway-model", "curated"]
        );
        let registry = registry_with_discovered_claude_models(
            &overrides_from_json(serde_json::json!({
                "claude": { "label": "Claude Renamed" }
            })),
            &discovered,
        );
        assert_eq!(
            catalog_model_ids(&registry, "claude").await,
            ["claude-opus-4-6", "gateway-model"]
        );

        // Public path-based entry point reads the file.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        std::fs::write(&path, r#"{"env":{"ANTHROPIC_MODEL":"file-model"}}"#).unwrap();
        let registry = registry_with_overrides_and_claude_settings(&HashMap::new(), Some(&path));
        assert_eq!(
            catalog_model_ids(&registry, "claude").await,
            ["claude-opus-4-6", "file-model"]
        );
        let registry = registry_with_overrides_and_claude_settings(&HashMap::new(), None);
        assert_eq!(
            catalog_model_ids(&registry, "claude").await,
            ["claude-opus-4-6"]
        );
    }

    #[tokio::test]
    async fn pi_opencode_custom_first_model_is_catalog_default() {
        for (id, extends) in [("pi-ultra", "pi"), ("opencode-ultra", "opencode")] {
            let mut overrides = HashMap::new();
            overrides.insert(
                id.to_string(),
                ProviderOverride {
                    extends: Some(extends.to_string()),
                    models: vec!["xxx".into(), "yyy".into()],
                    ..Default::default()
                },
            );
            let registry = registry_with_overrides(&overrides);
            let catalog = registry.get(id).unwrap().fetch_catalog().await.unwrap();
            assert_eq!(catalog.models[0].id, "xxx", "{id}");
            assert_eq!(catalog.models[0].is_default, Some(true), "{id}");
        }
        // additionalModels-only: first additional is default.
        let over: ProviderOverride = serde_json::from_value(serde_json::json!({
            "extends": "pi",
            "additionalModels": [{ "id": "xxx" }, { "id": "yyy" }],
        }))
        .unwrap();
        let mut overrides = HashMap::new();
        overrides.insert("pi-extra".to_string(), over);
        let registry = registry_with_overrides(&overrides);
        let catalog = registry
            .get("pi-extra")
            .unwrap()
            .fetch_catalog()
            .await
            .unwrap();
        let default = catalog
            .models
            .iter()
            .find(|m| m.is_default == Some(true))
            .expect("a default model");
        assert_eq!(default.id, "xxx");
    }
    #[test]
    fn provider_override_cap_and_id_length() {
        assert!(!valid_custom_id(&"a".repeat(65)));
        assert!(valid_custom_id(&"a".repeat(64)));
        let overrides: HashMap<String, ProviderOverride> = (0..300)
            .map(|i| (format!("p{i:03}"), ProviderOverride::default()))
            .collect();
        let registry = registry_with_overrides(&overrides);
        assert!(registry.listing_ids().len() <= MAX_PROVIDER_OVERRIDES + 32);
        // The cap keeps the 256 lexicographically smallest
        // ids: p255 (the 256th) is in, p256 is excess.
        let listing = registry.listing_ids();
        assert!(listing.iter().any(|id| id == "p255"), "{listing:?}");
        assert!(!listing.iter().any(|id| id == "p256"), "{listing:?}");
    }
}
