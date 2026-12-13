//! Built-in provider registry: mock + CLI providers + ACP providers,
//! plus custom providers from `agents.providers` in config.json.

use crate::acp::{builtin_acp_specs, AcpClient, AcpSpec};
use crate::claude::ClaudeClient;
use crate::cli::{builtin_specs, CliProviderClient};
use crate::codex::CodexClient;
use crate::mock::MockClient;
use crate::opencode::OpenCodeClient;
use crate::pi::PiClient;
use agents_core::provider::AgentModelDefinition;
use agents_core::{ProviderOverride, ProviderRegistry};
use std::collections::HashMap;
use std::sync::Arc;

fn leak(s: &str) -> &'static str {
    // Custom provider ids/labels/binaries come from the operator's
    // config file, bounded in count; specs are 'static by design.
    Box::leak(s.to_string().into_boxed_str())
}

fn valid_custom_id(id: &str) -> bool {
    let mut chars = id.chars();
    matches!(chars.next(), Some(c) if c.is_ascii_lowercase())
        && id
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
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
/// `extends` a built-in CLI provider (claude/codex/opencode/…) or
/// `"acp"`, with optional label/command/args/env/models. Overrides
/// with an invalid id or unknown `extends` are skipped (the config
/// is operator-authored; a typo must not take the daemon down).
/// An override whose id matches a built-in reconfigures that
/// built-in in place.
pub fn registry_with_overrides(overrides: &HashMap<String, ProviderOverride>) -> ProviderRegistry {
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(MockClient::new()));
    for spec in builtin_specs() {
        if spec.base_id == "codex" {
            // AppServer is the registered Codex driver (turn/steer/
            // interrupt/resume proven real, dogfood loop 3); the
            // one-shot exec path stays in cli.rs unregistered.
            registry.register(Arc::new(CodexClient::from_spec(spec)));
        } else if spec.base_id == "opencode" {
            // Serve is the registered OpenCode driver (per-spawn
            // password, HTTP prompt body; proven real loop 3).
            registry.register(Arc::new(OpenCodeClient::from_spec(spec)));
        } else if spec.base_id == "claude" {
            // Interactive stream-json is the registered Claude
            // driver (turn/steer-queue/interrupt/resume proven
            // real, dogfood loop 7); one-shot stays in cli.rs.
            registry.register(Arc::new(ClaudeClient::from_spec(spec)));
        } else if spec.base_id == "pi" {
            // Pi RPC is the registered Pi driver (turn/steer/
            // abort/resume/fork proven real, dogfood loop 4).
            registry.register(Arc::new(PiClient::from_spec(spec)));
        } else {
            registry.register(Arc::new(CliProviderClient::new(spec)));
        }
    }
    for spec in builtin_acp_specs() {
        registry.register(Arc::new(AcpClient::new(spec)));
    }
    let mut ids: Vec<&String> = overrides.keys().collect();
    ids.sort();
    for id in ids {
        let over = &overrides[id];
        if !valid_custom_id(id) {
            continue;
        }
        if over.enabled == Some(false) {
            registry.unregister(id);
            continue;
        }
        let extends = over.extends.as_deref().unwrap_or(id.as_str());
        if extends == "acp" {
            let Some(command) = over.command.as_ref().and_then(|c| c.binary()) else {
                continue;
            };
            let mut extra_args = over.command.as_ref().map(|c| c.args()).unwrap_or_default();
            extra_args.extend(over.args.clone());
            registry.register(Arc::new(AcpClient::new(AcpSpec {
                id: leak(id),
                label: leak(over.label.as_deref().unwrap_or(id)),
                binary: leak(command),
                args: Vec::new(),
                env: over.env.clone(),
                extra_args,
            })));
            continue;
        }
        let Some(mut spec) = builtin_specs().into_iter().find(|s| s.id == extends) else {
            continue;
        };
        spec.id = leak(id);
        if let Some(label) = &over.label {
            spec.label = leak(label);
        }
        if let Some(command) = over.command.as_ref().and_then(|c| c.binary()) {
            spec.binary = leak(command);
        }
        spec.extra_args = over.command.as_ref().map(|c| c.args()).unwrap_or_default();
        spec.extra_args.extend(over.args.clone());
        spec.env.extend(over.env.clone());
        // options.rpcTimeoutMs (Pi/OMP control-plane deadline,
        // docs/custom-providers.md); non-positive/non-numeric
        // values keep the driver default.
        spec.rpc_timeout_ms = over
            .options
            .as_ref()
            .and_then(|o| o.get("rpcTimeoutMs"))
            .and_then(|v| v.as_u64())
            .filter(|ms| *ms > 0);
        if !over.models.is_empty() {
            spec.models = over
                .models
                .iter()
                .enumerate()
                .map(|(i, m)| AgentModelDefinition {
                    provider: id.clone(),
                    id: m.id().to_string(),
                    aliases: None,
                    is_selectable: Some(true),
                    label: m.label().to_string(),
                    description: None,
                    // Explicit isDefault wins; otherwise first
                    // configured model is the session default.
                    is_default: Some(m.is_default().unwrap_or(i == 0)),
                    context_window_max_tokens: None,
                    thinking_options: None,
                    default_thinking_option_id: None,
                    legacy: None,
                })
                .collect();
        }
        if spec.base_id == "codex" {
            registry.register(Arc::new(CodexClient::from_spec(spec)));
        } else if spec.base_id == "opencode" {
            registry.register(Arc::new(OpenCodeClient::from_spec(spec)));
        } else if spec.base_id == "claude" {
            // Interactive stream-json is the registered Claude
            // driver (turn/steer-queue/interrupt/resume proven
            // real, dogfood loop 7); one-shot stays in cli.rs.
            registry.register(Arc::new(ClaudeClient::from_spec(spec)));
        } else if spec.base_id == "pi" {
            registry.register(Arc::new(PiClient::from_spec(spec)));
        } else {
            registry.register(Arc::new(CliProviderClient::new(spec)));
        }
    }
    registry
}

#[cfg(test)]
mod tests {
    use super::*;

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

    #[test]
    fn custom_provider_extends_codex_with_env_and_models() {
        let mut overrides = HashMap::new();
        overrides.insert(
            "codex-ultra".to_string(),
            ProviderOverride {
                extends: Some("codex".to_string()),
                label: Some("Codex Ultra".to_string()),
                command: None,
                args: vec!["--profile".to_string(), "ultra".to_string()],
                env: HashMap::from([("CODEX_HOME".to_string(), "/tmp/x".to_string())]),
                models: vec!["xxx".into()],
                paseo_tools: None,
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
}
