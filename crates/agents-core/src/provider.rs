//! Provider contract: `AgentClient` / `AgentSession` traits and the stream
//! event vocabulary.
//!
//! Direct port of `packages/server/src/server/agent/agent-sdk-types.ts`.
//! Providers handle their own login; configured provider env (API keys
//! included) is passed to the provider child (SECURITY.md). A provider
//! is addressed by its string id (`"claude"`, `"codex"`,
//! `"copilot"`, `"opencode"`, `"pi"`, `"antigravity"`, `"muse"`, or a custom
//! / ACP id); the core never depends on a concrete provider implementation.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use crate::agent::{AgentMetric, AgentMode, AgentSelectOption, PersistenceHandle};
use crate::error::{AgentsError, Result};

/// A provider id. `AgentProvider = string` in TS.
pub type AgentProvider = String;

/// In-process fake used by tests and `agents run --provider mock`.
pub const PROVIDER_MOCK: &str = "mock";

/// Capability flags a provider reports for a session.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentCapabilityFlags {
    pub supports_streaming: bool,
    pub supports_session_persistence: bool,
    /// The driver can list the provider's existing
    /// sessions. No built-in driver wires a listing
    /// surface, so built-ins declare `Some(false)`;
    /// absent/`None` (an embedder client that never
    /// declared it) means unknown, never unsupported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_session_listing: Option<bool>,
    pub supports_dynamic_modes: bool,
    pub supports_mcp_servers: bool,
    /// The driver delivers `AgentSessionConfig.system_prompt`
    /// to the provider through a proven system/developer prompt
    /// surface. `Some(true)` is the only value that accepts a
    /// non-blank prompt: `Some(false)` and absent/`None`
    /// (unknown, e.g. an embedder client that never declared
    /// it) both reject at agent/session creation instead of
    /// silently dropping the prompt (docs/providers.md).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_system_prompt: Option<bool>,
    /// The driver delivers `AgentSessionConfig.thinking_option_id`
    /// to the provider through a proven thinking/reasoning
    /// surface (Claude `--effort`, Codex thread config
    /// `model_reasoning_effort`, Pi `--thinking`, ACP
    /// `session/set_config_option` on an advertised
    /// `thought_level` select). `Some(true)` is the only value
    /// that accepts a non-blank id: `Some(false)` and
    /// absent/`None` (unknown, e.g. an embedder client that
    /// never declared it) both reject at agent/session
    /// creation instead of silently dropping the selection
    /// (docs/providers.md). ACP support is conditional on the
    /// agent advertising `thought_level`; a session whose
    /// agent does not advertise it rejects at creation even
    /// though the driver declares the flag.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_thinking_option: Option<bool>,
    /// The driver consumes `AgentSessionConfig.provider_options`
    /// (the merged `providerOptions`/`featureValues` record)
    /// through a proven surface (Claude launch argv, Codex
    /// thread config / one-shot `-c` overrides, OpenCode serve
    /// prompt body; the one-shot OpenCode fallback consumes a
    /// subset and rejects the rest key-specific). `Some(true)`
    /// is the only value that accepts a non-`null` option:
    /// `Some(false)` and absent/`None` (unknown, e.g. an
    /// embedder client that never declared it) both reject at
    /// agent/session creation instead of silently dropping the
    /// record (docs/providers.md). A driver declaring
    /// `Some(true)` owns key validation in
    /// [`AgentClient::validate_provider_options`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_provider_options: Option<bool>,
    /// The driver delivers http-transport `mcpServers`.
    /// ACP learns it from `initialize`
    /// (`agentCapabilities.mcpCapabilities.http`): absent/
    /// `None` pre-spawn (unknown, never unsupported),
    /// `Some(bool)` on the session and the client's learned
    /// snapshot after. Other built-in drivers do not
    /// declare it; their http delivery/rejection is
    /// governed by [`AgentClient::validate_mcp_servers`],
    /// not this flag (docs/providers.md).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_http_mcp_servers: Option<bool>,
    /// The driver receives the core tool catalog natively
    /// instead of through injected MCP. No built-in driver
    /// does (core tools ride MCP injection), so built-ins
    /// declare `Some(false)`; absent/`None` means unknown.
    // Wire key is `supportsNativeAgentsTools`; the legacy
    // `supportsNativePaseoTools` spelling is read as an alias.
    #[serde(
        default,
        rename = "supportsNativeAgentsTools",
        alias = "supportsNativePaseoTools",
        skip_serializing_if = "Option::is_none"
    )]
    pub supports_native_agents_tools: Option<bool>,
    pub supports_reasoning_stream: bool,
    pub supports_tool_invocations: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_rewind_conversation: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_fork_current: Option<bool>,
    /// Rewind also restores workspace files (alone, or
    /// together with the conversation). No built-in driver
    /// wires a file restore — rewind cuts conversation
    /// only — so built-ins declare `Some(false)` for both;
    /// absent/`None` means unknown, never unsupported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_rewind_files: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_rewind_both: Option<bool>,
    #[serde(flatten)]
    pub extra: HashMap<String, bool>,
}

impl Default for AgentCapabilityFlags {
    fn default() -> Self {
        AgentCapabilityFlags {
            supports_streaming: true,
            supports_session_persistence: true,
            supports_session_listing: None,
            supports_dynamic_modes: false,
            supports_mcp_servers: true,
            supports_system_prompt: None,
            supports_thinking_option: None,
            supports_provider_options: None,
            supports_http_mcp_servers: None,
            supports_native_agents_tools: None,
            supports_reasoning_stream: false,
            supports_tool_invocations: true,
            supports_rewind_conversation: None,
            supports_fork_current: None,
            supports_rewind_files: None,
            supports_rewind_both: None,
            extra: HashMap::new(),
        }
    }
}

/// MCP server configuration (discriminated union on `type`).
/// Serializes camelCase (`alwaysLoad`); the legacy snake_case
/// spelling stays readable.
#[derive(Clone, PartialEq, Serialize)]
#[serde(
    tag = "type",
    rename_all = "lowercase",
    rename_all_fields = "camelCase"
)]
pub enum McpServerConfig {
    Stdio {
        command: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        args: Option<Vec<String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        env: Option<HashMap<String, String>>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            alias = "always_load"
        )]
        always_load: Option<bool>,
    },
    Http {
        url: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        headers: Option<HashMap<String, String>>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            alias = "always_load"
        )]
        always_load: Option<bool>,
    },
    Sse {
        url: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        headers: Option<HashMap<String, String>>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            alias = "always_load"
        )]
        always_load: Option<bool>,
    },
}

impl McpServerConfig {
    /// The configured `alwaysLoad`, whichever transport.
    pub fn always_load(&self) -> Option<bool> {
        match self {
            McpServerConfig::Stdio { always_load, .. }
            | McpServerConfig::Http { always_load, .. }
            | McpServerConfig::Sse { always_load, .. } => *always_load,
        }
    }
}

impl std::fmt::Debug for McpServerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // env/header values hold credentials; names only.
        fn keys(map: &Option<HashMap<String, String>>) -> Vec<String> {
            let mut keys: Vec<String> = map
                .as_ref()
                .map(|m| m.keys().cloned().collect())
                .unwrap_or_default();
            keys.sort();
            keys
        }
        match self {
            McpServerConfig::Stdio {
                command,
                args,
                env,
                always_load,
            } => f
                .debug_struct("McpServerConfig::Stdio")
                .field("command", command)
                .field("args", args)
                .field("env_keys", &keys(env))
                .field("always_load", always_load)
                .finish(),
            McpServerConfig::Http {
                url,
                headers,
                always_load,
            } => f
                .debug_struct("McpServerConfig::Http")
                .field("url", url)
                .field("header_keys", &keys(headers))
                .field("always_load", always_load)
                .finish(),
            McpServerConfig::Sse {
                url,
                headers,
                always_load,
            } => f
                .debug_struct("McpServerConfig::Sse")
                .field("url", url)
                .field("header_keys", &keys(headers))
                .field("always_load", always_load)
                .finish(),
        }
    }
}

/// Manual `Deserialize`: serde cannot combine an internally
/// tagged enum with `deny_unknown_fields`, and an unknown key
/// here (`envv`, `headerz`) is a typo that would silently drop
/// the operator's env/headers — reject it instead.
impl<'de> Deserialize<'de> for McpServerConfig {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        use serde::de::Error as _;
        let value = Value::deserialize(deserializer)?;
        let obj = value
            .as_object()
            .ok_or_else(|| D::Error::custom("MCP server config must be an object"))?;
        let kind = obj
            .get("type")
            .and_then(Value::as_str)
            .ok_or_else(|| D::Error::custom("MCP server config requires 'type'"))?;
        let allowed: &[&str] = match kind {
            "stdio" => &[
                "type",
                "command",
                "args",
                "env",
                "alwaysLoad",
                "always_load",
            ],
            "http" | "sse" => &["type", "url", "headers", "alwaysLoad", "always_load"],
            other => {
                return Err(D::Error::custom(format!(
                    "unknown MCP server type '{}'",
                    bound_echo_key(other)
                )))
            }
        };
        for key in obj.keys() {
            if !allowed.contains(&key.as_str()) {
                return Err(D::Error::custom(format!(
                    "MCP server config does not accept field '{}'",
                    bound_echo_key(key)
                )));
            }
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        struct Stdio {
            #[serde(rename = "type")]
            _kind: String,
            command: String,
            #[serde(default)]
            args: Option<Vec<String>>,
            #[serde(default)]
            env: Option<HashMap<String, String>>,
            #[serde(default, alias = "always_load")]
            always_load: Option<bool>,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        struct Remote {
            #[serde(rename = "type")]
            _kind: String,
            url: String,
            #[serde(default)]
            headers: Option<HashMap<String, String>>,
            #[serde(default, alias = "always_load")]
            always_load: Option<bool>,
        }
        match kind {
            "stdio" => {
                let parsed: Stdio = serde_json::from_value(value).map_err(D::Error::custom)?;
                Ok(McpServerConfig::Stdio {
                    command: parsed.command,
                    args: parsed.args,
                    env: parsed.env,
                    always_load: parsed.always_load,
                })
            }
            "http" => {
                let parsed: Remote = serde_json::from_value(value).map_err(D::Error::custom)?;
                Ok(McpServerConfig::Http {
                    url: parsed.url,
                    headers: parsed.headers,
                    always_load: parsed.always_load,
                })
            }
            _ => {
                let parsed: Remote = serde_json::from_value(value).map_err(D::Error::custom)?;
                Ok(McpServerConfig::Sse {
                    url: parsed.url,
                    headers: parsed.headers,
                    always_load: parsed.always_load,
                })
            }
        }
    }
}

/// ACP `mcpServers` array shape: stdio servers as
/// `{name, command, args, env:[{name,value}]}`, http/sse as
/// `{name, type, url, headers:[{name,value}]}`. The ACP shape
/// has no `alwaysLoad` field: callers validate first
/// ([`validate_mcp_servers_for_format`]) so a set `alwaysLoad`
/// rejects at creation instead of being dropped here.
pub fn mcp_servers_acp(servers: &HashMap<String, McpServerConfig>) -> Value {
    let mut names: Vec<&String> = servers.keys().collect();
    names.sort();
    let mut out = Vec::new();
    for name in names {
        match &servers[name] {
            McpServerConfig::Stdio {
                command, args, env, ..
            } => {
                let env_list: Vec<Value> = env
                    .as_ref()
                    .map(|env| {
                        let mut pairs: Vec<(&String, &String)> = env.iter().collect();
                        pairs.sort();
                        pairs
                            .into_iter()
                            .map(|(k, v)| serde_json::json!({"name": k, "value": v}))
                            .collect()
                    })
                    .unwrap_or_default();
                out.push(serde_json::json!({
                    "name": name,
                    "command": command,
                    "args": args.clone().unwrap_or_default(),
                    "env": env_list,
                }));
            }
            McpServerConfig::Http { url, headers, .. } => {
                out.push(serde_json::json!({
                    "name": name, "type": "http", "url": url,
                    "headers": header_list(headers),
                }));
            }
            McpServerConfig::Sse { url, headers, .. } => {
                out.push(serde_json::json!({
                    "name": name, "type": "sse", "url": url,
                    "headers": header_list(headers),
                }));
            }
        }
    }
    Value::Array(out)
}

fn header_list(headers: &Option<HashMap<String, String>>) -> Vec<Value> {
    headers
        .as_ref()
        .map(|headers| {
            let mut pairs: Vec<(&String, &String)> = headers.iter().collect();
            pairs.sort();
            pairs
                .into_iter()
                .map(|(k, v)| serde_json::json!({"name": k, "value": v}))
                .collect()
        })
        .unwrap_or_default()
}

/// Codex thread/start `config.mcp_servers` map: stdio as
/// `{command, args, env?}`, http as `{url}`. Nothing in-tree
/// proves a Codex key for http `headers`, an `sse` transport,
/// or `alwaysLoad`, so callers validate first
/// ([`validate_mcp_servers_for_format`]): those shapes reject
/// at creation with a key-specific error instead of being
/// dropped or conflated with http here.
pub fn mcp_servers_codex_config(servers: &HashMap<String, McpServerConfig>) -> Value {
    let mut map = serde_json::Map::new();
    for (name, server) in servers {
        let value = match server {
            McpServerConfig::Stdio {
                command, args, env, ..
            } => {
                let mut v = serde_json::json!({
                    "command": command,
                    "args": args.clone().unwrap_or_default(),
                });
                if let Some(env) = env {
                    v["env"] = serde_json::json!(env);
                }
                v
            }
            McpServerConfig::Http { url, .. } | McpServerConfig::Sse { url, .. } => {
                serde_json::json!({ "url": url })
            }
        };
        map.insert(name.clone(), value);
    }
    Value::Object(map)
}

/// Claude `--mcp-config` JSON: `{"mcpServers": {...}}`. This
/// is the format `alwaysLoad` belongs to (the core
/// `McpServerConfig` shape mirrors it), so every field —
/// stdio/http/sse, `headers`, and `alwaysLoad` when set —
/// passes through.
pub fn mcp_servers_claude_json(servers: &HashMap<String, McpServerConfig>) -> String {
    let mut map = serde_json::Map::new();
    for (name, server) in servers {
        let mut value = match server {
            McpServerConfig::Stdio {
                command, args, env, ..
            } => {
                let mut v = serde_json::json!({
                    "command": command,
                    "args": args.clone().unwrap_or_default(),
                });
                if let Some(env) = env {
                    v["env"] = serde_json::json!(env);
                }
                v
            }
            McpServerConfig::Http { url, headers, .. } => {
                let mut v = serde_json::json!({ "type": "http", "url": url });
                if let Some(headers) = headers {
                    v["headers"] = serde_json::json!(headers);
                }
                v
            }
            McpServerConfig::Sse { url, headers, .. } => {
                let mut v = serde_json::json!({ "type": "sse", "url": url });
                if let Some(headers) = headers {
                    v["headers"] = serde_json::json!(headers);
                }
                v
            }
        };
        if let Some(always_load) = server.always_load() {
            value["alwaysLoad"] = serde_json::json!(always_load);
        }
        map.insert(name.clone(), value);
    }
    serde_json::json!({ "mcpServers": Value::Object(map) }).to_string()
}

/// The per-session MCP wire format a driver delivers
/// `mcpServers` through. Only shapes proven in-tree are
/// listed; a field a format cannot carry rejects at creation
/// ([`validate_mcp_servers_for_format`]) instead of being
/// silently dropped by its converter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum McpServerFormat {
    /// Claude `--mcp-config` JSON: stdio/http/sse, `headers`,
    /// and `alwaysLoad` all pass through.
    Claude,
    /// Codex thread `config.mcp_servers`: stdio and http
    /// `url` only. No in-tree proof of a header key, an `sse`
    /// transport, or `alwaysLoad`.
    Codex,
    /// ACP `mcpServers` array: stdio/http/sse with `headers`,
    /// but no `alwaysLoad` field.
    Acp,
    /// No per-session MCP surface is wired (OpenCode serve,
    /// Pi, Muse/MSP, the non-Claude one-shot fallback): any
    /// configured server rejects.
    Unsupported,
}

/// Validate `mcpServers` against the wire format a driver
/// actually delivers, key-specific (`mcpServers["<name>"].<field>`)
/// so a client can point at the exact field. Servers are
/// checked in sorted name order, so the reported key is
/// deterministic. Absent/empty maps always pass;
/// `alwaysLoad: false` and empty `headers: {}` are the
/// delivered default everywhere, so they pass formats that
/// cannot carry the field. Header values (credentials) never
/// appear in errors.
pub fn validate_mcp_servers_for_format(
    provider: &str,
    format: McpServerFormat,
    servers: Option<&HashMap<String, McpServerConfig>>,
) -> Result<()> {
    let Some(servers) = servers.filter(|servers| !servers.is_empty()) else {
        return Ok(());
    };
    if format == McpServerFormat::Claude {
        return Ok(());
    }
    let mut names: Vec<&String> = servers.keys().collect();
    names.sort();
    for name in names {
        let server = &servers[name];
        let key = format!("mcpServers[{:?}]", bound_echo_key(name));
        if format == McpServerFormat::Unsupported {
            return Err(AgentsError::InvalidConfig(format!(
                "{key}: mcpServers are not supported by provider '{provider}' \
                 (capability supportsMcpServers is false; no per-session MCP \
                 surface is wired for this driver): remove mcpServers or \
                 choose a provider that supports them (docs/providers.md \
                 capability matrix)"
            )));
        }
        if format == McpServerFormat::Codex {
            match server {
                McpServerConfig::Sse { .. } => {
                    return Err(AgentsError::InvalidConfig(format!(
                        "{key}.type: 'sse' MCP servers are not supported by \
                         provider '{provider}' (the Codex thread config shape \
                         wired here carries stdio and http url only; no sse \
                         transport is proven in-tree): use type 'http' or \
                         'stdio', or choose a provider that supports sse \
                         (docs/providers.md)"
                    )));
                }
                McpServerConfig::Http {
                    headers: Some(headers),
                    ..
                } if !headers.is_empty() => {
                    return Err(AgentsError::InvalidConfig(format!(
                        "{key}.headers: MCP http headers are not supported by \
                         provider '{provider}' (no Codex header key is proven \
                         in-tree, so the headers would be dropped): remove \
                         headers or choose a provider that delivers them \
                         (docs/providers.md)"
                    )));
                }
                _ => {}
            }
        }
        if server.always_load() == Some(true) {
            let shape = match format {
                McpServerFormat::Codex => {
                    "the Codex thread config shape wired here has no alwaysLoad field"
                }
                _ => "the ACP mcpServers shape has no alwaysLoad field",
            };
            return Err(AgentsError::InvalidConfig(format!(
                "{key}.alwaysLoad: alwaysLoad is not supported by provider \
                 '{provider}' ({shape}, so it would be dropped): remove \
                 alwaysLoad or choose a provider that delivers it \
                 (docs/providers.md)"
            )));
        }
    }
    Ok(())
}

/// Configuration for creating an agent session.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentSessionConfig {
    pub provider: AgentProvider,
    pub cwd: String,
    /// Composed system prompt (agent `systemPrompt` plus the
    /// embedder/daemon appends, orchestrator-composed). Only a
    /// driver declaring `supports_system_prompt: Some(true)`
    /// may receive a non-blank value; every other client
    /// rejects it at creation (see
    /// [`AgentClient::validate_system_prompt`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Thinking/reasoning selection. Only a driver declaring
    /// `supports_thinking_option: Some(true)` may receive a
    /// non-blank value; every other client rejects it at
    /// creation (see [`AgentClient::validate_thinking_option`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_option_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Merged provider options (`providerOptions` with legacy
    /// `featureValues` folded under it, provider defaults
    /// deep-merged below both). Only a driver declaring
    /// `supports_provider_options: Some(true)` may receive a
    /// non-`null` value; every other client rejects it
    /// key-specific at creation (see
    /// [`AgentClient::validate_provider_options`]). A `null`
    /// value means "unset": it passes non-consuming drivers,
    /// and consuming drivers for their known keys.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_options: Option<HashMap<String, Value>>,
    /// Per-session MCP servers. Only fields the driver's wire
    /// format carries may be set; the rest reject at creation
    /// (see [`AgentClient::validate_mcp_servers`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_servers: Option<HashMap<String, McpServerConfig>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub internal: Option<bool>,
    /// Parent agent id for agent-scoped creation (stamped as label
    /// `paseo.parent-agent-id`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_archive: Option<bool>,
    /// Finish-notification opt-out for agent-scoped creation:
    /// `Some(false)` stamps `paseo.notify-on-finish=false` and
    /// the parent gets no finish notice (docs/agent-lifecycle.md).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notify_on_finish: Option<bool>,
}

/// Normalized tool-call detail (see `packages/protocol/...` timeline types).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolCallDetail {
    pub kind: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
}

/// Token / cost usage reported by a provider turn.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentUsage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cached_input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_cost_usd: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window_max_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window_used_tokens: Option<u64>,
}

/// A permission request raised by a provider mid-turn.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentPermissionRequest {
    pub id: String,
    pub provider: AgentProvider,
    pub name: String,
    #[serde(default = "default_perm_kind")]
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<HashMap<String, Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<ToolCallDetail>,
}

fn default_perm_kind() -> String {
    "tool".to_string()
}

/// Response to a permission request.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "behavior", rename_all = "lowercase")]
pub enum AgentPermissionResponse {
    Allow {
        #[serde(
            default,
            alias = "selectedActionId",
            skip_serializing_if = "Option::is_none"
        )]
        selected_action_id: Option<String>,
        #[serde(
            default,
            alias = "updatedInput",
            skip_serializing_if = "Option::is_none"
        )]
        updated_input: Option<HashMap<String, Value>>,
    },
    Deny {
        #[serde(
            default,
            alias = "selectedActionId",
            skip_serializing_if = "Option::is_none"
        )]
        selected_action_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        interrupt: Option<bool>,
    },
}

/// Strict wire parse for a permission response: cross-behavior
/// fields (`allow`+`message`/`interrupt`, `deny`+`updatedInput`)
/// and unknown/typo'd keys are refused, never silently dropped
/// by serde's internally-tagged enum. Snake-case spellings of
/// the known fields stay accepted (serde aliases above).
pub fn parse_permission_response(value: &Value) -> Option<AgentPermissionResponse> {
    let object = value.as_object()?;
    let allowed: &[&str] = match object.get("behavior")?.as_str()? {
        "allow" => &[
            "behavior",
            "selectedActionId",
            "selected_action_id",
            "updatedInput",
            "updated_input",
        ],
        "deny" => &[
            "behavior",
            "selectedActionId",
            "selected_action_id",
            "message",
            "interrupt",
        ],
        _ => return None,
    };
    if object.keys().any(|key| !allowed.contains(&key.as_str())) {
        return None;
    }
    serde_json::from_value(value.clone()).ok()
}

/// Stream events a provider session emits.
///
/// Port of `AgentStreamEvent` in `agent-sdk-types.ts`. The `timeline`
/// variant carries a [`crate::timeline::TimelineItem`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AgentStreamEvent {
    ThreadStarted {
        session_id: String,
        provider: AgentProvider,
    },
    TurnStarted {
        provider: AgentProvider,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn_id: Option<String>,
    },
    TurnCompleted {
        provider: AgentProvider,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        usage: Option<AgentUsage>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        metrics: Option<Vec<AgentMetric>>,
    },
    TurnFailed {
        provider: AgentProvider,
        error: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn_id: Option<String>,
    },
    TurnCanceled {
        provider: AgentProvider,
        reason: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn_id: Option<String>,
    },
    UsageUpdated {
        provider: AgentProvider,
        usage: AgentUsage,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn_id: Option<String>,
    },
    SessionMetricsUpdated {
        provider: AgentProvider,
        metrics: Vec<AgentMetric>,
    },
    ModeChanged {
        provider: AgentProvider,
        current_mode_id: Option<String>,
        available_modes: Vec<AgentMode>,
    },
    Timeline {
        item: crate::timeline::TimelineItem,
        provider: AgentProvider,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timestamp: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn_metrics: Option<Vec<AgentMetric>>,
    },
    PermissionRequested {
        provider: AgentProvider,
        request: AgentPermissionRequest,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn_id: Option<String>,
    },
    PermissionResolved {
        provider: AgentProvider,
        request_id: String,
        resolution: AgentPermissionResponse,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn_id: Option<String>,
    },
    AttentionRequired {
        provider: AgentProvider,
        reason: String,
        timestamp: String,
    },
    ProviderSubagent {
        provider: AgentProvider,
        event: Value,
    },
    BackgroundWork {
        provider: AgentProvider,
        items: Option<Vec<Value>>,
    },
}

impl AgentStreamEvent {
    pub fn turn_id(&self) -> Option<&str> {
        match self {
            AgentStreamEvent::TurnStarted { turn_id, .. }
            | AgentStreamEvent::TurnCompleted { turn_id, .. }
            | AgentStreamEvent::TurnFailed { turn_id, .. }
            | AgentStreamEvent::TurnCanceled { turn_id, .. }
            | AgentStreamEvent::UsageUpdated { turn_id, .. }
            | AgentStreamEvent::Timeline { turn_id, .. }
            | AgentStreamEvent::PermissionRequested { turn_id, .. }
            | AgentStreamEvent::PermissionResolved { turn_id, .. } => turn_id.as_deref(),
            _ => None,
        }
    }

    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            AgentStreamEvent::TurnCompleted { .. }
                | AgentStreamEvent::TurnFailed { .. }
                | AgentStreamEvent::TurnCanceled { .. }
        )
    }
}

/// Queued turn events per running turn. The orchestrator drains
/// concurrently (timeline append + publish per event), so a queue
/// this deep only fills when a provider produces far faster than
/// the core can record — the overflow path then aborts the turn
/// instead of buffering without bound.
pub const TURN_EVENT_CHANNEL_CAPACITY: usize = 4096;
/// Byte budget for queued (not yet drained) turn events, measured
/// on the retained event (per node, see `retained_len_capped`).
/// Same 64 MiB scale as the daemon's
/// outbound socket budget: one turn may not pin more than that in
/// the core while its consumer is behind.
pub const TURN_EVENT_QUEUED_BYTES_BUDGET: usize = 64 * 1024 * 1024;
/// Pending permission requests kept per agent/session. A provider
/// asking beyond this is auto-denied (where the protocol has a
/// deny answer) instead of growing the pending list without bound;
/// 64 concurrent approvals is far past any real parallel-tool turn.
pub const MAX_PENDING_PERMISSIONS: usize = 64;
/// Byte cap for one provider-supplied id retained or echoed
/// back: a permission request id (pending map key + request
/// copy + published event, x [`MAX_PENDING_PERMISSIONS`]) and
/// a provider session/native id (session state, persistence
/// handle, runtime info, resume/fork echo). The count caps
/// alone let each entry pin a frame-sized string (~100 MiB
/// stdio line) for the session's life and re-send it on every
/// resume/respond. Real ids are short; 8 KiB is the MSP
/// id/cursor precedent, generalized to every driver. An id is
/// never truncated (respond/resume must match it exactly):
/// over-cap permission requests are auto-denied at admission,
/// over-cap session ids refuse session creation (or read as
/// absent on stream-capture paths with no error channel), and
/// an over-cap persisted handle is stale. The cap error names
/// the field and the cap, never the value.
pub const MAX_PROVIDER_ID_BYTES: usize = 8 * 1024;

/// True when `id` fits [`MAX_PROVIDER_ID_BYTES`].
pub fn provider_id_within_cap(id: &str) -> bool {
    id.len() <= MAX_PROVIDER_ID_BYTES
}

/// A persistence handle whose session/native ids both fit
/// [`MAX_PROVIDER_ID_BYTES`], else `None` (core
/// defense-in-depth at adoption: a driver that missed the
/// extraction cap must not get a frame-sized id persisted
/// into the record and echoed on every later resume).
pub fn bounded_persistence_handle(handle: Option<PersistenceHandle>) -> Option<PersistenceHandle> {
    handle.filter(|handle| {
        provider_id_within_cap(&handle.session_id)
            && handle
                .native_handle
                .as_deref()
                .is_none_or(provider_id_within_cap)
    })
}

/// Byte bound for one permission request's text fields
/// (name/kind/title/description) and its structured
/// input/detail payload. The count cap alone let 64 requests
/// pin 64 x ~100 MiB of provider-controlled text in the
/// pending map, event ring, and outbound replies. The id is
/// bounded by [`MAX_PROVIDER_ID_BYTES`] instead of truncation.
pub const MAX_PERMISSION_FIELD_BYTES: usize = 4096;
pub const MAX_PERMISSION_PAYLOAD_BYTES: usize = 64 * 1024;

/// Byte bound for one caller-supplied key echoed back in an
/// unknown-field error, and how many unknown keys one error
/// names. Keys are unbounded caller strings: echoing every
/// unknown key at full length let a hostile body build a
/// megabyte error (and log line) from key names alone.
pub const MAX_ECHO_KEY_BYTES: usize = 128;
pub const MAX_ECHO_KEYS: usize = 16;

/// One echoed key, truncated past [`MAX_ECHO_KEY_BYTES`].
pub fn bound_echo_key(value: &str) -> String {
    if value.len() <= MAX_ECHO_KEY_BYTES {
        return value.to_string();
    }
    let mut end = MAX_ECHO_KEY_BYTES;
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…[truncated, {} bytes total]", &value[..end], value.len())
}

/// Unknown-key list for one error: at most [`MAX_ECHO_KEYS`]
/// keys, each truncated by [`bound_echo_key`], the rest
/// collapsed to `and N more`. `total` is the full unknown
/// count (the iterator may already be capped by the caller).
pub fn bound_echo_keys<'a>(keys: impl Iterator<Item = &'a str>, total: usize) -> String {
    let mut shown: Vec<String> = keys.take(MAX_ECHO_KEYS).map(bound_echo_key).collect();
    let hidden = total.saturating_sub(shown.len());
    if hidden > 0 {
        shown.push(format!("and {hidden} more"));
    }
    shown.join(", ")
}

pub fn bound_permission_field(value: &str) -> String {
    if value.len() <= MAX_PERMISSION_FIELD_BYTES {
        return value.to_string();
    }
    let mut end = MAX_PERMISSION_FIELD_BYTES;
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…[truncated, {} bytes total]", &value[..end], value.len())
}

/// Bound a permission request in place before it is stored or
/// published (core defense-in-depth; providers also bound at
/// admission).
pub fn bound_permission_request(request: &mut AgentPermissionRequest) {
    request.name = bound_permission_field(&request.name);
    request.kind = bound_permission_field(&request.kind);
    if let Some(title) = &request.title {
        request.title = Some(bound_permission_field(title));
    }
    if let Some(description) = &request.description {
        request.description = Some(bound_permission_field(description));
    }
    // Capped counting measure: serialize-to-measure allocated
    // a full copy of a payload that may be ~100 MiB just to
    // learn it is over a 64 KiB bound.
    if let Some(input) = &request.input {
        if serialized_len_capped(input, MAX_PERMISSION_PAYLOAD_BYTES) > MAX_PERMISSION_PAYLOAD_BYTES
        {
            request.input = None;
        }
    }
    if let Some(detail) = &request.detail {
        if serialized_len_capped(detail, MAX_PERMISSION_PAYLOAD_BYTES)
            > MAX_PERMISSION_PAYLOAD_BYTES
        {
            request.detail = None;
        }
    }
}
/// Cap on the accumulated `final_text` of one turn. The timeline
/// retains the full assistant text durably; `final_text` is the
/// convenience copy returned/echoed to callers, and a provider
/// streaming unbounded chunks otherwise grows it (and every
/// clone into RPC/MCP/CLI replies) without bound. Past the cap
/// the text is cut on a char boundary and ends with
/// [`FINAL_TEXT_TRUNCATION_MARKER`].
pub const MAX_FINAL_TEXT_BYTES: usize = 1024 * 1024;
pub const FINAL_TEXT_TRUNCATION_MARKER: &str = "\n[final text truncated]";

/// Append `chunk` to a bounded final-text accumulator. Once
/// truncated, later chunks are dropped (the marker stays last).
pub fn push_bounded_final_text(final_text: &mut String, chunk: &str) {
    if final_text.ends_with(FINAL_TEXT_TRUNCATION_MARKER)
        && final_text.len() >= MAX_FINAL_TEXT_BYTES - FINAL_TEXT_TRUNCATION_MARKER.len()
    {
        return;
    }
    if final_text.len() + chunk.len() <= MAX_FINAL_TEXT_BYTES {
        final_text.push_str(chunk);
        return;
    }
    let keep = MAX_FINAL_TEXT_BYTES - FINAL_TEXT_TRUNCATION_MARKER.len();
    if final_text.len() < keep {
        let room = keep - final_text.len();
        let mut end = room.min(chunk.len());
        while end > 0 && !chunk.is_char_boundary(end) {
            end -= 1;
        }
        final_text.push_str(&chunk[..end]);
    } else {
        while final_text.len() > keep {
            final_text.pop();
        }
    }
    if !final_text.ends_with(FINAL_TEXT_TRUNCATION_MARKER) {
        final_text.push_str(FINAL_TEXT_TRUNCATION_MARKER);
    }
}

/// Bound a whole final text (provider result assignment).
pub fn bounded_final_text(text: String) -> String {
    if text.len() <= MAX_FINAL_TEXT_BYTES {
        return text;
    }
    let mut out = String::new();
    push_bounded_final_text(&mut out, &text);
    out
}

struct TurnEventBudget {
    queued_bytes: AtomicUsize,
    budget_bytes: usize,
    overflowed: AtomicBool,
}

/// Bounded sink for one turn's [`AgentStreamEvent`]s.
///
/// Drivers keep the old synchronous `events.send(event)` call
/// shape: `send` never blocks. An event that would pass the
/// channel capacity or the queued-byte budget is refused, the
/// overflow flag flips, and the orchestrator aborts the turn with
/// a budget error (later sends are refused too). Terminal and
/// permission-requested events bypass the byte budget — losing
/// them would hang or silently complete a turn — but not the
/// channel capacity; permission volume is bounded separately by
/// [`MAX_PENDING_PERMISSIONS`] at the provider and the core.
#[derive(Clone)]
pub struct AgentEventSink {
    tx: tokio::sync::mpsc::Sender<(AgentStreamEvent, usize)>,
    shared: Arc<TurnEventBudget>,
}

impl std::fmt::Debug for AgentEventSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgentEventSink")
            .field(
                "queued_bytes",
                &self.shared.queued_bytes.load(Ordering::SeqCst),
            )
            .field("overflowed", &self.overflowed())
            .finish_non_exhaustive()
    }
}

/// The event a bounded sink refused (capacity, budget, or a
/// closed receiver), handed back like `mpsc::SendError`.
#[derive(Debug)]
pub struct AgentEventSendError(pub Box<AgentStreamEvent>);

impl AgentEventSink {
    pub fn send(&self, event: AgentStreamEvent) -> std::result::Result<(), AgentEventSendError> {
        let bypass_budget =
            event.is_terminal() || matches!(event, AgentStreamEvent::PermissionRequested { .. });
        if self.shared.overflowed.load(Ordering::SeqCst) && !bypass_budget {
            return Err(AgentEventSendError(Box::new(event)));
        }
        // Retained size is the accounting unit, charged per
        // node: serialized length undercounts a dense `Value`
        // payload (two bytes per element on the wire, a full
        // node slot retained) by an order of magnitude.
        let bytes = stream_event_retained_len_capped(&event, self.shared.budget_bytes);
        let prev = self.shared.queued_bytes.fetch_add(bytes, Ordering::SeqCst);
        if !bypass_budget && prev.saturating_add(bytes) > self.shared.budget_bytes {
            self.shared.queued_bytes.fetch_sub(bytes, Ordering::SeqCst);
            self.shared.overflowed.store(true, Ordering::SeqCst);
            return Err(AgentEventSendError(Box::new(event)));
        }
        match self.tx.try_send((event, bytes)) {
            Ok(()) => Ok(()),
            Err(tokio::sync::mpsc::error::TrySendError::Full((event, _))) => {
                self.shared.queued_bytes.fetch_sub(bytes, Ordering::SeqCst);
                self.shared.overflowed.store(true, Ordering::SeqCst);
                Err(AgentEventSendError(Box::new(event)))
            }
            Err(tokio::sync::mpsc::error::TrySendError::Closed((event, _))) => {
                self.shared.queued_bytes.fetch_sub(bytes, Ordering::SeqCst);
                Err(AgentEventSendError(Box::new(event)))
            }
        }
    }

    /// True once an event was refused for capacity/budget. The
    /// orchestrator checks this while draining and aborts the
    /// provider task; the turn then fails with a budget error
    /// instead of completing on a truncated event stream.
    pub fn overflowed(&self) -> bool {
        self.shared.overflowed.load(Ordering::SeqCst)
    }
}

/// Receiving half of [`agent_event_channel`]; releases queued
/// bytes back to the sink budget as events are drained.
pub struct AgentEventReceiver {
    rx: tokio::sync::mpsc::Receiver<(AgentStreamEvent, usize)>,
    shared: Arc<TurnEventBudget>,
}

impl AgentEventReceiver {
    pub async fn recv(&mut self) -> Option<AgentStreamEvent> {
        let (event, bytes) = self.rx.recv().await?;
        self.shared.queued_bytes.fetch_sub(bytes, Ordering::SeqCst);
        Some(event)
    }

    /// [`Self::recv`] plus the event's serialized byte
    /// size, for the orchestrator's cumulative per-turn
    /// budget accounting (loop 59 M2).
    pub async fn recv_counted(&mut self) -> Option<(AgentStreamEvent, usize)> {
        let (event, bytes) = self.rx.recv().await?;
        self.shared.queued_bytes.fetch_sub(bytes, Ordering::SeqCst);
        Some((event, bytes))
    }

    pub fn try_recv(
        &mut self,
    ) -> std::result::Result<AgentStreamEvent, tokio::sync::mpsc::error::TryRecvError> {
        Ok(self.try_recv_counted()?.0)
    }

    /// [`Self::try_recv`] plus the event's serialized byte
    /// size, for the post-return drain's cumulative
    /// per-turn budget accounting.
    pub fn try_recv_counted(
        &mut self,
    ) -> std::result::Result<(AgentStreamEvent, usize), tokio::sync::mpsc::error::TryRecvError>
    {
        let (event, bytes) = self.rx.try_recv()?;
        self.shared.queued_bytes.fetch_sub(bytes, Ordering::SeqCst);
        Ok((event, bytes))
    }
}

/// One turn's bounded event channel at the production limits.
pub fn agent_event_channel() -> (AgentEventSink, AgentEventReceiver) {
    agent_event_channel_with_limits(TURN_EVENT_CHANNEL_CAPACITY, TURN_EVENT_QUEUED_BYTES_BUDGET)
}

/// [`agent_event_channel`] with explicit limits (tests).
pub fn agent_event_channel_with_limits(
    capacity: usize,
    budget_bytes: usize,
) -> (AgentEventSink, AgentEventReceiver) {
    let (tx, rx) = tokio::sync::mpsc::channel(capacity.max(1));
    let shared = Arc::new(TurnEventBudget {
        queued_bytes: AtomicUsize::new(0),
        budget_bytes,
        overflowed: AtomicBool::new(false),
    });
    (
        AgentEventSink {
            tx,
            shared: shared.clone(),
        },
        AgentEventReceiver { rx, shared },
    )
}

/// Result of running a full turn to completion.
#[derive(Debug, Clone)]
pub struct AgentRunResult {
    pub session_id: String,
    pub final_text: String,
    pub usage: Option<AgentUsage>,
    /// Number of rows in the agent's timeline mirror at
    /// settle time. Providers return `0` (they do not own
    /// the mirror); the core fills the real count when the
    /// turn settles. This is the mirror length, not the
    /// durable timeline total: the mirror is capped, so
    /// the two diverge on long histories.
    pub timeline_count: usize,
    pub canceled: bool,
    /// Set when the turn settled in error (provider `TurnFailed`
    /// or a provider run error folded into the settled result).
    /// `run_agent` still returns `Ok` — the turn settled and its
    /// timeline/status are recorded — so foreground callers must
    /// check this instead of treating `Ok` as success.
    pub error: Option<String>,
    /// Machine code for `error` (`turn_failed` unless the
    /// provider supplied a more specific code).
    pub code: Option<String>,
}

/// Where a conversation rewind cuts: the owned timeline row the
/// caller picked, plus what the provider needs to find the same
/// point in its own history. Owned message ids are synthetic
/// (`user-<uuid>`), so providers that fork by native entry id
/// resolve through the exact user `text` and its 0-based
/// `ordinal` among the timeline's user messages; `ordinal` is
/// `None` only for direct session callers that cannot supply it,
/// and a provider must then refuse duplicate exact texts instead
/// of guessing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RewindTarget {
    pub message_id: String,
    pub text: String,
    pub ordinal: Option<usize>,
}

/// A live provider session.
///
/// Port of the `AgentSession` interface in `agent-sdk-types.ts`. The
/// interruption contract is idempotent: `interrupt` resolves once the prior
/// foreground turn can no longer run, and rejects only when the provider may
/// still own the turn.
#[async_trait]
pub trait AgentSession: Send + Sync {
    fn provider(&self) -> &str;
    /// Native session id, when the provider mints one. Owned
    /// because a rewind/fork can replace the session (and its id)
    /// under a live `AgentSession`.
    fn id(&self) -> Option<String>;
    fn capabilities(&self) -> &AgentCapabilityFlags;

    async fn run(&self, prompt: &str, events: &AgentEventSink) -> Result<AgentRunResult>;

    /// Start a turn in the background and return its id;
    /// events arrive through the session subscription. The
    /// default is a typed refusal: no built-in driver wires
    /// a background-turn surface (turns run through `run`,
    /// whose event sink is the subscription), and a stub
    /// minting an id while dropping the prompt reported a
    /// turn that never ran. A session only overrides this
    /// when the prompt really reaches the provider.
    async fn start_turn(&self, _prompt: &str) -> Result<String> {
        Err(AgentsError::StartTurnUnsupported {
            provider: self.provider().to_string(),
        })
    }

    /// Steer the running turn. Returns `false` when the provider cannot
    /// steer (caller should queue instead).
    async fn steer_active_turn(&self, prompt: &str, expected_turn_id: &str) -> Result<bool>;

    /// Whether this session's provider can steer a running
    /// turn at all (the admission-guidance fact; a steer
    /// attempt can still miss a race and queue). Drivers
    /// whose `steer_active_turn` always refuses override
    /// with `false`.
    fn can_steer_active_turn(&self) -> bool {
        true
    }

    async fn interrupt(&self) -> Result<()>;
    async fn close(&self) -> Result<()>;

    async fn get_runtime_info(&self) -> Result<crate::agent::RuntimeInfo>;
    async fn get_available_modes(&self) -> Result<Vec<AgentMode>>;
    async fn get_current_mode(&self) -> Result<Option<String>>;
    /// Apply a mode selection to this live session. A
    /// driver whose `providerOptions` can override the
    /// mode preset (Claude `permissionMode`, Codex
    /// `approval_policy`/`sandbox_mode`, OpenCode `agent`)
    /// refuses a selection the overriding option would
    /// undo — naming the key, leaving the current mode,
    /// runtime stamp, and any pending permissions
    /// untouched — instead of stamping a mode (and its
    /// catalog `isUnattended`) the session does not run
    /// under. An option equal to the target preset is
    /// the same effective value and passes.
    async fn set_mode(&self, mode_id: &str) -> Result<()>;

    /// Apply a model selection to this live session.
    /// `None` clears the override: the session returns to
    /// its catalog/agent default — the same effective
    /// model session creation/resume with no model lands
    /// on — and `get_runtime_info` reports that effective
    /// model, never a stamped `None` while the process
    /// keeps running the previously selected model. A
    /// driver with no shape to apply the default live
    /// (ACP/Pi when the default is unknown or unsendable,
    /// MSP) refuses the clear explicitly, leaving the
    /// current model and its stamp untouched; clearing
    /// when already on the default is a no-op success.
    /// The core persists `config.model = None` for a
    /// clear and stamps runtime info from the session's
    /// reported effective model.
    async fn set_model(&self, model_id: Option<&str>) -> Result<()>;

    /// Apply a thinking selection to this live session.
    /// `None`/blank clears the selection. The default is an
    /// explicit refusal for a non-blank id: a session only
    /// overrides this when the new selection really reaches
    /// the provider (respawn argv, thread config, ACP
    /// `set_config_option`, …), so a same-provider switch can
    /// never stamp a thinking option the running session
    /// does not use. Drivers that apply the selection only
    /// at session creation (Pi `--thinking`) override this
    /// to accept the already-applied value and refuse a
    /// different one; the selection then applies when the
    /// session is next created/resumed with no live session
    /// attached.
    async fn set_thinking_option(&self, thinking_option_id: Option<&str>) -> Result<()> {
        if thinking_option_id.is_none_or(|id| id.trim().is_empty()) {
            return Ok(());
        }
        Err(AgentsError::InvalidConfig(format!(
            "thinkingOptionId cannot be applied to a live session of \
             provider '{}' (no proven live thinking/reasoning surface \
             is wired for this driver): remove thinkingOptionId or \
             choose a provider that supports it \
             (docs/providers.md capability matrix)",
            self.provider()
        )))
    }

    fn get_pending_permissions(&self) -> Vec<AgentPermissionRequest>;
    async fn respond_to_permission(
        &self,
        request_id: &str,
        response: AgentPermissionResponse,
    ) -> Result<Option<String>>;

    fn describe_persistence(&self) -> Option<PersistenceHandle>;

    /// Rewind the provider conversation to just before `target`
    /// (the target message itself leaves the conversation, with
    /// everything after it). Returns the persistence handle for
    /// the rewound session when it changed (Pi forks into a new
    /// session file), `None` when the existing handle still
    /// describes it. The default is a typed refusal: a session
    /// only overrides this when it can really cut provider
    /// history, and only then may it advertise
    /// `supports_rewind_conversation: Some(true)`. The cut must
    /// be fork-style: the previously persisted handle stays
    /// valid until the returned handle is adopted, because the
    /// core journals the intent before this call and discards a
    /// `prepared` journal after a crash (the provider outcome
    /// was never journaled, so the old conversation must still
    /// be resumable).
    async fn rewind_conversation(
        &self,
        _target: &RewindTarget,
    ) -> Result<Option<PersistenceHandle>> {
        Err(AgentsError::RewindUnsupported {
            provider: self.provider().to_string(),
        })
    }
    /// Fork the current conversation into a new native session,
    /// leaving this session untouched; returns the fork's
    /// persistence handle. Default typed refusal (see
    /// `AgentsError::ForkUnsupported`).
    async fn fork_current(&self) -> Result<PersistenceHandle> {
        Err(AgentsError::ForkUnsupported {
            provider: self.provider().to_string(),
        })
    }
    async fn can_stop_runtime(&self) -> Result<bool> {
        Ok(true)
    }
    fn has_pending_wakeup(&self) -> bool {
        false
    }
    /// The provider process/transport behind this session is
    /// gone (stdout EOF, server death, grace-expiry kill), so
    /// the cached session can never serve another turn. The
    /// orchestrator evicts it and respawns via resume/create
    /// instead of bricking the agent on a dead transport.
    /// Sessions that respawn internally (Claude) or spawn per
    /// turn (one-shot CLI) keep the default.
    fn is_dead(&self) -> bool {
        false
    }
    /// A turn is executing on this session right now. Stop
    /// reporting uses it alongside the core state machine: a
    /// turn dispatched outside the machine's view (or a
    /// machine settled early by a prior interrupt) must not
    /// make `agent.stop` answer `interrupted: false` while
    /// the provider is still working.
    fn is_turn_active(&self) -> bool {
        false
    }
}

/// Model definition in a provider catalog.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentModelDefinition {
    pub provider: AgentProvider,
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub aliases: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_selectable: Option<bool>,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_default: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window_max_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_options: Option<Vec<AgentSelectOption>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_thinking_option_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub legacy: Option<bool>,
}

/// Models + modes a provider offers.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderCatalog {
    #[serde(default)]
    pub models: Vec<AgentModelDefinition>,
    #[serde(default)]
    pub modes: Vec<AgentMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_mode_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incomplete: Option<bool>,
}

/// Admission caps for the agent-config inputs a client can
/// have retained durably on an agent record or a schedule
/// target (`systemPrompt`, `providerOptions`/`featureValues`,
/// `mcpServers`). Without them a single create could pin a
/// frame-sized value (the MCP stdio line cap is 100 MiB) in
/// the record, clone it on every launch/resume/list, and —
/// past the 4 MiB state-file cap — be accepted in memory only
/// to fail its durable write or vanish on restart. Each field
/// is capped well under [`crate::MAX_STATE_FILE_BYTES`] so a
/// maximal config still leaves the rest of the record (and a
/// schedule's prompt plus bounded run history) room to
/// persist: 256 KiB serialized per field (4x the 64 KiB
/// metadata/forge-body record budgets, generous for a system
/// prompt, a Claude `settings` object, or MCP env/headers),
/// plus a 1 MiB retained-size backstop so a node-dense value
/// (`[0,0,…]`, two serialized bytes per element) cannot pin
/// many times its serialized size in memory. Entry counts
/// mirror the plugin-manifest caps (64 env entries / command
/// args); the known `providerOptions` sets have at most 12
/// keys, and 64 MCP servers already spawn 64 processes per
/// session. Operator-owned provider defaults and daemon
/// appends are not client config and are not capped here
/// (the config file has its own cap); legacy records already
/// on disk still load and resume — only new admission
/// refuses.
pub const MAX_SYSTEM_PROMPT_BYTES: usize = 256 * 1024;
pub const MAX_PROVIDER_OPTIONS_BYTES: usize = 256 * 1024;
pub const MAX_MCP_SERVERS_BYTES: usize = 256 * 1024;
/// Retained-size backstop shared by the two object fields
/// (see [`retained_len_capped`]).
pub const MAX_AGENT_CONFIG_RETAINED_BYTES: usize = 1024 * 1024;
pub const MAX_PROVIDER_OPTIONS_ENTRIES: usize = 64;
pub const MAX_MCP_SERVERS: usize = 64;
pub const MAX_MCP_SERVER_ARGS: usize = 64;
/// Per-server `env`/`headers` entry cap.
pub const MAX_MCP_SERVER_MAP_ENTRIES: usize = 64;

fn check_config_object_caps<T: serde::Serialize>(
    field: &str,
    entries: usize,
    max_entries: usize,
    value: &T,
    max_bytes: usize,
) -> Result<()> {
    if entries > max_entries {
        return Err(AgentsError::InvalidConfig(format!(
            "'{field}' has {entries} entries, over the {max_entries} entry limit"
        )));
    }
    // Capped counting walks, never serialize-to-measure: an
    // over-limit value must not allocate a second full copy
    // (or walk past the cap) just to be refused. Values may
    // carry credentials, so errors name only the field and
    // the limit, never a key or value.
    if serialized_len_capped(value, max_bytes) > max_bytes {
        return Err(AgentsError::InvalidConfig(format!(
            "'{field}' is over the {max_bytes} byte limit serialized"
        )));
    }
    if retained_len_capped(value, MAX_AGENT_CONFIG_RETAINED_BYTES) > MAX_AGENT_CONFIG_RETAINED_BYTES
    {
        return Err(AgentsError::InvalidConfig(format!(
            "'{field}' retained size is over the \
             {MAX_AGENT_CONFIG_RETAINED_BYTES} byte limit"
        )));
    }
    Ok(())
}

/// Admission caps (above) for one new agent config, shared by
/// agent creation and schedule-target admission so every
/// surface (MCP, daemon RPC, CLI) refuses the same oversized
/// config instead of retaining it durably. `feature_values`
/// folds under `provider_options` at creation, so when both
/// are present the folded record must fit the
/// `providerOptions` caps too — admitting each half under the
/// cap while their merge is over it would store a schedule
/// whose every run fails creation. The merge runs only after
/// each half is individually capped, so its clone is bounded.
pub fn validate_agent_config_caps(
    system_prompt: Option<&str>,
    provider_options: Option<&HashMap<String, Value>>,
    feature_values: Option<&HashMap<String, Value>>,
    mcp_servers: Option<&HashMap<String, McpServerConfig>>,
) -> Result<()> {
    if let Some(prompt) = system_prompt {
        if prompt.len() > MAX_SYSTEM_PROMPT_BYTES {
            return Err(AgentsError::InvalidConfig(format!(
                "'systemPrompt' is {} bytes, over the \
                 {MAX_SYSTEM_PROMPT_BYTES} byte limit",
                prompt.len()
            )));
        }
    }
    for (field, options) in [
        ("providerOptions", provider_options),
        ("featureValues", feature_values),
    ] {
        if let Some(options) = options {
            check_config_object_caps(
                field,
                options.len(),
                MAX_PROVIDER_OPTIONS_ENTRIES,
                options,
                MAX_PROVIDER_OPTIONS_BYTES,
            )?;
        }
    }
    if provider_options.is_some() && feature_values.is_some() {
        if let Some(merged) = merge_provider_options(feature_values, provider_options) {
            check_config_object_caps(
                "providerOptions",
                merged.len(),
                MAX_PROVIDER_OPTIONS_ENTRIES,
                &merged,
                MAX_PROVIDER_OPTIONS_BYTES,
            )?;
        }
    }
    if let Some(servers) = mcp_servers {
        if servers.len() > MAX_MCP_SERVERS {
            return Err(AgentsError::InvalidConfig(format!(
                "'mcpServers' has {} entries, over the \
                 {MAX_MCP_SERVERS} entry limit",
                servers.len()
            )));
        }
        // Per-server counts before the byte walks: a server
        // name is client-controlled and unbounded on its own,
        // so errors name the field, never the server.
        for server in servers.values() {
            let (args, map_field, map) = match server {
                McpServerConfig::Stdio { args, env, .. } => (args.as_ref(), "env", env.as_ref()),
                McpServerConfig::Http { headers, .. } | McpServerConfig::Sse { headers, .. } => {
                    (None, "headers", headers.as_ref())
                }
            };
            if let Some(args) = args {
                if args.len() > MAX_MCP_SERVER_ARGS {
                    return Err(AgentsError::InvalidConfig(format!(
                        "'mcpServers' server 'args' has {} entries, over the \
                         {MAX_MCP_SERVER_ARGS} entry limit",
                        args.len()
                    )));
                }
            }
            if let Some(map) = map {
                if map.len() > MAX_MCP_SERVER_MAP_ENTRIES {
                    return Err(AgentsError::InvalidConfig(format!(
                        "'mcpServers' server '{map_field}' has {} entries, over the \
                         {MAX_MCP_SERVER_MAP_ENTRIES} entry limit",
                        map.len()
                    )));
                }
            }
        }
        check_config_object_caps(
            "mcpServers",
            servers.len(),
            MAX_MCP_SERVERS,
            servers,
            MAX_MCP_SERVERS_BYTES,
        )?;
    }
    Ok(())
}

/// Reject a non-blank system prompt for a provider whose
/// driver has no proven system/developer prompt surface wired
/// (`supports_system_prompt` is not `Some(true)`). Blank/absent
/// is always accepted: it composes to nothing. The error names
/// every source that can produce the composed prompt, since by
/// session creation the agent's own `systemPrompt`, the
/// embedder append, and `daemon.appendSystemPrompt` are one
/// string.
pub fn validate_system_prompt(
    provider: &str,
    capabilities: &AgentCapabilityFlags,
    system_prompt: Option<&str>,
) -> Result<()> {
    if system_prompt.is_none_or(|prompt| prompt.trim().is_empty())
        || capabilities.supports_system_prompt == Some(true)
    {
        return Ok(());
    }
    Err(AgentsError::InvalidConfig(format!(
        "systemPrompt is not supported by provider '{provider}' \
         (capability supportsSystemPrompt is not true; no proven \
         system/developer prompt surface is wired for this driver): \
         remove systemPrompt and any daemon.appendSystemPrompt / \
         embedder append, or choose a provider that supports it \
         (docs/providers.md capability matrix)"
    )))
}

/// Reject a non-blank thinking selection for a provider whose
/// driver has no proven thinking/reasoning surface wired
/// (`supports_thinking_option` is not `Some(true)`).
/// Blank/absent is always accepted: it selects nothing (the
/// core rejects present-but-blank ids earlier as input
/// validation; direct session callers get the same no-op).
pub fn validate_thinking_option(
    provider: &str,
    capabilities: &AgentCapabilityFlags,
    thinking_option_id: Option<&str>,
) -> Result<()> {
    if thinking_option_id.is_none_or(|id| id.trim().is_empty())
        || capabilities.supports_thinking_option == Some(true)
    {
        return Ok(());
    }
    Err(AgentsError::InvalidConfig(format!(
        "thinkingOptionId is not supported by provider '{provider}' \
         (capability supportsThinkingOption is not true; no proven \
         thinking/reasoning surface is wired for this driver): \
         remove thinkingOptionId or choose a provider that supports \
         it (docs/providers.md capability matrix)"
    )))
}

/// Validate a thinking selection against the catalog's declared
/// `thinkingOptions`, when the selected model declares them.
/// The selected model is `model` (matched by id or alias) or,
/// when no model is selected, the catalog's default-flagged
/// model. A model absent from the catalog, a catalog with no
/// default model, and a model declaring no (or an empty)
/// `thinkingOptions` list declare nothing to validate
/// against, so the id passes through to the driver — the
/// catalog is often partial (`incomplete: true`) and must not
/// invent rejections for models it does not describe.
pub fn validate_thinking_option_catalog(
    provider: &str,
    catalog: &ProviderCatalog,
    model: Option<&str>,
    thinking_option_id: Option<&str>,
) -> Result<()> {
    let Some(thinking) = thinking_option_id.filter(|id| !id.trim().is_empty()) else {
        return Ok(());
    };
    let selected = match model {
        Some(model) => catalog.models.iter().find(|entry| {
            entry.id == model
                || entry
                    .aliases
                    .as_ref()
                    .is_some_and(|aliases| aliases.iter().any(|alias| alias == model))
        }),
        None => catalog
            .models
            .iter()
            .find(|entry| entry.is_default == Some(true)),
    };
    let Some(selected) = selected else {
        return Ok(());
    };
    let Some(options) = selected
        .thinking_options
        .as_ref()
        .filter(|options| !options.is_empty())
    else {
        return Ok(());
    };
    if options.iter().any(|option| option.id == thinking) {
        return Ok(());
    }
    Err(AgentsError::InvalidConfig(format!(
        "unknown thinkingOptionId '{}' for provider '{provider}' \
         model '{}' (known: {})",
        bound_echo_key(thinking),
        bound_echo_key(&selected.id),
        bound_echo_keys(
            options.iter().map(|option| option.id.as_str()),
            options.len()
        )
    )))
}

/// Reject non-`null` `providerOptions` values for a provider
/// whose driver consumes none of the record
/// (`supports_provider_options` is not `Some(true)`).
/// Absent/empty and `null`-only records always pass: `null`
/// means "unset" (an agent clearing a provider default), so
/// it delivers nothing to drop. Keys are checked in sorted
/// order so the reported key is deterministic; values (which
/// may carry credentials) never appear in the error.
pub fn validate_provider_options(
    provider: &str,
    capabilities: &AgentCapabilityFlags,
    options: Option<&HashMap<String, Value>>,
) -> Result<()> {
    if capabilities.supports_provider_options == Some(true) {
        return Ok(());
    }
    let Some(options) = options else {
        return Ok(());
    };
    let mut keys: Vec<&String> = options
        .iter()
        .filter(|(_, value)| !value.is_null())
        .map(|(key, _)| key)
        .collect();
    keys.sort();
    let Some(key) = keys.first() else {
        return Ok(());
    };
    Err(provider_option_error(
        key,
        &format!(
            "not supported by provider '{provider}' (capability \
             supportsProviderOptions is not true; no providerOptions \
             surface is wired for this driver): remove providerOptions/\
             featureValues (or set the key to null to clear a provider \
             default), or choose a provider that supports them \
             (docs/providers.md capability matrix)"
        ),
    ))
}

/// Key-specific `providerOptions` validation error. The message
/// names the offending key (`providerOptions.<key>`) so a client
/// can point at the exact field instead of a generic rejection.
pub fn provider_option_error(key: &str, message: &str) -> AgentsError {
    AgentsError::InvalidConfig(format!(
        "providerOptions.{}: {message}",
        bound_echo_key(key)
    ))
}

/// Reject `providerOptions` keys outside `known` for a provider
/// that owns option validation (Claude/Codex/OpenCode,
/// docs/custom-providers.md). Keys are checked in sorted order so
/// the reported key is deterministic when several are unknown.
/// An unknown key rejects even with a `null` value: `null`
/// clears a known default, it does not make a typo'd key known.
pub fn validate_known_provider_options(
    provider: &str,
    options: Option<&HashMap<String, Value>>,
    known: &[&str],
) -> Result<()> {
    let Some(options) = options else {
        return Ok(());
    };
    let mut keys: Vec<&String> = options.keys().collect();
    keys.sort();
    for key in keys {
        if !known.contains(&key.as_str()) {
            return Err(provider_option_error(
                key,
                &format!("unknown option for provider '{provider}'"),
            ));
        }
    }
    Ok(())
}

/// Deep-merge `providerOptions`: the agent's options over the
/// provider defaults (docs/custom-providers.md). Plain objects
/// merge recursively; arrays, scalars, and `null` replace the
/// base value. Delegates to the contract-tested kernel helper
/// (`agents-provider-model::provider_options::merge_provider_options`);
/// this adapter only converts the core's `HashMap` shape and
/// maps an empty result to `None`.
pub fn merge_provider_options(
    base: Option<&HashMap<String, Value>>,
    over: Option<&HashMap<String, Value>>,
) -> Option<HashMap<String, Value>> {
    let to_value = |map: Option<&HashMap<String, Value>>| {
        map.map(|m| Value::Object(m.iter().map(|(k, v)| (k.clone(), v.clone())).collect()))
    };
    // The `to_value` maps are already owned clones of the
    // borrowed inputs; move them into the kernel merge so
    // it does not clone both sides a second time.
    let merged = agents_provider_model::provider_options::merge_provider_options_owned(
        to_value(base),
        to_value(over),
    )?;
    match merged {
        Value::Object(map) if !map.is_empty() => Some(map.into_iter().collect()),
        _ => None,
    }
}

/// A provider client: creates and resumes sessions, discovers catalogs.
///
/// Port of the `AgentClient` interface in `agent-sdk-types.ts`.
#[async_trait]
pub trait AgentClient: Send + Sync {
    fn provider(&self) -> &str;
    fn capabilities(&self) -> &AgentCapabilityFlags;

    /// Owned capability view for wire/catalog consumers.
    /// Defaults to [`AgentClient::capabilities`]; a client
    /// whose flags are learned at spawn (ACP `loadSession` /
    /// fork / `mcpCapabilities.http` after `initialize`,
    /// dynamic modes from the session's mode select)
    /// overrides this to
    /// serve the learned cache once a session has spawned,
    /// and its pre-spawn view (fork unknown/`None`) before
    /// that. Catalog listings use this, never the borrowed
    /// pre-spawn view alone.
    fn capabilities_snapshot(&self) -> AgentCapabilityFlags {
        self.capabilities().clone()
    }

    async fn create_session(
        &self,
        config: &AgentSessionConfig,
    ) -> Result<std::sync::Arc<dyn AgentSession>>;

    async fn resume_session(
        &self,
        handle: &PersistenceHandle,
        overrides: &AgentSessionConfig,
    ) -> Result<std::sync::Arc<dyn AgentSession>>;

    async fn fetch_catalog(&self) -> Result<ProviderCatalog>;

    async fn is_available(&self) -> bool;

    /// Whether sessions of this provider can actually run a
    /// turn. Catalog-only clients (the muse base: availability
    /// and catalog only, `run` always `ProviderUnavailable`)
    /// return `false` so listings can say so (`runnable: false`)
    /// instead of a bare `available: true` with no models.
    fn runnable(&self) -> bool {
        true
    }

    /// Validate merged `providerOptions` (provider defaults from
    /// `agents.providers.<id>.options` deep-merged under the
    /// agent's own options, core-owned keys already excluded) at
    /// agent creation, before any record is persisted
    /// (docs/custom-providers.md). The default derives from the
    /// capability flag alone ([`validate_provider_options`]):
    /// only `supports_provider_options: Some(true)` accepts a
    /// non-`null` value, so a driver without option handling
    /// rejects the record key-specific instead of silently
    /// ignoring it (`null`-only passes: it means "unset").
    /// Claude/Codex/OpenCode override this to reject unknown keys
    /// (and ill-typed values) with a key-specific error, as does
    /// the one-shot CLI fallback for the keys its argv cannot
    /// carry. Each adapter also calls this at the top of
    /// `create_session`/`resume_session` so direct session
    /// callers, legacy records, provider switches, and defaults
    /// edited after creation reject explicitly. An adapter must
    /// not override this to accept more than it delivers.
    fn validate_provider_options(&self, options: Option<&HashMap<String, Value>>) -> Result<()> {
        validate_provider_options(self.provider(), &self.capabilities_snapshot(), options)
    }

    /// Validate a `set_mode` selection against the merged
    /// `providerOptions` the next session create/resume
    /// will carry. The core calls this when no live
    /// session is attached (a live session checks its own
    /// stored merged options in `set_mode`, since provider
    /// defaults edited after creation apply only at the
    /// next launch/resume): persisting a mode that an
    /// overriding option would undo at resume would stamp
    /// runtime info the resumed session does not run
    /// under. The default accepts: only a driver with a
    /// mode-overriding option (Claude/Codex/OpenCode and
    /// the one-shot CLI fallback) overrides this to refuse
    /// naming the key, with an option equal to the target
    /// preset passing as the same effective value.
    fn validate_set_mode(
        &self,
        _mode_id: &str,
        _options: Option<&HashMap<String, Value>>,
    ) -> Result<()> {
        Ok(())
    }

    /// Validate the composed system prompt for this client.
    /// The default derives from the capability flag alone
    /// ([`validate_system_prompt`]): only
    /// `supports_system_prompt: Some(true)` accepts a
    /// non-blank prompt. The core calls this at agent creation
    /// with the composed prompt (agent + embedder/daemon
    /// appends) before any record exists; each adapter also
    /// calls it at the top of `create_session`/`resume_session`
    /// so direct session callers, legacy records, provider
    /// switches, and appends configured after creation reject
    /// explicitly instead of the prompt being silently dropped.
    /// An adapter that wires a real prompt surface declares
    /// the flag; it does not override this to accept more.
    fn validate_system_prompt(&self, system_prompt: Option<&str>) -> Result<()> {
        validate_system_prompt(
            self.provider(),
            &self.capabilities_snapshot(),
            system_prompt,
        )
    }

    /// Validate a thinking selection for this client. The
    /// default derives from the capability flag
    /// ([`validate_thinking_option`]: only
    /// `supports_thinking_option: Some(true)` accepts a
    /// non-blank id) plus, when `catalog` is supplied, the
    /// selected model's declared `thinkingOptions`
    /// ([`validate_thinking_option_catalog`]). The core calls
    /// this at agent creation and provider-switch dispatch
    /// with the fetched catalog (when the fetch succeeds);
    /// each adapter also calls it at the top of
    /// `create_session`/`resume_session` with its own model
    /// list as the catalog, so direct session callers, legacy
    /// records, and provider switches reject explicitly
    /// instead of the selection being silently dropped. A
    /// driver with a narrower value set than the catalog
    /// (Claude `--effort` levels) overrides this to add that
    /// check; it does not override to accept more than the
    /// capability flag allows.
    fn validate_thinking_option(
        &self,
        thinking_option_id: Option<&str>,
        model: Option<&str>,
        catalog: Option<&ProviderCatalog>,
    ) -> Result<()> {
        validate_thinking_option(
            self.provider(),
            &self.capabilities_snapshot(),
            thinking_option_id,
        )?;
        if let Some(catalog) = catalog {
            validate_thinking_option_catalog(self.provider(), catalog, model, thinking_option_id)?;
        }
        Ok(())
    }

    /// Validate per-session MCP servers for this client. The
    /// default derives from the capability flag alone: a
    /// driver declaring `supports_mcp_servers: false` rejects
    /// any configured server ([`McpServerFormat::Unsupported`]);
    /// a supporting driver accepts, because the core cannot
    /// know an embedder driver's wire format. Built-in drivers
    /// override this with their proven format
    /// ([`validate_mcp_servers_for_format`]): Claude carries
    /// every field, Codex rejects `sse`/`headers`/`alwaysLoad`,
    /// ACP rejects `alwaysLoad` and, once learned at
    /// `initialize`, http/sse transports the agent did not
    /// advertise in `mcpCapabilities` (unknown pre-spawn
    /// passes here; create/resume re-check post-initialize). The core calls this at agent
    /// creation before any record exists; each adapter also
    /// calls it at the top of `create_session`/`resume_session`
    /// so direct session callers, legacy records, and provider
    /// switches reject explicitly instead of a field being
    /// silently dropped by the converter. An adapter must not
    /// override this to accept more than its converter
    /// delivers.
    fn validate_mcp_servers(
        &self,
        servers: Option<&HashMap<String, McpServerConfig>>,
    ) -> Result<()> {
        if self.capabilities_snapshot().supports_mcp_servers {
            return Ok(());
        }
        validate_mcp_servers_for_format(self.provider(), McpServerFormat::Unsupported, servers)
    }

    /// Best-effort native archive hook: `archive_agent` calls
    /// this after the record is durably archived, only when
    /// the record carries a persistence handle and this client
    /// is still registered. A failure is logged, never fatal
    /// to the archive, and re-archiving retries the hook, so
    /// an override must be idempotent. The default is a no-op:
    /// no built-in adapter overrides it yet.
    async fn archive_native_session(&self, _handle: &PersistenceHandle) -> Result<()> {
        Ok(())
    }

    /// Best-effort native unarchive hook, called by workspace
    /// restore before the stamped agents are unarchived, only
    /// with a persistence handle and a registered client. A
    /// failure is logged, never fatal to the restore; an
    /// override must be idempotent. Default no-op.
    async fn unarchive_native_session(&self, _handle: &PersistenceHandle) -> Result<()> {
        Ok(())
    }

    async fn shutdown(&self) -> Result<()> {
        Ok(())
    }
}

/// Native image/file attachments are not wired end to end yet:
/// attachment storage (uploads the queue references) is an owner
/// design decision, and provider sessions take text prompts.
/// Until then a non-empty `images`/`attachments` field on a
/// prompt-bearing request must be refused explicitly instead of
/// silently dropped while the text runs (clients would believe
/// the attachment was delivered). Absent, `null`, and empty
/// arrays stay compatible.
pub fn reject_nonempty_attachments(body: &Value) -> std::result::Result<(), String> {
    for field in ["images", "attachments"] {
        match body.get(field) {
            None | Some(Value::Null) => {}
            Some(Value::Array(items)) if items.is_empty() => {}
            Some(Value::Array(_)) => {
                return Err(format!(
                    "'{field}' attachments are not supported by this host yet; send a text-only prompt"
                ));
            }
            Some(_) => {
                return Err(format!("'{field}' must be an array"));
            }
        }
    }
    Ok(())
}

/// Recursive form for schedule create/update: the prompt a
/// schedule stores has no attachment slot either, and the
/// attachment field a client means for that prompt can sit
/// nested (`target.config.images`, a flat target sibling, or
/// anywhere else in the body/args) where a top-level-only
/// check — and the target parser — would silently drop it
/// while the text-only schedule is stored. Every nested
/// `images`/`attachments` key is refused with its path;
/// absent, `null`, and empty arrays stay compatible at any
/// depth. `env`/`headers` string maps are not descended
/// into: their keys are arbitrary variable/header names, not
/// prompt fields (an MCP server env var may be named
/// `images`).
pub fn reject_nonempty_attachments_recursive(body: &Value) -> std::result::Result<(), String> {
    // Iterative walk over borrowed path segments: the
    // recursive form allocated a fresh path `String` per node
    // (quadratic bytes on a deep body) and recursed to body
    // depth. Segments borrow the body's keys; the path is
    // materialized — truncated in the middle, head and tail
    // kept — only when an error names it, so a hostile deep
    // or dense body costs one stack entry per node and the
    // error echo stays bounded however long the keys are.
    // Error precedence matches the recursive walk: an
    // object's own `images`/`attachments` fields (in that
    // order) before its children in map order, array items
    // in index order.
    #[derive(Clone, Copy)]
    enum Segment<'a> {
        Key(&'a str),
        Index(usize),
    }
    enum Step<'a> {
        /// Enter a child: push its segment, then visit it.
        Enter(Segment<'a>, &'a Value),
        /// Visit a value whose segment is already pushed
        /// (the root carries none).
        Visit(&'a Value),
        Exit,
    }
    const MAX_ERROR_PATH_BYTES: usize = 512;
    fn materialize(path: &[Segment<'_>], field: &str) -> String {
        let mut out = String::new();
        for segment in path {
            match segment {
                Segment::Key(key) => {
                    if !out.is_empty() {
                        out.push('.');
                    }
                    out.push_str(key);
                }
                Segment::Index(index) => {
                    out.push_str(&format!("[{index}]"));
                }
            }
        }
        if !out.is_empty() {
            out.push('.');
        }
        out.push_str(field);
        if out.len() > MAX_ERROR_PATH_BYTES {
            let half = MAX_ERROR_PATH_BYTES / 2;
            let mut head_end = half;
            while !out.is_char_boundary(head_end) {
                head_end -= 1;
            }
            let mut tail_start = out.len() - half;
            while !out.is_char_boundary(tail_start) {
                tail_start += 1;
            }
            out = format!("{}…{}", &out[..head_end], &out[tail_start..]);
        }
        out
    }

    let mut path: Vec<Segment<'_>> = Vec::new();
    let mut stack: Vec<Step<'_>> = vec![Step::Visit(body)];
    while let Some(step) = stack.pop() {
        let value = match step {
            Step::Exit => {
                path.pop();
                continue;
            }
            Step::Enter(segment, value) => {
                path.push(segment);
                value
            }
            Step::Visit(value) => value,
        };
        match value {
            Value::Object(map) => {
                for field in ["images", "attachments"] {
                    match map.get(field) {
                        None | Some(Value::Null) => {}
                        Some(Value::Array(items)) if items.is_empty() => {}
                        Some(Value::Array(_)) => {
                            return Err(format!(
                                "'{}' attachments are not supported by this host yet; send a text-only prompt",
                                materialize(&path, field)
                            ));
                        }
                        Some(_) => {
                            return Err(format!(
                                "'{}' must be an array",
                                materialize(&path, field)
                            ));
                        }
                    }
                }
                for (key, child) in map.iter().rev() {
                    if matches!(key.as_str(), "env" | "headers") {
                        continue;
                    }
                    stack.push(Step::Exit);
                    stack.push(Step::Enter(Segment::Key(key.as_str()), child));
                }
            }
            Value::Array(items) => {
                for (index, item) in items.iter().enumerate().rev() {
                    stack.push(Step::Exit);
                    stack.push(Step::Enter(Segment::Index(index), item));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// Serialized length without allocating the document: a
/// counting writer that aborts traversal once `cap` is
/// exceeded (returns `cap + 1` sentinel). Serialize-to-measure
/// allocated a full copy of every streamed event.
pub fn serialized_len_capped<T: serde::Serialize>(value: &T, cap: usize) -> usize {
    struct Counter {
        count: usize,
        cap: usize,
    }
    impl std::io::Write for Counter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.count = self.count.saturating_add(buf.len());
            if self.count > self.cap {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "serialized length over cap",
                ));
            }
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut counter = Counter { count: 0, cap };
    match serde_json::to_writer(&mut counter, value) {
        Ok(()) => counter.count,
        Err(_) if counter.count > cap => cap.saturating_add(1),
        Err(_) => usize::MAX / 2,
    }
}

/// Retained-size estimate for a value kept in memory, charged
/// per node instead of per serialized byte: a dense `Value`
/// (`[0,0,…]`, two serialized bytes per element) retains a
/// 24–32 B slot per element plus container capacity slack, so
/// charging serialized length let node-dense payloads pin many
/// times their byte budget in the timeline mirror, the event
/// ring, the turn channel, MSP view backfill, and the CLI
/// daemon client's update accumulation. The charges mirror
/// `parse_budget`'s node/container costs, so every retained
/// account in the core prices a node the same way. A counting
/// serializer walks the value without allocating; traversal
/// aborts once `cap` is exceeded (returns the `cap + 1`
/// sentinel), so pricing an over-budget payload costs a
/// bounded prefix walk. Struct field names are `&'static str`
/// and charge nothing; map keys are owned strings and charge
/// like any other string node. Do not pass a type carrying
/// `#[serde(flatten)]` (e.g. `TimelineItem`): serde buffers
/// flattened fields into a cloned `Content` tree, which
/// would allocate the payload this walk exists to avoid
/// copying — charge such a type field by field instead
/// (see `crate::timeline::approx_item_bytes_capped`).
pub fn retained_len_capped<T: serde::Serialize>(value: &T, cap: usize) -> usize {
    /// Per scalar/string node: the slot plus allocation slack.
    const NODE_BYTES: usize = 64;
    /// Per container (seq/map/struct/tuple) on top of children.
    const CONTAINER_BYTES: usize = 128;

    #[derive(Debug)]
    struct OverCap;
    impl std::fmt::Display for OverCap {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("retained length over cap")
        }
    }
    impl std::error::Error for OverCap {}
    impl serde::ser::Error for OverCap {
        fn custom<T: std::fmt::Display>(_: T) -> Self {
            OverCap
        }
    }

    struct Counter {
        count: usize,
        cap: usize,
    }
    impl Counter {
        fn charge(&mut self, bytes: usize) -> std::result::Result<(), OverCap> {
            self.count = self.count.saturating_add(bytes);
            if self.count > self.cap {
                Err(OverCap)
            } else {
                Ok(())
            }
        }
        fn node(&mut self) -> std::result::Result<(), OverCap> {
            self.charge(NODE_BYTES)
        }
        fn container(&mut self) -> std::result::Result<(), OverCap> {
            self.charge(CONTAINER_BYTES)
        }
    }

    struct Retained<'a>(&'a mut Counter);

    macro_rules! scalar {
        ($($method:ident : $ty:ty),* $(,)?) => {$(
            fn $method(self, _: $ty) -> std::result::Result<(), OverCap> {
                self.0.node()
            }
        )*};
    }

    impl<'a> serde::Serializer for Retained<'a> {
        type Ok = ();
        type Error = OverCap;
        type SerializeSeq = Compound<'a>;
        type SerializeTuple = Compound<'a>;
        type SerializeTupleStruct = Compound<'a>;
        type SerializeTupleVariant = Compound<'a>;
        type SerializeMap = Compound<'a>;
        type SerializeStruct = Compound<'a>;
        type SerializeStructVariant = Compound<'a>;

        scalar! {
            serialize_bool: bool,
            serialize_i8: i8, serialize_i16: i16,
            serialize_i32: i32, serialize_i64: i64,
            serialize_i128: i128,
            serialize_u8: u8, serialize_u16: u16,
            serialize_u32: u32, serialize_u64: u64,
            serialize_u128: u128,
            serialize_f32: f32, serialize_f64: f64,
            serialize_char: char
        }

        fn serialize_str(self, value: &str) -> std::result::Result<(), OverCap> {
            self.0.charge(NODE_BYTES.saturating_add(value.len()))
        }
        fn serialize_bytes(self, value: &[u8]) -> std::result::Result<(), OverCap> {
            self.0.charge(NODE_BYTES.saturating_add(value.len()))
        }
        fn serialize_none(self) -> std::result::Result<(), OverCap> {
            self.0.node()
        }
        fn serialize_some<T: ?Sized + serde::Serialize>(
            self,
            value: &T,
        ) -> std::result::Result<(), OverCap> {
            // The `Option` slot is the inner value's slot.
            value.serialize(Retained(self.0))
        }
        fn serialize_unit(self) -> std::result::Result<(), OverCap> {
            self.0.node()
        }
        fn serialize_unit_struct(self, _: &'static str) -> std::result::Result<(), OverCap> {
            self.0.node()
        }
        fn serialize_unit_variant(
            self,
            _: &'static str,
            _: u32,
            _: &'static str,
        ) -> std::result::Result<(), OverCap> {
            self.0.node()
        }
        fn serialize_newtype_struct<T: ?Sized + serde::Serialize>(
            self,
            _: &'static str,
            value: &T,
        ) -> std::result::Result<(), OverCap> {
            value.serialize(Retained(self.0))
        }
        fn serialize_newtype_variant<T: ?Sized + serde::Serialize>(
            self,
            _: &'static str,
            _: u32,
            _: &'static str,
            value: &T,
        ) -> std::result::Result<(), OverCap> {
            value.serialize(Retained(self.0))
        }
        fn serialize_seq(self, _: Option<usize>) -> std::result::Result<Compound<'a>, OverCap> {
            self.0.container()?;
            Ok(Compound(self.0))
        }
        fn serialize_tuple(self, _: usize) -> std::result::Result<Compound<'a>, OverCap> {
            self.0.container()?;
            Ok(Compound(self.0))
        }
        fn serialize_tuple_struct(
            self,
            _: &'static str,
            _: usize,
        ) -> std::result::Result<Compound<'a>, OverCap> {
            self.0.container()?;
            Ok(Compound(self.0))
        }
        fn serialize_tuple_variant(
            self,
            _: &'static str,
            _: u32,
            _: &'static str,
            _: usize,
        ) -> std::result::Result<Compound<'a>, OverCap> {
            self.0.container()?;
            Ok(Compound(self.0))
        }
        fn serialize_map(self, _: Option<usize>) -> std::result::Result<Compound<'a>, OverCap> {
            self.0.container()?;
            Ok(Compound(self.0))
        }
        fn serialize_struct(
            self,
            _: &'static str,
            _: usize,
        ) -> std::result::Result<Compound<'a>, OverCap> {
            self.0.container()?;
            Ok(Compound(self.0))
        }
        fn serialize_struct_variant(
            self,
            _: &'static str,
            _: u32,
            _: &'static str,
            _: usize,
        ) -> std::result::Result<Compound<'a>, OverCap> {
            self.0.container()?;
            Ok(Compound(self.0))
        }
        fn is_human_readable(&self) -> bool {
            true
        }
    }

    struct Compound<'a>(&'a mut Counter);

    impl serde::ser::SerializeSeq for Compound<'_> {
        type Ok = ();
        type Error = OverCap;
        fn serialize_element<T: ?Sized + serde::Serialize>(
            &mut self,
            value: &T,
        ) -> std::result::Result<(), OverCap> {
            value.serialize(Retained(&mut *self.0))
        }
        fn end(self) -> std::result::Result<(), OverCap> {
            Ok(())
        }
    }
    impl serde::ser::SerializeTuple for Compound<'_> {
        type Ok = ();
        type Error = OverCap;
        fn serialize_element<T: ?Sized + serde::Serialize>(
            &mut self,
            value: &T,
        ) -> std::result::Result<(), OverCap> {
            value.serialize(Retained(&mut *self.0))
        }
        fn end(self) -> std::result::Result<(), OverCap> {
            Ok(())
        }
    }
    impl serde::ser::SerializeTupleStruct for Compound<'_> {
        type Ok = ();
        type Error = OverCap;
        fn serialize_field<T: ?Sized + serde::Serialize>(
            &mut self,
            value: &T,
        ) -> std::result::Result<(), OverCap> {
            value.serialize(Retained(&mut *self.0))
        }
        fn end(self) -> std::result::Result<(), OverCap> {
            Ok(())
        }
    }
    impl serde::ser::SerializeTupleVariant for Compound<'_> {
        type Ok = ();
        type Error = OverCap;
        fn serialize_field<T: ?Sized + serde::Serialize>(
            &mut self,
            value: &T,
        ) -> std::result::Result<(), OverCap> {
            value.serialize(Retained(&mut *self.0))
        }
        fn end(self) -> std::result::Result<(), OverCap> {
            Ok(())
        }
    }
    impl serde::ser::SerializeMap for Compound<'_> {
        type Ok = ();
        type Error = OverCap;
        fn serialize_key<T: ?Sized + serde::Serialize>(
            &mut self,
            key: &T,
        ) -> std::result::Result<(), OverCap> {
            key.serialize(Retained(&mut *self.0))
        }
        fn serialize_value<T: ?Sized + serde::Serialize>(
            &mut self,
            value: &T,
        ) -> std::result::Result<(), OverCap> {
            value.serialize(Retained(&mut *self.0))
        }
        fn end(self) -> std::result::Result<(), OverCap> {
            Ok(())
        }
    }
    impl serde::ser::SerializeStruct for Compound<'_> {
        type Ok = ();
        type Error = OverCap;
        fn serialize_field<T: ?Sized + serde::Serialize>(
            &mut self,
            _: &'static str,
            value: &T,
        ) -> std::result::Result<(), OverCap> {
            value.serialize(Retained(&mut *self.0))
        }
        fn end(self) -> std::result::Result<(), OverCap> {
            Ok(())
        }
    }
    impl serde::ser::SerializeStructVariant for Compound<'_> {
        type Ok = ();
        type Error = OverCap;
        fn serialize_field<T: ?Sized + serde::Serialize>(
            &mut self,
            _: &'static str,
            value: &T,
        ) -> std::result::Result<(), OverCap> {
            value.serialize(Retained(&mut *self.0))
        }
        fn end(self) -> std::result::Result<(), OverCap> {
            Ok(())
        }
    }

    let mut counter = Counter { count: 0, cap };
    match value.serialize(Retained(&mut counter)) {
        Ok(()) => counter.count,
        Err(_) if counter.count > cap => cap.saturating_add(1),
        Err(_) => usize::MAX / 2,
    }
}

/// Retained charge for one stream event. The `Timeline`
/// variant charges its item field by field
/// ([`crate::timeline::approx_item_bytes_capped`]) because
/// the item's flattened kind would clone through serde's
/// flatten buffering; every other variant's fields contain
/// no flatten and charge through the counting serializer.
/// The match is exhaustive so a new variant cannot silently
/// charge as a bare provider string.
pub(crate) fn stream_event_retained_len_capped(event: &AgentStreamEvent, cap: usize) -> usize {
    match event {
        AgentStreamEvent::Timeline {
            item,
            provider,
            turn_id,
            timestamp,
            turn_metrics,
        } => {
            let total = 128usize
                .saturating_add(crate::timeline::approx_item_bytes_capped(item, cap))
                .saturating_add(retained_len_capped(provider, cap))
                .saturating_add(retained_len_capped(turn_id, cap))
                .saturating_add(retained_len_capped(timestamp, cap))
                .saturating_add(retained_len_capped(turn_metrics, cap));
            total.min(cap.saturating_add(1))
        }
        AgentStreamEvent::ThreadStarted { .. }
        | AgentStreamEvent::TurnStarted { .. }
        | AgentStreamEvent::TurnCompleted { .. }
        | AgentStreamEvent::TurnFailed { .. }
        | AgentStreamEvent::TurnCanceled { .. }
        | AgentStreamEvent::UsageUpdated { .. }
        | AgentStreamEvent::SessionMetricsUpdated { .. }
        | AgentStreamEvent::ModeChanged { .. }
        | AgentStreamEvent::PermissionRequested { .. }
        | AgentStreamEvent::PermissionResolved { .. }
        | AgentStreamEvent::AttentionRequired { .. }
        | AgentStreamEvent::ProviderSubagent { .. }
        | AgentStreamEvent::BackgroundWork { .. } => retained_len_capped(event, cap),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_agents_tools_wire_spelling_and_legacy_alias() {
        // Serialization emits the agents spelling only.
        let caps = AgentCapabilityFlags {
            supports_native_agents_tools: Some(false),
            ..Default::default()
        };
        let wire = serde_json::to_value(&caps).unwrap();
        assert_eq!(wire["supportsNativeAgentsTools"], false);
        assert!(wire.get("supportsNativePaseoTools").is_none());

        // Both spellings read into the same field, and neither
        // leaks into the flattened `extra` map.
        for key in ["supportsNativeAgentsTools", "supportsNativePaseoTools"] {
            let mut wire = serde_json::to_value(AgentCapabilityFlags::default()).unwrap();
            wire[key] = serde_json::json!(true);
            let parsed: AgentCapabilityFlags = serde_json::from_value(wire).unwrap();
            assert_eq!(parsed.supports_native_agents_tools, Some(true), "{key}");
            assert!(!parsed.extra.contains_key(key), "{key}");
        }

        // Both spellings at once is a duplicate field, never a
        // silent pick between conflicting values.
        let mut wire = serde_json::to_value(AgentCapabilityFlags::default()).unwrap();
        wire["supportsNativeAgentsTools"] = serde_json::json!(true);
        wire["supportsNativePaseoTools"] = serde_json::json!(false);
        assert!(serde_json::from_value::<AgentCapabilityFlags>(wire).is_err());
    }

    #[test]
    fn thinking_option_capability_and_catalog_validation() {
        // Capability: only Some(true) accepts a non-blank id;
        // absent/blank always passes.
        for (flag, ok) in [(Some(true), true), (Some(false), false), (None, false)] {
            let caps = AgentCapabilityFlags {
                supports_thinking_option: flag,
                ..Default::default()
            };
            assert_eq!(
                validate_thinking_option("p", &caps, Some("high")).is_ok(),
                ok,
                "{flag:?}"
            );
            assert!(validate_thinking_option("p", &caps, None).is_ok());
            assert!(validate_thinking_option("p", &caps, Some("  ")).is_ok());
        }
        let err =
            validate_thinking_option("opencode", &Default::default(), Some("high")).unwrap_err();
        assert!(err.to_string().contains("thinkingOptionId"), "{err}");
        assert!(err.to_string().contains("supportsThinkingOption"), "{err}");
        assert!(err.to_string().contains("'opencode'"), "{err}");

        // Catalog: declared thinkingOptions on the selected
        // model bound the id (by id or alias, or the default
        // model when none is selected); undeclared models and
        // models declaring none pass through.
        let model = |id: &str, default: bool, thinking: Option<Vec<&str>>| AgentModelDefinition {
            provider: "p".into(),
            id: id.into(),
            aliases: Some(vec![format!("{id}-alias")]),
            is_selectable: Some(true),
            label: id.into(),
            description: None,
            is_default: Some(default),
            context_window_max_tokens: None,
            thinking_options: thinking.map(|ids| {
                ids.into_iter()
                    .map(|id| AgentSelectOption {
                        id: id.into(),
                        label: id.into(),
                        description: None,
                        is_default: false,
                    })
                    .collect()
            }),
            default_thinking_option_id: None,
            legacy: None,
        };
        let catalog = ProviderCatalog {
            models: vec![
                model("m1", true, Some(vec!["low", "high"])),
                model("m2", false, None),
                model("m3", false, Some(vec![])),
            ],
            ..Default::default()
        };
        let check = |model: Option<&str>, thinking: &str| {
            validate_thinking_option_catalog("p", &catalog, model, Some(thinking))
        };
        assert!(check(Some("m1"), "high").is_ok());
        assert!(check(Some("m1-alias"), "low").is_ok());
        let err = check(Some("m1"), "turbo").unwrap_err();
        assert!(
            err.to_string().contains("unknown thinkingOptionId 'turbo'"),
            "{err}"
        );
        assert!(err.to_string().contains("known: low, high"), "{err}");
        // Caller-supplied ids are bounded in the echo.
        let long = "x".repeat(4096);
        let err = check(Some("m1"), &long).unwrap_err().to_string();
        assert!(err.contains("[truncated, 4096 bytes total]"), "{err}");
        assert!(err.len() < 512, "{}", err.len());
        // No model selected: the default-flagged model bounds.
        assert!(check(None, "high").is_ok());
        assert!(check(None, "turbo").is_err());
        // Undeclared model / no declared options: pass through.
        assert!(check(Some("nope"), "turbo").is_ok());
        assert!(check(Some("m2"), "turbo").is_ok());
        assert!(check(Some("m3"), "turbo").is_ok());
    }

    #[test]
    fn provider_options_capability_validation() {
        // Capability: only Some(true) accepts a non-null value;
        // absent/empty/null-only always passes (null = unset).
        let opts = |value: serde_json::Value| -> HashMap<String, Value> {
            serde_json::from_value(value).unwrap()
        };
        for (flag, ok) in [(Some(true), true), (Some(false), false), (None, false)] {
            let caps = AgentCapabilityFlags {
                supports_provider_options: flag,
                ..Default::default()
            };
            assert_eq!(
                validate_provider_options("p", &caps, Some(&opts(serde_json::json!({"a": 1}))))
                    .is_ok(),
                ok,
                "{flag:?}"
            );
            for passing in [
                None,
                Some(opts(serde_json::json!({}))),
                Some(opts(serde_json::json!({"a": null, "b": null}))),
            ] {
                assert!(
                    validate_provider_options("p", &caps, passing.as_ref()).is_ok(),
                    "{flag:?} {passing:?}"
                );
            }
        }
        // Key-specific, sorted-first non-null key, value never
        // echoed; a nested object is a value, not null-only.
        let err = validate_provider_options(
            "pi",
            &Default::default(),
            Some(&opts(serde_json::json!({
                "zeta": "do-not-echo",
                "alpha": {"nested": null},
                "cleared": null
            }))),
        )
        .unwrap_err();
        assert!(err.to_string().contains("providerOptions.alpha"), "{err}");
        assert!(err.to_string().contains("supportsProviderOptions"), "{err}");
        assert!(err.to_string().contains("'pi'"), "{err}");
        assert!(!err.to_string().contains("do-not-echo"), "{err}");
        // Wire shape: camelCase, absent when unknown.
        let caps = AgentCapabilityFlags {
            supports_provider_options: Some(false),
            ..Default::default()
        };
        assert_eq!(
            serde_json::to_value(&caps).unwrap()["supportsProviderOptions"],
            false
        );
        assert!(serde_json::to_value(AgentCapabilityFlags::default())
            .unwrap()
            .get("supportsProviderOptions")
            .is_none());
    }

    #[test]
    fn agent_config_caps_bound_durable_inputs() {
        // Absent/small config passes; each field refuses over
        // its byte/count cap with the field and limit named,
        // never a value (options/env may carry credentials).
        assert!(validate_agent_config_caps(None, None, None, None).is_ok());
        let at_prompt = "x".repeat(MAX_SYSTEM_PROMPT_BYTES);
        assert!(validate_agent_config_caps(Some(&at_prompt), None, None, None).is_ok());
        let over_prompt = "x".repeat(MAX_SYSTEM_PROMPT_BYTES + 1);
        let err = validate_agent_config_caps(Some(&over_prompt), None, None, None).unwrap_err();
        assert!(err.to_string().contains("'systemPrompt'"), "{err}");
        assert!(
            err.to_string()
                .contains(&MAX_SYSTEM_PROMPT_BYTES.to_string()),
            "{err}"
        );

        let options =
            |value: Value| -> HashMap<String, Value> { serde_json::from_value(value).unwrap() };
        // Entry count: at cap passes, one over refuses.
        let many: HashMap<String, Value> = (0..MAX_PROVIDER_OPTIONS_ENTRIES)
            .map(|i| (format!("k{i}"), Value::Null))
            .collect();
        assert!(validate_agent_config_caps(None, Some(&many), None, None).is_ok());
        let mut too_many = many.clone();
        too_many.insert("one-more".into(), Value::Null);
        let err = validate_agent_config_caps(None, Some(&too_many), None, None).unwrap_err();
        assert!(err.to_string().contains("'providerOptions'"), "{err}");
        assert!(err.to_string().contains("entry limit"), "{err}");
        // Serialized bytes: a single huge string value.
        let big = options(serde_json::json!({
            "settings": "x".repeat(MAX_PROVIDER_OPTIONS_BYTES)
        }));
        let err = validate_agent_config_caps(None, Some(&big), None, None).unwrap_err();
        assert!(err.to_string().contains("byte limit serialized"), "{err}");
        // Node-dense value under the serialized cap still
        // refuses on retained size: [0,0,…] is two serialized
        // bytes per element but a full slot per element kept.
        let dense = options(serde_json::json!({
            "allowedTools": vec![0; MAX_AGENT_CONFIG_RETAINED_BYTES / 32]
        }));
        assert!(
            serialized_len_capped(&dense, MAX_PROVIDER_OPTIONS_BYTES) <= MAX_PROVIDER_OPTIONS_BYTES
        );
        let err = validate_agent_config_caps(None, Some(&dense), None, None).unwrap_err();
        assert!(err.to_string().contains("retained size"), "{err}");
        // featureValues is capped under its own name, and the
        // folded merge must fit too: two halves each under
        // the cap whose merge is over it refuse as
        // providerOptions (a schedule storing both would
        // otherwise fail every run's creation).
        let half = "x".repeat(MAX_PROVIDER_OPTIONS_BYTES * 3 / 4);
        let feature = options(serde_json::json!({ "a": half }));
        let explicit = options(serde_json::json!({ "b": half }));
        assert!(validate_agent_config_caps(None, None, Some(&feature), None).is_ok());
        let err =
            validate_agent_config_caps(None, Some(&explicit), Some(&feature), None).unwrap_err();
        assert!(err.to_string().contains("'providerOptions'"), "{err}");

        // mcpServers: server count, per-server args/env
        // counts, and serialized bytes.
        let stdio = |args: Option<Vec<String>>, env: Option<HashMap<String, String>>| {
            McpServerConfig::Stdio {
                command: "docs-mcp".into(),
                args,
                env,
                always_load: None,
            }
        };
        let servers: HashMap<String, McpServerConfig> = (0..MAX_MCP_SERVERS)
            .map(|i| (format!("s{i}"), stdio(None, None)))
            .collect();
        assert!(validate_agent_config_caps(None, None, None, Some(&servers)).is_ok());
        let mut too_many = servers.clone();
        too_many.insert("one-more".into(), stdio(None, None));
        let err = validate_agent_config_caps(None, None, None, Some(&too_many)).unwrap_err();
        assert!(err.to_string().contains("'mcpServers'"), "{err}");
        assert!(err.to_string().contains("entry limit"), "{err}");
        for server in [
            stdio(Some(vec!["a".into(); MAX_MCP_SERVER_ARGS + 1]), None),
            stdio(
                None,
                Some(
                    (0..=MAX_MCP_SERVER_MAP_ENTRIES)
                        .map(|i| (format!("K{i}"), "v".into()))
                        .collect(),
                ),
            ),
            McpServerConfig::Http {
                url: "https://example.invalid/mcp".into(),
                headers: Some(
                    (0..=MAX_MCP_SERVER_MAP_ENTRIES)
                        .map(|i| (format!("H{i}"), "v".into()))
                        .collect(),
                ),
                always_load: None,
            },
        ] {
            let one = HashMap::from([("docs".to_string(), server)]);
            let err = validate_agent_config_caps(None, None, None, Some(&one)).unwrap_err();
            assert!(err.to_string().contains("entry limit"), "{err}");
            assert!(!err.to_string().contains("docs"), "{err}");
        }
        let big_env = HashMap::from([(
            "docs".to_string(),
            stdio(
                None,
                Some(HashMap::from([(
                    "TOKEN".into(),
                    "x".repeat(MAX_MCP_SERVERS_BYTES),
                )])),
            ),
        )]);
        let err = validate_agent_config_caps(None, None, None, Some(&big_env)).unwrap_err();
        assert!(err.to_string().contains("byte limit serialized"), "{err}");
        assert!(!err.to_string().contains("TOKEN"), "{err}");
    }

    #[test]
    fn permission_response_strict_cross_behavior_fields() {
        let ok_allow = serde_json::json!({"behavior": "allow", "selectedActionId": "a",
            "updatedInput": {"x": 1}});
        assert!(matches!(
            parse_permission_response(&ok_allow),
            Some(AgentPermissionResponse::Allow { .. })
        ));
        let ok_deny = serde_json::json!({"behavior": "deny", "message": "no",
            "interrupt": true});
        assert!(matches!(
            parse_permission_response(&ok_deny),
            Some(AgentPermissionResponse::Deny { .. })
        ));
        for bad in [
            serde_json::json!({"behavior": "allow", "message": "no"}),
            serde_json::json!({"behavior": "allow", "interrupt": true}),
            serde_json::json!({"behavior": "deny", "updatedInput": {}}),
            serde_json::json!({"behavior": "allow", "selectedActionID": "a"}),
            serde_json::json!({"behavior": "maybe"}),
            serde_json::json!("allow"),
        ] {
            assert!(parse_permission_response(&bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn mcp_server_shapes_per_provider() {
        let headers = || {
            Some(HashMap::from([(
                "Authorization".to_string(),
                "Bearer secret".to_string(),
            )]))
        };
        let servers = HashMap::from([
            (
                "paseo".to_string(),
                McpServerConfig::Stdio {
                    command: "/bin/agents-mcp".into(),
                    args: Some(vec!["--home".into(), "/h".into()]),
                    env: None,
                    always_load: Some(true),
                },
            ),
            (
                "web".to_string(),
                McpServerConfig::Http {
                    url: "https://example.invalid/mcp".into(),
                    headers: headers(),
                    always_load: Some(false),
                },
            ),
            (
                "stream".to_string(),
                McpServerConfig::Sse {
                    url: "https://example.invalid/sse".into(),
                    headers: headers(),
                    always_load: Some(true),
                },
            ),
        ]);
        // ACP: stdio/http/sse + headers carried, sorted by
        // name; no alwaysLoad key exists in the shape.
        let acp = mcp_servers_acp(&servers);
        assert_eq!(acp[0]["name"], "paseo");
        assert_eq!(acp[0]["command"], "/bin/agents-mcp");
        assert_eq!(acp[0]["args"][1], "/h");
        assert_eq!(acp[1]["name"], "stream");
        assert_eq!(acp[1]["type"], "sse");
        assert_eq!(acp[1]["headers"][0]["name"], "Authorization");
        assert_eq!(acp[2]["name"], "web");
        assert_eq!(acp[2]["type"], "http");
        assert_eq!(acp[2]["headers"][0]["value"], "Bearer secret");
        for entry in acp.as_array().unwrap() {
            assert!(entry.get("alwaysLoad").is_none(), "{entry}");
        }
        // Codex: the validated subset only (stdio + http url);
        // sse/headers/alwaysLoad reject before this converter
        // (validate_mcp_servers_for_format below).
        let codex_servers = HashMap::from([
            (
                "paseo".to_string(),
                McpServerConfig::Stdio {
                    command: "/bin/agents-mcp".into(),
                    args: Some(vec!["--home".into(), "/h".into()]),
                    env: None,
                    always_load: None,
                },
            ),
            (
                "web".to_string(),
                McpServerConfig::Http {
                    url: "https://example.invalid/mcp".into(),
                    headers: None,
                    always_load: None,
                },
            ),
        ]);
        let codex = mcp_servers_codex_config(&codex_servers);
        assert_eq!(codex["paseo"]["command"], "/bin/agents-mcp");
        assert_eq!(
            codex["web"],
            serde_json::json!({"url": "https://example.invalid/mcp"})
        );
        // Claude: every field passes, alwaysLoad included
        // (true and explicit false alike).
        let claude: Value = serde_json::from_str(&mcp_servers_claude_json(&servers)).unwrap();
        assert_eq!(claude["mcpServers"]["paseo"]["args"][0], "--home");
        assert_eq!(claude["mcpServers"]["paseo"]["alwaysLoad"], true);
        assert_eq!(claude["mcpServers"]["web"]["type"], "http");
        assert_eq!(
            claude["mcpServers"]["web"]["headers"]["Authorization"],
            "Bearer secret"
        );
        assert_eq!(claude["mcpServers"]["web"]["alwaysLoad"], false);
        assert_eq!(claude["mcpServers"]["stream"]["type"], "sse");
        assert_eq!(
            claude["mcpServers"]["stream"]["headers"]["Authorization"],
            "Bearer secret"
        );
        assert_eq!(claude["mcpServers"]["stream"]["alwaysLoad"], true);
    }

    #[test]
    fn mcp_server_format_validation_is_key_specific() {
        let one = |server: McpServerConfig| HashMap::from([("docs".to_string(), server)]);
        let stdio = |always_load| McpServerConfig::Stdio {
            command: "docs-mcp".into(),
            args: None,
            env: None,
            always_load,
        };
        let http = |headers, always_load| McpServerConfig::Http {
            url: "https://example.invalid/mcp".into(),
            headers,
            always_load,
        };
        let sse = |headers, always_load| McpServerConfig::Sse {
            url: "https://example.invalid/sse".into(),
            headers,
            always_load,
        };
        let auth = || {
            Some(HashMap::from([(
                "Authorization".to_string(),
                "Bearer secret".to_string(),
            )]))
        };
        use McpServerFormat::*;
        // Claude carries everything; absent/empty passes all.
        for format in [Claude, Codex, Acp, Unsupported] {
            assert!(validate_mcp_servers_for_format("p", format, None).is_ok());
            assert!(validate_mcp_servers_for_format("p", format, Some(&HashMap::new())).is_ok());
        }
        for server in [
            stdio(Some(true)),
            http(auth(), Some(true)),
            sse(auth(), Some(true)),
        ] {
            assert!(validate_mcp_servers_for_format("claude", Claude, Some(&one(server))).is_ok());
        }
        // Codex: stdio + bare http pass; false/empty are the
        // delivered default and pass too.
        for server in [
            stdio(None),
            stdio(Some(false)),
            http(None, None),
            http(Some(HashMap::new()), Some(false)),
        ] {
            assert!(validate_mcp_servers_for_format("codex", Codex, Some(&one(server))).is_ok());
        }
        // Codex rejects sse / headers / alwaysLoad, naming the
        // exact key and never the header value.
        for (server, key) in [
            (sse(None, None), "mcpServers[\"docs\"].type"),
            (sse(auth(), None), "mcpServers[\"docs\"].type"),
            (http(auth(), None), "mcpServers[\"docs\"].headers"),
            (stdio(Some(true)), "mcpServers[\"docs\"].alwaysLoad"),
            (http(None, Some(true)), "mcpServers[\"docs\"].alwaysLoad"),
        ] {
            let err =
                validate_mcp_servers_for_format("codex", Codex, Some(&one(server))).unwrap_err();
            assert!(err.to_string().contains(key), "{key}: {err}");
            assert!(err.to_string().contains("'codex'"), "{err}");
            assert!(!err.to_string().contains("secret"), "{err}");
        }
        // ACP: headers/sse pass, alwaysLoad rejects.
        for server in [stdio(None), http(auth(), None), sse(auth(), Some(false))] {
            assert!(validate_mcp_servers_for_format("cursor", Acp, Some(&one(server))).is_ok());
        }
        let err = validate_mcp_servers_for_format("cursor", Acp, Some(&one(stdio(Some(true)))))
            .unwrap_err();
        assert!(
            err.to_string().contains("mcpServers[\"docs\"].alwaysLoad"),
            "{err}"
        );
        assert!(err.to_string().contains("'cursor'"), "{err}");
        // Unsupported: any server rejects, key-specific.
        let err = validate_mcp_servers_for_format("pi", Unsupported, Some(&one(stdio(None))))
            .unwrap_err();
        assert!(err.to_string().contains("mcpServers[\"docs\"]"), "{err}");
        assert!(err.to_string().contains("supportsMcpServers"), "{err}");
        // Sorted names: the first offending server in name
        // order is reported, whatever the map order.
        let many = HashMap::from([
            ("zeta".to_string(), http(auth(), None)),
            ("alpha".to_string(), sse(None, None)),
        ]);
        let err = validate_mcp_servers_for_format("codex", Codex, Some(&many)).unwrap_err();
        assert!(
            err.to_string().contains("mcpServers[\"alpha\"].type"),
            "{err}"
        );
        // A hostile server name is bounded in the key echo.
        let long_name = "n".repeat(4096);
        let servers = HashMap::from([(long_name, stdio(None))]);
        let err = validate_mcp_servers_for_format("pi", Unsupported, Some(&servers))
            .unwrap_err()
            .to_string();
        assert!(err.contains("[truncated, 4096 bytes total]"), "{err}");
        assert!(err.len() < 512, "{}", err.len());
    }

    #[test]
    fn mcp_server_config_rejects_unknown_fields() {
        use serde_json::json;
        for bad in [
            json!({"type": "stdio", "command": "x", "envv": {}}),
            json!({"type": "http", "url": "https://e.test", "headerz": {}}),
            json!({"type": "sse", "url": "https://e.test", "command": "x"}),
        ] {
            assert!(
                serde_json::from_value::<McpServerConfig>(bad.clone()).is_err(),
                "{bad}"
            );
        }
        assert!(serde_json::from_value::<McpServerConfig>(
            json!({"type": "stdio", "command": "x", "alwaysLoad": true})
        )
        .is_ok());
    }

    #[test]
    fn stream_event_json_shape() {
        let ev = AgentStreamEvent::TurnCompleted {
            provider: "codex".into(),
            usage: Some(AgentUsage {
                input_tokens: Some(10),
                output_tokens: Some(5),
                ..Default::default()
            }),
            turn_id: Some("t1".into()),
            metrics: None,
        };
        let json = serde_json::to_value(&ev).unwrap();
        assert_eq!(json["type"], "turn_completed");
        assert_eq!(json["usage"]["inputTokens"], 10);
        assert!(ev.is_terminal());
        assert_eq!(ev.turn_id(), Some("t1"));
    }

    #[test]
    fn mcp_config_untagged_by_type() {
        let cfg = McpServerConfig::Stdio {
            command: "npx".into(),
            args: Some(vec!["-y".into(), "mcp-server".into()]),
            env: None,
            always_load: None,
        };
        let json = serde_json::to_value(&cfg).unwrap();
        assert_eq!(json["type"], "stdio");
        assert_eq!(json["command"], "npx");
    }

    #[test]
    fn merge_provider_options_deep_merges_agent_over_defaults() {
        let base: HashMap<String, Value> = serde_json::from_value(serde_json::json!({
            "a": 1,
            "nested": { "x": 1, "y": 2 },
            "list": [1, 2],
            "cleared": "default"
        }))
        .unwrap();
        let over: HashMap<String, Value> = serde_json::from_value(serde_json::json!({
            "nested": { "y": 20, "z": 30 },
            "list": [3],
            "cleared": null
        }))
        .unwrap();
        let merged = merge_provider_options(Some(&base), Some(&over)).unwrap();
        assert_eq!(merged["a"], 1);
        assert_eq!(
            merged["nested"],
            serde_json::json!({ "x": 1, "y": 20, "z": 30 })
        );
        assert_eq!(merged["list"], serde_json::json!([3]), "arrays replace");
        assert_eq!(merged["cleared"], Value::Null, "null replaces (unset)");
        assert_eq!(merge_provider_options(None, None), None);
        assert_eq!(merge_provider_options(Some(&HashMap::new()), None), None);
        // Characterization pins for the kernel delegation:
        // three-level deep merge, scalar replaces object,
        // object replaces scalar, empty over keeps base.
        let deep_base: HashMap<String, Value> = serde_json::from_value(serde_json::json!({
            "l1": { "l2": { "keep": 1, "swap": { "old": true } }, "scalar": 5 }
        }))
        .unwrap();
        let deep_over: HashMap<String, Value> = serde_json::from_value(serde_json::json!({
            "l1": { "l2": { "swap": "flat", "added": 2 }, "scalar": { "now": "object" } }
        }))
        .unwrap();
        let deep = merge_provider_options(Some(&deep_base), Some(&deep_over)).unwrap();
        assert_eq!(
            deep["l1"],
            serde_json::json!({
                "l2": { "keep": 1, "swap": "flat", "added": 2 },
                "scalar": { "now": "object" }
            })
        );
        assert_eq!(
            merge_provider_options(Some(&deep_base), Some(&HashMap::new())),
            Some(deep_base.clone())
        );
        assert_eq!(
            merge_provider_options(None, Some(&HashMap::new())),
            None,
            "empty result is None"
        );
        // Unknown-key error names the first unknown key in sorted order.
        let unknown: HashMap<String, Value> =
            serde_json::from_value(serde_json::json!({ "zeta": 1, "alpha": 2 })).unwrap();
        let err = validate_known_provider_options("codex", Some(&unknown), &["known"]).unwrap_err();
        assert!(err.to_string().contains("providerOptions.alpha"), "{err}");
    }

    #[test]
    fn unknown_key_echoes_are_truncated_and_count_capped() {
        assert_eq!(bound_echo_key("short"), "short");
        let long = "x".repeat(500);
        let echoed = bound_echo_key(&long);
        assert!(echoed.contains("[truncated, 500 bytes total]"), "{echoed}");
        assert!(echoed.len() < 200, "{echoed}");
        let keys: Vec<String> = (0..20).map(|i| format!("k{i}")).collect();
        let joined = bound_echo_keys(keys.iter().map(String::as_str), keys.len());
        assert!(joined.ends_with("and 4 more"), "{joined}");
        assert_eq!(joined.matches(", ").count(), MAX_ECHO_KEYS);
        // Single-key sites: MCP server config field/type and
        // providerOptions key all echo through the bound.
        let mut obj = serde_json::Map::new();
        obj.insert("type".into(), serde_json::json!("stdio"));
        obj.insert("command".into(), serde_json::json!("x"));
        obj.insert(long.clone(), serde_json::json!(1));
        let err = serde_json::from_value::<McpServerConfig>(Value::Object(obj))
            .unwrap_err()
            .to_string();
        assert!(err.contains("[truncated, 500 bytes total]"), "{err}");
        let options: HashMap<String, Value> = [(long, serde_json::json!(1))].into_iter().collect();
        let err = validate_known_provider_options("codex", Some(&options), &["known"])
            .unwrap_err()
            .to_string();
        assert!(err.contains("[truncated, 500 bytes total]"), "{err}");
        assert!(err.len() < 300, "echo bounded: {} bytes", err.len());
    }

    #[test]
    fn nonempty_attachments_rejected_empty_ok() {
        assert!(reject_nonempty_attachments(&serde_json::json!({})).is_ok());
        assert!(reject_nonempty_attachments(
            &serde_json::json!({"images": [], "attachments": null})
        )
        .is_ok());
        assert!(
            reject_nonempty_attachments(&serde_json::json!({"images": [{"data": "x"}]})).is_err()
        );
        assert!(reject_nonempty_attachments(&serde_json::json!({"attachments": [{}]})).is_err());
        assert!(reject_nonempty_attachments(&serde_json::json!({"images": "x"})).is_err());
    }

    #[test]
    fn nonempty_attachments_rejected_recursively_with_path() {
        // Nested schedule shapes: target config, flat target
        // sibling, and inside an array element. The error
        // names the full path so the caller can find the
        // field that would otherwise be silently dropped.
        for (body, path) in [
            (
                serde_json::json!({"target": {"type": "new-agent", "config": {
                    "provider": "mock", "cwd": "/tmp", "images": [{"data": "x"}]
                }}}),
                "target.config.images",
            ),
            (
                serde_json::json!({"target": {"type": "agent", "agentId": "a1",
                    "attachments": [{}]}}),
                "target.attachments",
            ),
            (
                serde_json::json!({"providerOptions": {"images": [{}]}}),
                "providerOptions.images",
            ),
            (
                serde_json::json!({"items": [{"attachments": "x"}]}),
                "items[0].attachments",
            ),
        ] {
            let err = reject_nonempty_attachments_recursive(&body).unwrap_err();
            assert!(err.contains(path), "{body}: {err}");
        }
        // Absent/null/empty at any depth stays compatible, and
        // env/headers string maps keep arbitrary key names.
        assert!(reject_nonempty_attachments_recursive(&serde_json::json!({
            "target": {"type": "new-agent", "config": {
                "provider": "mock", "cwd": "/tmp", "images": [], "attachments": null,
                "mcpServers": {"docs": {"type": "stdio", "command": "x",
                    "env": {"images": "1", "attachments": "2"}}}
            }}
        }))
        .is_ok());
    }

    #[test]
    fn attachment_walk_is_iterative_on_deep_and_dense_bodies() {
        // Deep: 5,000 nested objects, empty images at the
        // bottom. The recursive walk recursed to body depth
        // and cloned the path per level.
        // Built by hand: json! would serialize the nested
        // value recursively.
        let mut deep = serde_json::json!({"images": []});
        for _ in 0..5_000 {
            let mut map = serde_json::Map::new();
            map.insert("level".to_string(), deep);
            deep = Value::Object(map);
        }
        assert!(reject_nonempty_attachments_recursive(&deep).is_ok());
        // Value drop is itself recursive; leak the fixture
        // instead of overflowing the test thread on drop.
        std::mem::forget(deep);

        // Dense: 100k sibling objects, none carrying a field.
        let dense = Value::Array(
            (0..100_000)
                .map(|i| serde_json::json!({"n": i, "images": []}))
                .collect(),
        );
        assert!(reject_nonempty_attachments_recursive(&dense).is_ok());

        // Error path on a deep body: materialized once,
        // truncated in the middle — head and the offending
        // tail field both survive, echo stays bounded.
        let mut deep_err = serde_json::json!({"images": [{"data": "x"}]});
        for _ in 0..200 {
            let mut map = serde_json::Map::new();
            map.insert("level".to_string(), deep_err);
            deep_err = Value::Object(map);
        }
        let err = reject_nonempty_attachments_recursive(&deep_err).unwrap_err();
        assert!(err.starts_with("'level.level.level"), "{err}");
        assert!(err.contains('…'), "{err}");
        assert!(err.contains("level.images' attachments"), "{err}");
        assert!(err.len() < 700, "error echo bounded: {} bytes", err.len());
        std::mem::forget(deep_err);

        // Precedence: an object's own bad field beats a bad
        // field nested in an earlier child, as before.
        let err = reject_nonempty_attachments_recursive(&serde_json::json!({
            "a": {"images": [{}]},
            "attachments": "x"
        }))
        .unwrap_err();
        assert!(err.contains("'attachments' must be an array"), "{err}");
    }

    fn timeline_text(text: String) -> AgentStreamEvent {
        AgentStreamEvent::Timeline {
            item: crate::timeline::TimelineItem::new(
                Some("t1".into()),
                crate::timeline::TimelineKind::AssistantMessage {
                    message_id: "m1".into(),
                    text,
                },
            ),
            provider: "mock".into(),
            turn_id: Some("t1".into()),
            timestamp: None,
            turn_metrics: None,
        }
    }

    #[test]
    fn production_event_channel_limits_are_pinned() {
        // The orchestrator budget-abort test runs at
        // test-scale limits through a seam; pin the
        // production values here so the seam can never
        // silently become the shipped behavior.
        assert_eq!(TURN_EVENT_CHANNEL_CAPACITY, 4096);
        assert_eq!(TURN_EVENT_QUEUED_BYTES_BUDGET, 64 * 1024 * 1024);
    }

    #[tokio::test]
    async fn event_sink_capacity_overflow_refuses_and_flags() {
        let (sink, mut rx) = agent_event_channel_with_limits(2, usize::MAX);
        sink.send(timeline_text("a".into())).unwrap();
        sink.send(timeline_text("b".into())).unwrap();
        assert!(!sink.overflowed());
        // Third queued event passes capacity: refused + flagged,
        // and later non-terminal sends stay refused.
        assert!(sink.send(timeline_text("c".into())).is_err());
        assert!(sink.overflowed());
        assert!(sink.send(timeline_text("d".into())).is_err());
        // Queued events still drain in order.
        assert!(rx.recv().await.is_some());
        assert!(rx.recv().await.is_some());
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn event_sink_byte_budget_overflow_and_drain_releases() {
        // Budget fits two 1 KiB-text events at retained size
        // (~2.4 KiB each with per-node charges), not three.
        let (sink, _rx) = agent_event_channel_with_limits(16, 5200);
        sink.send(timeline_text("x".repeat(1024))).unwrap();
        sink.send(timeline_text("x".repeat(1024))).unwrap();
        assert!(sink.send(timeline_text("x".repeat(1024))).is_err());
        assert!(sink.overflowed());

        // Without overflow, draining releases budget for more.
        let (sink, mut rx) = agent_event_channel_with_limits(16, 5200);
        sink.send(timeline_text("x".repeat(1024))).unwrap();
        sink.send(timeline_text("x".repeat(1024))).unwrap();
        assert!(rx.recv().await.is_some());
        sink.send(timeline_text("x".repeat(1024))).unwrap();
        assert!(!sink.overflowed());
    }

    #[test]
    fn retained_len_capped_charges_dense_value_per_node() {
        // Number-dense: two serialized bytes per element, a
        // full node slot retained per element.
        let dense = Value::Array(vec![Value::from(0); 10_000]);
        let serialized = serialized_len_capped(&dense, usize::MAX);
        let retained = retained_len_capped(&dense, usize::MAX);
        assert!(serialized < 21_000, "serialized {serialized}");
        assert!(retained >= 10_000 * 64, "retained {retained}");
        assert!(retained > serialized * 16, "{retained} vs {serialized}");
        // Object-dense: keys are owned strings, charged too.
        let object = Value::Object((0..1_000).map(|i| (format!("k{i}"), Value::Null)).collect());
        assert!(retained_len_capped(&object, usize::MAX) >= 1_000 * 128);
        // Empty containers still charge their container, so
        // thousands of `[]` cannot pass as free.
        let empties = Value::Array(vec![Value::Array(vec![]); 1_000]);
        assert!(retained_len_capped(&empties, usize::MAX) >= 1_000 * 128);
        // String-heavy charges track content, not node count.
        let text = Value::String("x".repeat(10_000));
        let retained = retained_len_capped(&text, usize::MAX);
        assert!((10_000..10_200).contains(&retained), "retained {retained}");
        // Over cap: the `cap + 1` sentinel, traversal aborted.
        assert_eq!(retained_len_capped(&dense, 1_000), 1_001);
        // Typed containers charge per element as well.
        let metrics: Vec<AgentMetric> = (0..100)
            .map(|_| AgentMetric {
                label: "l".into(),
                value: "v".into(),
                tooltip: None,
            })
            .collect();
        assert!(retained_len_capped(&metrics, usize::MAX) >= 100 * 256);
    }

    #[tokio::test]
    async fn event_sink_dense_value_charges_retained_not_serialized() {
        // Serialized this event is ~20 KiB and would fit a
        // 64 KiB budget three times over; retained it is
        // ~640 KiB of node slots and must overflow at once.
        let dense = AgentStreamEvent::ProviderSubagent {
            provider: "mock".into(),
            event: Value::Array(vec![Value::from(0); 10_000]),
        };
        assert!(serialized_len_capped(&dense, usize::MAX) < 64 * 1024);
        let (sink, _rx) = agent_event_channel_with_limits(16, 64 * 1024);
        assert!(sink.send(dense).is_err());
        assert!(sink.overflowed());
    }

    #[test]
    fn bound_permission_request_drops_oversize_payloads() {
        let mut request = AgentPermissionRequest {
            id: "p1".into(),
            provider: "mock".into(),
            name: "bash".into(),
            kind: "tool".into(),
            title: None,
            description: None,
            input: Some(HashMap::from([(
                "command".to_string(),
                Value::String("x".repeat(MAX_PERMISSION_PAYLOAD_BYTES)),
            )])),
            detail: Some(ToolCallDetail {
                kind: "bash".into(),
                name: "bash".into(),
                title: None,
                input: Some(Value::String("y".repeat(MAX_PERMISSION_PAYLOAD_BYTES))),
                output: None,
                status: None,
            }),
        };
        bound_permission_request(&mut request);
        assert!(request.input.is_none(), "oversize input dropped");
        assert!(request.detail.is_none(), "oversize detail dropped");
        // Within the bound both payloads survive untouched.
        request.input = Some(HashMap::from([(
            "command".to_string(),
            Value::String("ls".into()),
        )]));
        request.detail = Some(ToolCallDetail {
            kind: "bash".into(),
            name: "bash".into(),
            title: None,
            input: Some(Value::String("ls".into())),
            output: None,
            status: None,
        });
        bound_permission_request(&mut request);
        assert!(request.input.is_some());
        assert!(request.detail.is_some());
    }

    #[test]
    fn provider_id_cap_bounds_persistence_handles() {
        let at_cap = "x".repeat(MAX_PROVIDER_ID_BYTES);
        let over = "x".repeat(MAX_PROVIDER_ID_BYTES + 1);
        assert!(provider_id_within_cap(&at_cap));
        assert!(!provider_id_within_cap(&over));
        let handle = |session_id: String, native_handle: Option<String>| {
            Some(PersistenceHandle {
                provider: "mock".into(),
                session_id,
                native_handle,
                metadata: None,
            })
        };
        assert!(bounded_persistence_handle(handle(at_cap.clone(), None)).is_some());
        assert!(bounded_persistence_handle(handle(over.clone(), None)).is_none());
        assert!(bounded_persistence_handle(handle("s1".into(), Some(over))).is_none());
        assert!(bounded_persistence_handle(handle("s1".into(), Some(at_cap))).is_some());
        assert!(bounded_persistence_handle(None).is_none());
    }

    #[tokio::test]
    async fn event_sink_terminal_bypasses_byte_budget() {
        let (sink, mut rx) = agent_event_channel_with_limits(16, 5200);
        sink.send(timeline_text("x".repeat(1024))).unwrap();
        sink.send(timeline_text("x".repeat(1024))).unwrap();
        // A terminal event past the byte budget still lands: the
        // turn's completion is not lost to accounting.
        sink.send(AgentStreamEvent::TurnCompleted {
            provider: "mock".into(),
            usage: None,
            turn_id: Some("t1".into()),
            metrics: None,
        })
        .unwrap();
        assert!(!sink.overflowed());
        let mut saw_terminal = false;
        while let Ok(event) = rx.try_recv() {
            saw_terminal |= event.is_terminal();
        }
        assert!(saw_terminal);
    }
    #[test]
    fn final_text_accumulation_is_bounded_with_marker() {
        let mut text = String::new();
        push_bounded_final_text(&mut text, &"a".repeat(MAX_FINAL_TEXT_BYTES));
        assert_eq!(text.len(), MAX_FINAL_TEXT_BYTES);
        assert!(!text.ends_with(FINAL_TEXT_TRUNCATION_MARKER));
        push_bounded_final_text(&mut text, "more");
        assert!(text.len() <= MAX_FINAL_TEXT_BYTES);
        assert!(text.ends_with(FINAL_TEXT_TRUNCATION_MARKER));
        let capped = text.clone();
        push_bounded_final_text(&mut text, &"b".repeat(1000));
        assert_eq!(text, capped, "later chunks dropped once truncated");
        // Multibyte boundary: never split a char.
        let whole = bounded_final_text("é".repeat(MAX_FINAL_TEXT_BYTES));
        assert!(whole.len() <= MAX_FINAL_TEXT_BYTES);
        assert!(whole.ends_with(FINAL_TEXT_TRUNCATION_MARKER));
        assert_eq!(bounded_final_text("short".into()), "short");
    }
}
