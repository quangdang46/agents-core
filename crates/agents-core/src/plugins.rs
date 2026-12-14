//! Plugin system — server half: manifest validation and the plugin
//! process RPC boundary.
//!
//! Port of `packages/server/src/server/plugins/manifest.ts`
//! (`paseo-plugin.json`, `readPluginManifest`) and
//! `plugin-process-protocol.ts` (`PluginProcessRequest` /
//! `PluginProcessMessage`, the discriminated unions the daemon and a
//! plugin child process exchange).
//!
//! The any-language process runtime lives in `crates/agents-plugins`
//! (issue #2, decision B): a plugin is any executable speaking
//! newline-delimited JSON-RPC 2.0 over stdio. The old TypeScript plugin
//! API is deliberately not compatible. This module keeps manifest
//! validation plus the legacy boundary types for reference.
//!
//! Validation mirrors the TS zod schemas exactly, including the strict
//! shapes (unknown keys rejected where TS uses `.strict()`) and the
//! asset-path rule from `manifest.ts`.

use agents_js::js_text::js_trim;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Manifest file name inside a plugin package directory.
pub const MANIFEST_FILENAME: &str = "agents-plugin.json";
/// Legacy manifest name, still accepted (new name wins).
pub const LEGACY_MANIFEST_FILENAME: &str = "paseo-plugin.json";

/// Resolve a plugin dir's manifest path, new name first.
pub fn manifest_path(directory: &std::path::Path) -> std::path::PathBuf {
    let new = directory.join(MANIFEST_FILENAME);
    if new.is_file() {
        new
    } else {
        directory.join(LEGACY_MANIFEST_FILENAME)
    }
}

/// A plugin id: lowercase, starts with a letter, letters/digits/dashes.
/// TS `PluginIdSchema` (`packages/protocol/src/plugin-config.ts`).
pub fn is_valid_plugin_id(id: &str) -> bool {
    let mut chars = id.chars();
    match chars.next() {
        Some(c) if c.is_ascii_lowercase() => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

/// A manifest asset path: relative, forward slashes, stays inside the
/// plugin package. TS `PluginAssetPathSchema` in `manifest.ts`.
pub fn is_valid_asset_path(value: &str) -> bool {
    if value.is_empty() || value != js_trim(value) {
        return false;
    }
    if value.starts_with('/') {
        return false;
    }
    if value
        .chars()
        .any(|c| c == '\\' || c == ':' || c == '?' || c == '#' || c.is_control())
    {
        return false;
    }
    if value.ends_with('/') {
        return false;
    }
    let segments: Vec<&str> = value.split('/').collect();
    if segments.contains(&"..") {
        return false;
    }
    if segments.last() == Some(&".") {
        return false;
    }
    true
}

fn is_https_url(value: &str) -> bool {
    let Some(rest) = value.strip_prefix("https://") else {
        return false;
    };
    !rest.is_empty()
        && !rest.contains(|c: char| c.is_whitespace() || c.is_control())
        && !rest.starts_with('/')
}

/// Compatibility requirements a plugin declares.
/// TS `PluginRequirementsSchema` (`packages/protocol/src/plugin-config.ts`),
/// strict: unknown keys are rejected.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PluginRequirements {
    // Wire key stays `paseo` until the alias unit; internal name only.
    #[serde(
        default,
        rename = "agents-core",
        alias = "paseo",
        skip_serializing_if = "Option::is_none"
    )]
    pub agents: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app: Option<String>,
}

/// A plugin manifest (`paseo-plugin.json`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginManifest {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub icon: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requirements: Option<PluginRequirements>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build: Option<Vec<Vec<String>>>,
    /// Any-language runtime command argv, spawned directly (no shell).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<Vec<String>>,
    /// Daemon permissions this plugin requests; granted permissions are
    /// the intersection with the operator's config entry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permissions: Option<Vec<String>>,
    /// Extra environment for the plugin process. Secret-bearing keys are
    /// rejected by validation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env: Option<std::collections::BTreeMap<String, String>>,
}

/// Daemon permission names a plugin may request (docs/permissions.md).
/// Single source of truth is the contract-tested kernel list.
pub fn known_plugin_permissions() -> Vec<String> {
    agents_host::session_authorization::daemon_permissions()
}

fn trimmed_non_empty(value: &Value) -> Option<String> {
    let text = value.as_str()?;
    let trimmed = js_trim(text);
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

/// Validate a parsed manifest value against the TS zod rules and return the
/// normalized manifest (trimmed strings, as zod's `.trim()` produces).
/// Unknown top-level keys are ignored (the TS schema is not strict there);
/// unknown `requirements` keys are rejected (that schema IS strict).
pub fn validate_plugin_manifest(value: &Value) -> Result<PluginManifest, String> {
    let obj = value
        .as_object()
        .ok_or_else(|| "plugin manifest must be a JSON object".to_string())?;

    let id = obj
        .get("id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "plugin manifest: missing string field 'id'".to_string())?;
    if !is_valid_plugin_id(id) {
        return Err(format!("plugin manifest: invalid plugin id '{id}'"));
    }
    let mut manifest = PluginManifest {
        id: id.to_string(),
        name: None,
        description: None,
        icon: None,
        media: None,
        requirements: None,
        build: None,
        command: None,
        permissions: None,
        env: None,
    };

    for field in ["name", "description"] {
        if let Some(raw) = obj.get(field) {
            let trimmed = trimmed_non_empty(raw).ok_or_else(|| {
                format!("plugin manifest: field '{field}' must be a non-empty string")
            })?;
            if field == "name" {
                manifest.name = Some(trimmed);
            } else {
                manifest.description = Some(trimmed);
            }
        }
    }

    if let Some(icon) = obj.get("icon") {
        let icon = icon
            .as_str()
            .ok_or_else(|| "plugin manifest: field 'icon' must be a string".to_string())?;
        if !is_valid_asset_path(icon) || !icon.to_ascii_lowercase().ends_with(".png") {
            return Err(format!(
                "plugin manifest: field 'icon' must be a relative path to a PNG, got '{icon}'"
            ));
        }
        manifest.icon = Some(icon.to_string());
    }

    if let Some(media) = obj.get("media") {
        let items = media
            .as_array()
            .ok_or_else(|| "plugin manifest: field 'media' must be an array".to_string())?;
        let mut out = Vec::new();
        for item in items {
            let text = item
                .as_str()
                .ok_or_else(|| "plugin manifest: media entries must be strings".to_string())?;
            if !is_valid_asset_path(text) && !is_https_url(text) {
                return Err(format!(
                    "plugin manifest: media entry '{text}' is neither a relative asset path nor an https URL"
                ));
            }
            out.push(text.to_string());
        }
        manifest.media = Some(out);
    }

    if let Some(reqs) = obj.get("requirements") {
        let parsed: PluginRequirements = serde_json::from_value(reqs.clone())
            .map_err(|e| format!("plugin manifest: invalid 'requirements': {e}"))?;
        manifest.requirements = Some(parsed);
    }

    if let Some(build) = obj.get("build") {
        let commands = build
            .as_array()
            .ok_or_else(|| "plugin manifest: field 'build' must be an array".to_string())?;
        if commands.is_empty() {
            return Err(
                "plugin manifest: field 'build' must list at least one command".to_string(),
            );
        }
        let mut out = Vec::new();
        for command in commands {
            let args = command.as_array().ok_or_else(|| {
                "plugin manifest: build commands must be arrays of strings".to_string()
            })?;
            if args.is_empty() {
                return Err("plugin manifest: build commands must not be empty".to_string());
            }
            let mut argv = Vec::new();
            for arg in args {
                let text = arg.as_str().ok_or_else(|| {
                    "plugin manifest: build arguments must be strings".to_string()
                })?;
                if js_trim(text).is_empty() {
                    return Err("plugin manifest: build arguments must not be blank".to_string());
                }
                argv.push(text.to_string());
            }
            out.push(argv);
        }
        manifest.build = Some(out);
    }

    if let Some(command) = obj.get("command") {
        let argv = command
            .as_array()
            .ok_or_else(|| "plugin manifest: 'command' must be an array of strings".to_string())?;
        if argv.is_empty() {
            return Err("plugin manifest: 'command' must not be empty".to_string());
        }
        let mut parsed = Vec::new();
        for part in argv {
            let text = part
                .as_str()
                .filter(|t| !js_trim(t).is_empty())
                .ok_or_else(|| {
                    "plugin manifest: 'command' entries must be non-blank strings".to_string()
                })?;
            parsed.push(text.to_string());
        }
        manifest.command = Some(parsed);
    }
    if let Some(permissions) = obj.get("permissions") {
        let list = permissions.as_array().ok_or_else(|| {
            "plugin manifest: 'permissions' must be an array of strings".to_string()
        })?;
        let mut parsed = Vec::new();
        for part in list {
            let text = part.as_str().ok_or_else(|| {
                "plugin manifest: 'permissions' entries must be strings".to_string()
            })?;
            if !agents_host::session_authorization::is_daemon_permission(text) {
                return Err(format!("plugin manifest: unknown permission '{text}'"));
            }
            if !parsed.contains(&text.to_string()) {
                parsed.push(text.to_string());
            }
        }
        manifest.permissions = Some(parsed);
    }
    if let Some(env) = obj.get("env") {
        let map = env
            .as_object()
            .ok_or_else(|| "plugin manifest: 'env' must be an object of strings".to_string())?;
        let mut parsed = std::collections::BTreeMap::new();
        for (key, value) in map {
            let upper = key.to_ascii_uppercase();
            if ["PASSWORD", "TOKEN", "SECRET", "CREDENTIAL"]
                .iter()
                .any(|needle| upper.contains(needle))
            {
                return Err(format!(
                    "plugin manifest: env key '{key}' looks secret-bearing and is not allowed"
                ));
            }
            let text = value
                .as_str()
                .ok_or_else(|| "plugin manifest: 'env' values must be strings".to_string())?;
            parsed.insert(key.clone(), text.to_string());
        }
        manifest.env = Some(parsed);
    }
    Ok(manifest)
}

/// Parse manifest JSON text and validate it.
pub fn parse_plugin_manifest(raw: &str) -> Result<PluginManifest, String> {
    let value: Value =
        serde_json::from_str(raw).map_err(|e| format!("plugin manifest: invalid JSON: {e}"))?;
    validate_plugin_manifest(&value)
}

/// The agent a plugin tool call runs against (TS `PluginHookAgent`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginHookAgent {
    pub id: String,
    pub workspace_id: Option<String>,
    pub parent_agent_id: Option<String>,
    pub provider: String,
    pub cwd: String,
    pub title: Option<String>,
    pub background: bool,
    #[serde(default)]
    pub metadata: Value,
}

/// A tunnel target (TS `TunnelTargetSchema`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TunnelTarget {
    pub id: String,
    pub host: String,
    pub port: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slug: Option<String>,
}

/// A tunnel lifecycle event (TS `TunnelEventSchema`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum TunnelEvent {
    Connecting {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
    Ready {
        url: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        stability: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
    Reconnecting {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    Error {
        message: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        recoverable: Option<bool>,
    },
    Closed {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
}

/// Result of a plugin notification send (TS `PluginNotificationSendResult`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum PluginNotificationSendResult {
    Sent { notification_id: String },
    Deduplicated,
    RateLimited,
}

/// Provider metadata a plugin advertises in its `ready` message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PluginProviderMetadata {
    pub id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub icon_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub docs_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requires_configuration: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catalog_refresh: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub has_catalog_cache_key: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub has_status: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub installation: Option<PluginProviderInstallationMetadata>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub launch_wrap: Option<bool>,
}

/// Installation metadata inside [`PluginProviderMetadata`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PluginProviderInstallationMetadata {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub install_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub update_url: Option<String>,
    pub has_inspect: bool,
    pub has_check_for_updates: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub has_update: Option<bool>,
}

/// Usage-source metadata a plugin advertises in its `ready` message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PluginUsageSourceMetadata {
    pub id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub providers: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub icon: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh: Option<String>,
}

/// Worktree-manager capabilities a plugin advertises.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PluginWorktreeManagerCapabilities {
    pub has_remove: bool,
    pub has_restore: bool,
}

/// Tunnel-provider metadata a plugin advertises.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PluginTunnelProviderMetadata {
    pub id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub docs_url: Option<String>,
}

/// Daemon → plugin process request (TS `PluginProcessRequest`).
///
/// Complex nested payloads (`request`, `input`, provider launch shapes)
/// stay `serde_json::Value` here: their schemas live in
/// `@agentcore/plugin/server/provider` and are ported with the daemon half.
/// The discriminated `type` tag and every string/id field are typed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum PluginProcessRequest {
    #[serde(rename = "tool.call")]
    ToolCall {
        #[serde(rename = "requestId")]
        request_id: String,
        agent: PluginHookAgent,
        name: String,
        #[serde(default)]
        input: Value,
    },
    #[serde(rename = "tool.cancel")]
    ToolCancel {
        #[serde(rename = "requestId")]
        request_id: String,
    },
    #[serde(rename = "tools.detach")]
    ToolsDetach {
        #[serde(rename = "agentId")]
        agent_id: String,
    },
    #[serde(rename = "provider.status")]
    ProviderStatus {
        #[serde(rename = "requestId")]
        request_id: String,
        #[serde(rename = "providerId")]
        provider_id: String,
        #[serde(default)]
        request: Value,
    },
    #[serde(rename = "provider.installation.inspect")]
    ProviderInstallationInspect {
        #[serde(rename = "requestId")]
        request_id: String,
        #[serde(rename = "providerId")]
        provider_id: String,
        #[serde(default)]
        request: Value,
    },
    #[serde(rename = "provider.installation.update")]
    ProviderInstallationUpdate {
        #[serde(rename = "requestId")]
        request_id: String,
        #[serde(rename = "providerId")]
        provider_id: String,
        #[serde(default)]
        request: Value,
    },
    #[serde(rename = "provider.installation.check_updates")]
    ProviderInstallationCheckUpdates {
        #[serde(rename = "requestId")]
        request_id: String,
        #[serde(rename = "providerId")]
        provider_id: String,
        #[serde(default)]
        request: Value,
    },
    #[serde(rename = "provider.installation.cancel")]
    ProviderInstallationCancel {
        #[serde(rename = "requestId")]
        request_id: String,
    },
    #[serde(rename = "initialize")]
    Initialize {
        #[serde(rename = "pluginId")]
        plugin_id: String,
        bundle: String,
        #[serde(rename = "appVersion")]
        app_version: String,
        #[serde(rename = "pluginDirectory")]
        plugin_directory: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[serde(rename = "settingsDirectory")]
        settings_directory: Option<String>,
    },
    #[serde(rename = "provider.catalog_key")]
    ProviderCatalogKey {
        #[serde(rename = "requestId")]
        request_id: String,
        #[serde(rename = "providerId")]
        provider_id: String,
        #[serde(default)]
        options: Value,
    },
    #[serde(rename = "hook")]
    Hook {
        #[serde(rename = "requestId")]
        request_id: String,
        name: String,
        #[serde(default)]
        input: Value,
    },
    #[serde(rename = "hook.cancel")]
    HookCancel {
        #[serde(rename = "requestId")]
        request_id: String,
    },
    #[serde(rename = "worktree.create")]
    WorktreeCreate {
        #[serde(rename = "requestId")]
        request_id: String,
        #[serde(default)]
        request: Value,
    },
    #[serde(rename = "worktree.remove")]
    WorktreeRemove {
        #[serde(rename = "requestId")]
        request_id: String,
        #[serde(default)]
        request: Value,
    },
    #[serde(rename = "worktree.restore")]
    WorktreeRestore {
        #[serde(rename = "requestId")]
        request_id: String,
        #[serde(default)]
        request: Value,
    },
    #[serde(rename = "worktree.cancel")]
    WorktreeCancel {
        #[serde(rename = "requestId")]
        request_id: String,
    },
    #[serde(rename = "tunnel.status")]
    TunnelStatus {
        #[serde(rename = "requestId")]
        request_id: String,
        #[serde(rename = "providerId")]
        provider_id: String,
    },
    #[serde(rename = "tunnel.status.cancel")]
    TunnelStatusCancel {
        #[serde(rename = "requestId")]
        request_id: String,
    },
    #[serde(rename = "tunnel.open")]
    TunnelOpen {
        #[serde(rename = "exposureId")]
        exposure_id: String,
        #[serde(rename = "providerId")]
        provider_id: String,
        target: TunnelTarget,
    },
    #[serde(rename = "tunnel.close")]
    TunnelClose {
        #[serde(rename = "exposureId")]
        exposure_id: String,
    },
    #[serde(rename = "usage.fetch")]
    UsageFetch {
        #[serde(rename = "requestId")]
        request_id: String,
        #[serde(rename = "sourceId")]
        source_id: String,
        #[serde(default)]
        input: Value,
    },
    #[serde(rename = "usage.discover")]
    UsageDiscover {
        #[serde(rename = "requestId")]
        request_id: String,
        #[serde(rename = "sourceId")]
        source_id: String,
        #[serde(default)]
        scope: Value,
    },
    #[serde(rename = "invoke")]
    Invoke {
        #[serde(rename = "requestId")]
        request_id: String,
        method: String,
        #[serde(default)]
        input: Value,
    },
    #[serde(rename = "subscribe")]
    Subscribe {
        #[serde(rename = "requestId")]
        request_id: String,
        #[serde(rename = "subscriptionId")]
        subscription_id: String,
        method: String,
        #[serde(default)]
        input: Value,
    },
    #[serde(rename = "unsubscribe")]
    Unsubscribe {
        #[serde(rename = "subscriptionId")]
        subscription_id: String,
    },
    #[serde(rename = "provider.connect")]
    ProviderConnect {
        #[serde(rename = "providerId")]
        provider_id: String,
        #[serde(rename = "connectionId")]
        connection_id: String,
        #[serde(default)]
        request: Value,
    },
    #[serde(rename = "provider.send")]
    ProviderSend {
        #[serde(rename = "connectionId")]
        connection_id: String,
        #[serde(rename = "acceptanceId")]
        acceptance_id: String,
        #[serde(default)]
        input: Value,
    },
    #[serde(rename = "provider.close")]
    ProviderClose {
        #[serde(rename = "connectionId")]
        connection_id: String,
    },
    #[serde(rename = "notification.result")]
    NotificationResult {
        #[serde(rename = "requestId")]
        request_id: String,
        result: PluginNotificationSendResult,
    },
    #[serde(rename = "notification.error")]
    NotificationError {
        #[serde(rename = "requestId")]
        request_id: String,
        error: String,
    },
    #[serde(rename = "shutdown")]
    Shutdown,
    #[serde(rename = "paseo_frame")]
    AgentsFrame {
        #[serde(default)]
        data: Value,
        #[serde(rename = "isBinary")]
        is_binary: bool,
    },
    #[serde(rename = "paseo_close")]
    AgentsClose,
}

/// Plugin process → daemon message (TS `PluginProcessMessage`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum PluginProcessMessage {
    #[serde(rename = "settings.changed")]
    SettingsChanged {
        #[serde(rename = "settingsId")]
        settings_id: String,
    },
    #[serde(rename = "hooks.changed")]
    HooksChanged { hooks: Vec<String> },
    #[serde(rename = "worktree_manager.changed")]
    WorktreeManagerChanged {
        #[serde(rename = "worktreeManager")]
        worktree_manager: Option<PluginWorktreeManagerCapabilities>,
    },
    #[serde(rename = "tunnel_providers.changed")]
    TunnelProvidersChanged {
        #[serde(rename = "tunnelProviders")]
        tunnel_providers: Vec<PluginTunnelProviderMetadata>,
    },
    #[serde(rename = "ready")]
    Ready {
        methods: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        subscriptions: Option<Vec<String>>,
        providers: Vec<PluginProviderMetadata>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[serde(rename = "usageSources")]
        usage_sources: Option<Vec<PluginUsageSourceMetadata>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        hooks: Option<Vec<String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[serde(rename = "worktreeManager")]
        worktree_manager: Option<Option<PluginWorktreeManagerCapabilities>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[serde(rename = "tunnelProviders")]
        tunnel_providers: Option<Vec<PluginTunnelProviderMetadata>>,
    },
    #[serde(rename = "tunnel.event")]
    TunnelEvent {
        #[serde(rename = "exposureId")]
        exposure_id: String,
        event: TunnelEvent,
    },
    #[serde(rename = "tunnel.closed")]
    TunnelClosed {
        #[serde(rename = "exposureId")]
        exposure_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
    #[serde(rename = "result")]
    Result {
        #[serde(rename = "requestId")]
        request_id: String,
        #[serde(default)]
        output: Value,
    },
    #[serde(rename = "error")]
    Error {
        #[serde(rename = "requestId")]
        request_id: String,
        error: String,
    },
    #[serde(rename = "provider.installation.report")]
    ProviderInstallationReport {
        #[serde(rename = "requestId")]
        request_id: String,
        #[serde(default)]
        report: Value,
    },
    #[serde(rename = "fatal")]
    Fatal { error: String },
    #[serde(rename = "subscription.event")]
    SubscriptionEvent {
        #[serde(rename = "subscriptionId")]
        subscription_id: String,
        #[serde(default)]
        event: Value,
    },
    #[serde(rename = "subscription.closed")]
    SubscriptionClosed {
        #[serde(rename = "subscriptionId")]
        subscription_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
    #[serde(rename = "provider.connected")]
    ProviderConnected {
        #[serde(rename = "connectionId")]
        connection_id: String,
        version: u32,
        capabilities: Vec<String>,
    },
    #[serde(rename = "provider.connect_failed")]
    ProviderConnectFailed {
        #[serde(rename = "connectionId")]
        connection_id: String,
        error: String,
    },
    #[serde(rename = "provider.accepted")]
    ProviderAccepted {
        #[serde(rename = "connectionId")]
        connection_id: String,
        #[serde(rename = "acceptanceId")]
        acceptance_id: String,
    },
    #[serde(rename = "provider.rejected")]
    ProviderRejected {
        #[serde(rename = "connectionId")]
        connection_id: String,
        #[serde(rename = "acceptanceId")]
        acceptance_id: String,
        error: String,
    },
    #[serde(rename = "provider.event")]
    ProviderEvent {
        #[serde(rename = "connectionId")]
        connection_id: String,
        #[serde(default)]
        event: Value,
    },
    #[serde(rename = "provider.closed")]
    ProviderClosed {
        #[serde(rename = "connectionId")]
        connection_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
    #[serde(rename = "notification.send")]
    NotificationSend {
        #[serde(rename = "requestId")]
        request_id: String,
        #[serde(default)]
        input: Value,
    },
    #[serde(rename = "paseo_frame")]
    AgentsFrame {
        #[serde(default)]
        data: Value,
        #[serde(rename = "isBinary")]
        is_binary: bool,
    },
    #[serde(rename = "paseo_close")]
    AgentsClose,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn manifest_accepts_minimal_and_full_forms() {
        let minimal = parse_plugin_manifest(r#"{"id":"muse-provider"}"#).unwrap();
        assert_eq!(minimal.id, "muse-provider");
        assert!(minimal.name.is_none());

        let full = parse_plugin_manifest(
            r#"{
              "id": "my-plugin",
              "name": "  My Plugin ",
              "description": "Does things",
              "icon": "assets/icon.png",
              "media": ["assets/shot.png", "https://example.com/shot.png"],
              "requirements": {"paseo": ">=0.18"},
              "build": [["npm", "run", "build"]]
            }"#,
        )
        .unwrap();
        assert_eq!(full.name.as_deref(), Some("My Plugin"));
        assert_eq!(full.icon.as_deref(), Some("assets/icon.png"));
        assert_eq!(full.build.unwrap(), vec![vec!["npm", "run", "build"]]);
    }

    #[test]
    fn manifest_rejects_bad_ids_paths_and_builds() {
        for raw in [
            r#"{"id":"My-Plugin"}"#,
            r#"{"id":"1abc"}"#,
            r#"{"id":""}"#,
            r#"{"id":"ok","name":"  "}"#,
            r#"{"id":"ok","icon":"/abs/icon.png"}"#,
            r#"{"id":"ok","icon":"assets/icon.jpg"}"#,
            r#"{"id":"ok","icon":"../escape.png"}"#,
            r#"{"id":"ok","media":["http://example.com/x.png"]}"#,
            r#"{"id":"ok","media":["assets/../escape.png"]}"#,
            r#"{"id":"ok","requirements":{"paseo":">=1","surprise":true}}"#,
            r#"{"id":"ok","build":[]}"#,
            r#"{"id":"ok","build":[[]]}"#,
            r#"{"id":"ok","build":[["npm"," "]]}"#,
        ] {
            assert!(parse_plugin_manifest(raw).is_err(), "should reject: {raw}");
        }
    }

    #[test]
    fn asset_path_rules() {
        assert!(is_valid_asset_path("assets/icon.png"));
        assert!(is_valid_asset_path("a/b/c.png"));
        assert!(!is_valid_asset_path("/abs.png"));
        assert!(!is_valid_asset_path("a\\b.png"));
        assert!(!is_valid_asset_path("a:b.png"));
        assert!(!is_valid_asset_path("a/../b.png"));
        assert!(!is_valid_asset_path("a/"));
        assert!(!is_valid_asset_path("a/."));
        assert!(!is_valid_asset_path(" a.png"));
        assert!(!is_valid_asset_path(""));
    }

    #[test]
    fn request_message_serde_round_trips() {
        let request = PluginProcessRequest::Initialize {
            plugin_id: "muse-provider".into(),
            bundle: "dist/index.js".into(),
            app_version: "0.18.0".into(),
            plugin_directory: "/plugins/muse-provider".into(),
            settings_directory: None,
        };
        let raw = serde_json::to_string(&request).unwrap();
        assert!(raw.contains(r#""type":"initialize""#));
        assert_eq!(
            serde_json::from_str::<PluginProcessRequest>(&raw).unwrap(),
            request
        );

        let message = PluginProcessMessage::Ready {
            methods: vec!["invoke".into()],
            subscriptions: None,
            providers: vec![PluginProviderMetadata {
                id: "muse".into(),
                label: "Muse Code".into(),
                description: None,
                icon_path: None,
                docs_url: None,
                requires_configuration: None,
                catalog_refresh: None,
                has_catalog_cache_key: None,
                has_status: Some(true),
                installation: None,
                command: Some(vec!["muse".into(), "serve".into()]),
                launch_wrap: None,
            }],
            usage_sources: None,
            hooks: None,
            worktree_manager: None,
            tunnel_providers: None,
        };
        let raw = serde_json::to_string(&message).unwrap();
        assert!(raw.contains(r#""type":"ready""#));
        assert_eq!(
            serde_json::from_str::<PluginProcessMessage>(&raw).unwrap(),
            message
        );

        let tunnel = PluginProcessMessage::TunnelEvent {
            exposure_id: "exp-1".into(),
            event: TunnelEvent::Ready {
                url: "https://example.trycloudflare.com".into(),
                stability: Some("ephemeral".into()),
                detail: None,
            },
        };
        let raw = serde_json::to_string(&tunnel).unwrap();
        assert!(raw.contains(r#""type":"ready""#));
        assert_eq!(
            serde_json::from_str::<PluginProcessMessage>(&raw).unwrap(),
            tunnel
        );
    }

    #[test]
    fn manifest_command_permissions_env_validation() {
        let ok = parse_plugin_manifest(
            r#"{"id":"echo","command":["python3","plugin.py"],"permissions":["workspace.read","workspace.read"],"env":{"MODE":"fast"}}"#,
        )
        .unwrap();
        assert_eq!(
            ok.command.as_deref(),
            Some(&["python3".to_string(), "plugin.py".to_string()][..])
        );
        assert_eq!(
            ok.permissions.as_deref(),
            Some(&["workspace.read".to_string()][..])
        );
        for raw in [
            r#"{"id":"echo","command":[]}"#,
            r#"{"id":"echo","command":[""]}"#,
            r#"{"id":"echo","command":"python3 plugin.py"}"#,
            r#"{"id":"echo","permissions":["root.all"]}"#,
            r#"{"id":"echo","env":{"API_TOKEN":"x"}}"#,
        ] {
            assert!(parse_plugin_manifest(raw).is_err(), "{raw}");
        }
    }

    #[test]
    fn manifest_trim_uses_js_semantics() {
        // zod `.trim()` is JS trim: U+FEFF is trimmed, U+0085 NEL is not
        // (Rust `str::trim` does the opposite on both).
        let ok =
            parse_plugin_manifest("{\"id\":\"echo\",\"name\":\"\u{feff} Echo \u{feff}\"}").unwrap();
        assert_eq!(ok.name.as_deref(), Some("Echo"));
        let ok = parse_plugin_manifest("{\"id\":\"echo\",\"name\":\"\u{85}Echo\u{85}\"}").unwrap();
        assert_eq!(ok.name.as_deref(), Some("\u{85}Echo\u{85}"));
        // A name of only NEL is non-blank in JS; only FEFF is blank.
        assert!(parse_plugin_manifest("{\"id\":\"echo\",\"name\":\"\u{85}\"}").is_ok());
        assert!(parse_plugin_manifest("{\"id\":\"echo\",\"name\":\"\u{feff}\"}").is_err());
    }

    #[test]
    fn unknown_request_type_is_rejected() {
        let raw = r#"{"type":"nope","requestId":"1"}"#;
        assert!(serde_json::from_str::<PluginProcessRequest>(raw).is_err());
        let _ = json!({});
    }
}
