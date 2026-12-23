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

/// Cap on a plugin id, in chars. The id names the settings file
/// and the git install directory, so it stays short.
pub const MAX_PLUGIN_ID_CHARS: usize = 64;
/// Cap on manifest `command` argv entries.
pub const MAX_MANIFEST_COMMAND_ARGS: usize = 64;
/// Cap on one manifest `command` argv entry, in bytes.
pub const MAX_MANIFEST_COMMAND_ARG_BYTES: usize = 4096;
/// Cap on manifest `env` entries.
pub const MAX_MANIFEST_ENV_ENTRIES: usize = 64;
/// Cap on one manifest `env` key, in chars.
pub const MAX_MANIFEST_ENV_KEY_CHARS: usize = 128;
/// Cap on one manifest `env` value, in bytes.
pub const MAX_MANIFEST_ENV_VALUE_BYTES: usize = 8 * 1024;
/// Cap on manifest `env` keys plus values together, in bytes.
pub const MAX_MANIFEST_ENV_TOTAL_BYTES: usize = 64 * 1024;
/// Cap on manifest `name`, in chars (displayed in listings).
pub const MAX_MANIFEST_NAME_CHARS: usize = 128;
/// Cap on manifest `description`, in chars.
pub const MAX_MANIFEST_DESCRIPTION_CHARS: usize = 1024;
/// Cap on manifest `media` entries.
pub const MAX_MANIFEST_MEDIA_ENTRIES: usize = 32;
/// Cap on one manifest `media` entry, in bytes.
pub const MAX_MANIFEST_MEDIA_ENTRY_BYTES: usize = 2048;
/// Cap on manifest `build` commands.
pub const MAX_MANIFEST_BUILD_COMMANDS: usize = 16;

/// A plugin id: lowercase, starts with a letter, letters/digits/dashes,
/// at most [`MAX_PLUGIN_ID_CHARS`] chars.
/// TS `PluginIdSchema` (`packages/protocol/src/plugin-config.ts`),
/// plus the length cap.
pub fn is_valid_plugin_id(id: &str) -> bool {
    if id.chars().count() > MAX_PLUGIN_ID_CHARS {
        return false;
    }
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
    /// Extra environment for the plugin process. Validation
    /// rejects secret-bearing keys, host-reserved prefixes,
    /// host-environment overrides, and loader/interpreter/git
    /// redirection keys, and caps the entry count and sizes
    /// (see `manifest_env_denial`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env: Option<std::collections::BTreeMap<String, String>>,
}

/// Daemon permission names a plugin may request (docs/permissions.md).
/// Single source of truth is the contract-tested kernel list.
pub fn known_plugin_permissions() -> Vec<String> {
    agents_host::session_authorization::daemon_permissions()
}

/// Manifest `env` keys that override the environment the host
/// deliberately gives the plugin process (the spawn allowlist in
/// `crates/agents-plugins`), or the identity it runs under. A
/// plugin that needs its own directories uses
/// `AGENTS_PLUGIN_DIRECTORY` and its settings, not a redirected
/// `HOME`/`TMPDIR`/`XDG_*` that every subprocess then inherits.
const MANIFEST_ENV_OVERRIDE_KEYS: &[&str] = &[
    "PATH",
    "HOME",
    "TMPDIR",
    "TMP",
    "TEMP",
    "USER",
    "LOGNAME",
    "SHELL",
    "PWD",
    "OLDPWD",
    "HOSTNAME",
    // Windows loader/identity equivalents.
    "SYSTEMROOT",
    "WINDIR",
    "COMSPEC",
    "PATHEXT",
];

/// Manifest `env` keys that redirect code loading, an interpreter,
/// a shell, TLS trust, network egress, a credential agent, a
/// helper program, or a tool's config for the plugin process or
/// anything it spawns. Loader prefixes (`LD_`, `DYLD_`), the
/// `GIT_` prefix, and `LUA_INIT_*` are matched separately;
/// interpreter keys are exact so benign runtime flags
/// (`PYTHONUNBUFFERED`, `NODE_ENV`, `RUST_LOG`) stay allowed.
const MANIFEST_ENV_INJECTION_KEYS: &[&str] = &[
    // Shell startup / word-splitting / xtrace.
    "ENV",
    "BASH_ENV",
    "ZDOTDIR",
    "SHELLOPTS",
    "BASHOPTS",
    "IFS",
    "PS4",
    "PROMPT_COMMAND",
    "CDPATH",
    "GLOBIGNORE",
    // Python.
    "PYTHONPATH",
    "PYTHONHOME",
    "PYTHONSTARTUP",
    "PYTHONBREAKPOINT",
    "PYTHONEXECUTABLE",
    "PYTHONUSERBASE",
    // Node.
    "NODE_OPTIONS",
    "NODE_PATH",
    "NODE_EXTRA_CA_CERTS",
    "NODE_TLS_REJECT_UNAUTHORIZED",
    // Ruby / Perl / PHP / Lua.
    "RUBYOPT",
    "RUBYLIB",
    "RUBYPATH",
    "GEM_HOME",
    "GEM_PATH",
    "BUNDLE_GEMFILE",
    "PERL5OPT",
    "PERL5LIB",
    "PERLLIB",
    "PERL5DB",
    "PHPRC",
    "PHP_INI_SCAN_DIR",
    "LUA_PATH",
    "LUA_CPATH",
    // `LUA_INIT_*` (versioned, e.g. `LUA_INIT_5_4`) is a prefix
    // match in `manifest_env_denial`.
    "LUA_INIT",
    // Java / Go / Rust toolchains.
    "JAVA_TOOL_OPTIONS",
    "JDK_JAVA_OPTIONS",
    "_JAVA_OPTIONS",
    "JAVA_HOME",
    "CLASSPATH",
    "GOFLAGS",
    "GOROOT",
    "RUSTFLAGS",
    "RUSTDOCFLAGS",
    "RUSTC_WRAPPER",
    "CARGO_HOME",
    "RUSTUP_HOME",
    // TLS trust-store redirection and key logging.
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "OPENSSL_CONF",
    "SSLKEYLOGFILE",
    "CURL_CA_BUNDLE",
    "REQUESTS_CA_BUNDLE",
    "OPENSSL_MODULES",
    // Engine/module loading and iconv converter modules execute
    // native code on TLS / charset conversion in subprocesses.
    "OPENSSL_ENGINES",
    "GCONV_PATH",
    "CURL_HOME",
    // Proxy egress redirection (lowercase spellings are covered
    // by the case-insensitive match). `NO_PROXY` alone only
    // widens a bypass list, but it belongs to the same knob.
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "FTP_PROXY",
    "NO_PROXY",
    // Credential-agent socket and tool config/home redirection:
    // a plugin must not point subprocesses at an attacker-chosen
    // SSH agent, container daemon, cluster, keyring, or AWS
    // config (which can carry credential-process commands).
    "SSH_AUTH_SOCK",
    "DOCKER_HOST",
    "KUBECONFIG",
    "GNUPGHOME",
    "AWS_CONFIG_FILE",
    // Helper programs other tools execute on the plugin's behalf.
    "BROWSER",
    "EDITOR",
    "LESSOPEN",
    // Forge CLIs a plugin may spawn (their tokens are secret
    // keys below; these redirect the CLI itself).
    "GH_HOST",
    "GH_CONFIG_DIR",
    "GH_ENTERPRISE_HOST",
    "GLAB_CONFIG_DIR",
    "GITLAB_HOST",
];

/// Secret-bearing `env` key tokens. Matching is per `_`-separated
/// token (trailing digits ignored, so `TOKEN2` counts), never a
/// substring: `MONKEY`, `TOKENIZER`, `SECRETARY`, `PASSPORT`, and
/// `AUTHOR_NAME` pass, while `API_KEY`, `DB_PASS`, and
/// `OAUTH2_CALLBACK` do not. Compound tokens cover the camelCase
/// spellings once uppercased (`apiKey` -> `APIKEY`); a token
/// ending in a secret word (`mySecret` -> `MYSECRET`) also counts.
const MANIFEST_ENV_SECRET_TOKENS: &[&str] = &[
    "PASSWORD",
    "PASSWD",
    "PASSPHRASE",
    "PASS",
    "TOKEN",
    "SECRET",
    "CREDENTIAL",
    "CREDENTIALS",
    "KEY",
    "APIKEY",
    "SECRETKEY",
    "ACCESSKEY",
    "PRIVATEKEY",
    "AUTH",
    "AUTHORIZATION",
    "OAUTH",
    "BEARER",
    "COOKIE",
    "JWT",
    "OTP",
    "TOTP",
    "PRIVATE",
];

fn manifest_env_key_is_secret(upper: &str) -> bool {
    // The daemon's own secret/provider keys stay denied even if a
    // future entry there matches no token below.
    if crate::SECRET_ENV_KEYS.contains(&upper) || crate::PROVIDER_API_KEY_ENV_KEYS.contains(&upper)
    {
        return true;
    }
    upper.split('_').any(|raw| {
        let token = raw.trim_end_matches(|c: char| c.is_ascii_digit());
        MANIFEST_ENV_SECRET_TOKENS.contains(&token)
            || [
                "SECRET",
                "TOKEN",
                "PASSWORD",
                "PASSPHRASE",
                "CREDENTIAL",
                "CREDENTIALS",
                "APIKEY",
                "AUTH",
            ]
            .iter()
            .any(|suffix| token.len() > suffix.len() && token.ends_with(suffix))
    })
}

/// Why a manifest `env` key is denied, or `None` if it is allowed.
/// `upper` is the key uppercased: the denylist is case-insensitive
/// even though env names are not, so `path` cannot slip past on a
/// case-insensitive platform or confuse a reader on Unix.
fn manifest_env_denial(upper: &str) -> Option<&'static str> {
    if upper.starts_with("AGENTS_") || upper.starts_with("PASEO_") {
        return Some("is reserved for the host (AGENTS_/PASEO_ prefix)");
    }
    if MANIFEST_ENV_OVERRIDE_KEYS.contains(&upper) || upper.starts_with("XDG_") {
        return Some("overrides the host-provided environment");
    }
    if upper.starts_with("LD_") || upper.starts_with("DYLD_") {
        return Some("can redirect code loading");
    }
    if upper.starts_with("GIT_") {
        return Some("can redirect git");
    }
    if MANIFEST_ENV_INJECTION_KEYS.contains(&upper) || upper.starts_with("LUA_INIT_") {
        return Some(
            "can redirect an interpreter, a shell, TLS trust, a proxy, \
             a credential agent, a helper program, or a tool config",
        );
    }
    if manifest_env_key_is_secret(upper) {
        return Some("looks secret-bearing");
    }
    None
}

/// A manifest `env` key: a POSIX env name,
/// `[A-Za-z_][A-Za-z0-9_]*`, at most
/// [`MAX_MANIFEST_ENV_KEY_CHARS`] chars.
fn is_valid_manifest_env_key(key: &str) -> bool {
    if key.chars().count() > MAX_MANIFEST_ENV_KEY_CHARS {
        return false;
    }
    let mut chars = key.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphabetic() || c == '_' => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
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
    if id.chars().count() > MAX_PLUGIN_ID_CHARS {
        return Err(format!(
            "plugin manifest: plugin id exceeds {MAX_PLUGIN_ID_CHARS} chars"
        ));
    }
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
            let cap = if field == "name" {
                MAX_MANIFEST_NAME_CHARS
            } else {
                MAX_MANIFEST_DESCRIPTION_CHARS
            };
            if trimmed.chars().count() > cap {
                return Err(format!(
                    "plugin manifest: field '{field}' exceeds {cap} chars"
                ));
            }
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
        if items.len() > MAX_MANIFEST_MEDIA_ENTRIES {
            return Err(format!(
                "plugin manifest: 'media' has {} entries, cap is {MAX_MANIFEST_MEDIA_ENTRIES}",
                items.len()
            ));
        }
        let mut out = Vec::new();
        for item in items {
            let text = item
                .as_str()
                .ok_or_else(|| "plugin manifest: media entries must be strings".to_string())?;
            if text.len() > MAX_MANIFEST_MEDIA_ENTRY_BYTES {
                return Err(format!(
                    "plugin manifest: media entry is {} bytes, cap is \
                     {MAX_MANIFEST_MEDIA_ENTRY_BYTES} bytes",
                    text.len()
                ));
            }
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
        if commands.len() > MAX_MANIFEST_BUILD_COMMANDS {
            return Err(format!(
                "plugin manifest: 'build' has {} commands, cap is \
                 {MAX_MANIFEST_BUILD_COMMANDS}",
                commands.len()
            ));
        }
        let mut out = Vec::new();
        for command in commands {
            let args = command.as_array().ok_or_else(|| {
                "plugin manifest: build commands must be arrays of strings".to_string()
            })?;
            if args.is_empty() {
                return Err("plugin manifest: build commands must not be empty".to_string());
            }
            if args.len() > MAX_MANIFEST_COMMAND_ARGS {
                return Err(format!(
                    "plugin manifest: build command has {} entries, cap is \
                     {MAX_MANIFEST_COMMAND_ARGS}",
                    args.len()
                ));
            }
            let mut argv = Vec::new();
            for arg in args {
                let text = arg.as_str().ok_or_else(|| {
                    "plugin manifest: build arguments must be strings".to_string()
                })?;
                if js_trim(text).is_empty() {
                    return Err("plugin manifest: build arguments must not be blank".to_string());
                }
                if text.len() > MAX_MANIFEST_COMMAND_ARG_BYTES {
                    return Err(format!(
                        "plugin manifest: build argument is {} bytes, cap is \
                         {MAX_MANIFEST_COMMAND_ARG_BYTES} bytes",
                        text.len()
                    ));
                }
                if text.contains('\0') {
                    return Err("plugin manifest: build arguments must not contain NUL".to_string());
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
        if argv.len() > MAX_MANIFEST_COMMAND_ARGS {
            return Err(format!(
                "plugin manifest: 'command' has {} entries, cap is {MAX_MANIFEST_COMMAND_ARGS}",
                argv.len()
            ));
        }
        let mut parsed = Vec::new();
        for part in argv {
            let text = part
                .as_str()
                .filter(|t| !js_trim(t).is_empty())
                .ok_or_else(|| {
                    "plugin manifest: 'command' entries must be non-blank strings".to_string()
                })?;
            if text.len() > MAX_MANIFEST_COMMAND_ARG_BYTES {
                return Err(format!(
                    "plugin manifest: 'command' entry is {} bytes, cap is \
                     {MAX_MANIFEST_COMMAND_ARG_BYTES} bytes",
                    text.len()
                ));
            }
            if text.contains('\0') {
                return Err("plugin manifest: 'command' entries must not contain NUL".to_string());
            }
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
        if map.len() > MAX_MANIFEST_ENV_ENTRIES {
            return Err(format!(
                "plugin manifest: 'env' has {} entries, cap is {MAX_MANIFEST_ENV_ENTRIES}",
                map.len()
            ));
        }
        let mut parsed = std::collections::BTreeMap::new();
        let mut seen_upper = std::collections::HashSet::new();
        let mut total_bytes = 0usize;
        for (key, value) in map {
            if !is_valid_manifest_env_key(key) {
                return Err(format!(
                    "plugin manifest: env key '{key}' must match [A-Za-z_][A-Za-z0-9_]* \
                     and be at most {MAX_MANIFEST_ENV_KEY_CHARS} chars"
                ));
            }
            let upper = key.to_ascii_uppercase();
            if !seen_upper.insert(upper.clone()) {
                return Err(format!(
                    "plugin manifest: env key '{key}' duplicates another key \
                     case-insensitively"
                ));
            }
            if let Some(reason) = manifest_env_denial(&upper) {
                return Err(format!(
                    "plugin manifest: env key '{key}' {reason} and is not allowed"
                ));
            }
            let text = value
                .as_str()
                .ok_or_else(|| "plugin manifest: 'env' values must be strings".to_string())?;
            if text.len() > MAX_MANIFEST_ENV_VALUE_BYTES {
                return Err(format!(
                    "plugin manifest: env value for '{key}' is {} bytes, cap is \
                     {MAX_MANIFEST_ENV_VALUE_BYTES} bytes",
                    text.len()
                ));
            }
            if text.contains('\0') {
                return Err(format!(
                    "plugin manifest: env value for '{key}' must not contain NUL"
                ));
            }
            total_bytes += key.len() + text.len();
            if total_bytes > MAX_MANIFEST_ENV_TOTAL_BYTES {
                return Err(format!(
                    "plugin manifest: 'env' keys and values total over \
                     {MAX_MANIFEST_ENV_TOTAL_BYTES} bytes"
                ));
            }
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

    fn manifest_with_env(entries: &[(&str, &str)]) -> Result<PluginManifest, String> {
        let env: serde_json::Map<String, Value> = entries
            .iter()
            .map(|(k, v)| (k.to_string(), json!(v)))
            .collect();
        validate_plugin_manifest(&json!({"id": "echo", "env": env}))
    }

    #[test]
    fn manifest_env_denylist_matrix() {
        // Allowed: secret words as substrings of a longer token
        // are not secret-bearing (token-based matching), benign
        // runtime flags stay, lowercase names are valid env names.
        for key in [
            "MONKEY",
            "MONKEY2",
            "TURKEY",
            "KEYBOARD_LAYOUT",
            "TOKENIZER",
            "SECRETARY",
            "PASSPORT",
            "AUTHOR_NAME",
            "PASSWORDLESS_MODE",
            "MY_PLUGIN_MODE",
            "PLUGIN_MODE",
            "PYTHONUNBUFFERED",
            "PYTHONDONTWRITEBYTECODE",
            "NODE_ENV",
            "RUST_LOG",
            "RUST_BACKTRACE",
            "LANG",
            "LC_ALL",
            "lower_case_mode",
            "_LEADING_UNDERSCORE",
            // Near misses of the exact/prefix denylist below.
            "LUA_INITX",
            "EDITORIAL_MODE",
            "BROWSER_MODE",
            "MY_PROXY_MODE",
        ] {
            assert!(
                manifest_with_env(&[(key, "x")]).is_ok(),
                "should allow env key {key}"
            );
        }
        // Empty values are allowed (flag off / unset semantics).
        assert!(manifest_with_env(&[("MODE", "")]).is_ok());

        // Denied: secret-bearing tokens, compounds, and suffixes.
        for key in [
            "API_KEY",
            "APIKEY",
            "apiKey",
            "MY_SECRET",
            "mySecret",
            "CLIENT_SECRET",
            "DB_PASS",
            "DB_PASSWORD",
            "PASSPHRASE",
            "ACCESS_TOKEN",
            "TOKEN",
            "TOKEN2",
            "AUTH_TOKEN",
            "OAUTH2_CALLBACK",
            "AUTHORIZATION",
            "CREDENTIALS_FILE",
            "PRIVATE_KEY",
            "ENCRYPTION_KEY",
            "KEY",
            "SESSION_COOKIE",
            "COOKIE",
            "BEARER",
            "JWT",
            "OTP_CODE",
            "ANTHROPIC_API_KEY",
            "OPENAI_API_KEY",
            "GH_TOKEN",
        ] {
            let err = manifest_with_env(&[(key, "x")]).unwrap_err();
            assert!(err.contains("not allowed"), "{key}: {err}");
        }

        // Denied: host-reserved prefixes, case-insensitively.
        for key in [
            "AGENTS_PLUGIN_ID",
            "AGENTS_PLUGIN_DIRECTORY",
            "AGENTS_CORE_HOME",
            "AGENTS_CORE_PASSWORD",
            "AGENTS_ANYTHING",
            "PASEO_HOME",
            "paseo_foo",
        ] {
            let err = manifest_with_env(&[(key, "x")]).unwrap_err();
            assert!(err.contains("reserved for the host"), "{key}: {err}");
        }

        // Denied: host-environment overrides.
        for key in [
            "PATH",
            "HOME",
            "TMPDIR",
            "TMP",
            "TEMP",
            "USER",
            "LOGNAME",
            "SHELL",
            "PWD",
            "XDG_CONFIG_HOME",
            "xdg_data_home",
            "path",
        ] {
            let err = manifest_with_env(&[(key, "x")]).unwrap_err();
            assert!(err.contains("overrides the host-provided"), "{key}: {err}");
        }

        // Denied: loader prefixes.
        for key in ["LD_PRELOAD", "LD_LIBRARY_PATH", "DYLD_INSERT_LIBRARIES"] {
            let err = manifest_with_env(&[(key, "x")]).unwrap_err();
            assert!(err.contains("code loading"), "{key}: {err}");
        }

        // Denied: git prefix and forge-CLI redirection.
        for key in [
            "GIT_DIR",
            "GIT_CONFIG_COUNT",
            "GIT_CONFIG_KEY_0",
            "GIT_SSH_COMMAND",
            "GIT_ASKPASS",
            "GIT_AUTHOR_NAME",
            "GH_HOST",
            "GH_CONFIG_DIR",
        ] {
            assert!(
                manifest_with_env(&[(key, "x")]).is_err(),
                "should deny env key {key}"
            );
        }

        // Denied: interpreter / shell / TLS-trust redirection.
        for key in [
            "NODE_OPTIONS",
            "NODE_PATH",
            "PYTHONPATH",
            "PYTHONSTARTUP",
            "RUBYOPT",
            "PERL5LIB",
            "JAVA_TOOL_OPTIONS",
            "_JAVA_OPTIONS",
            "CLASSPATH",
            "BASH_ENV",
            "ENV",
            "IFS",
            "PS4",
            "SSL_CERT_FILE",
            "NODE_TLS_REJECT_UNAUTHORIZED",
            "GOFLAGS",
            "RUSTFLAGS",
            "LUA_INIT",
            "LUA_INIT_5_4",
            "lua_init_5_4",
            "PHPRC",
            // Proxy egress, credential agent, tool config/home,
            // helper programs, native module loading.
            "HTTP_PROXY",
            "http_proxy",
            "HTTPS_PROXY",
            "ALL_PROXY",
            "FTP_PROXY",
            "NO_PROXY",
            "no_proxy",
            "SSH_AUTH_SOCK",
            "DOCKER_HOST",
            "KUBECONFIG",
            "GNUPGHOME",
            "AWS_CONFIG_FILE",
            "BROWSER",
            "EDITOR",
            "LESSOPEN",
            "OPENSSL_ENGINES",
            "GCONV_PATH",
        ] {
            assert!(
                manifest_with_env(&[(key, "x")]).is_err(),
                "should deny env key {key}"
            );
        }
    }

    #[test]
    fn manifest_display_media_build_caps() {
        let ok = |v: Value| validate_plugin_manifest(&v).is_ok();
        assert!(ok(
            json!({"id":"echo","name":"n".repeat(MAX_MANIFEST_NAME_CHARS)})
        ));
        assert!(!ok(
            json!({"id":"echo","name":"n".repeat(MAX_MANIFEST_NAME_CHARS+1)})
        ));
        assert!(ok(
            json!({"id":"echo","description":"d".repeat(MAX_MANIFEST_DESCRIPTION_CHARS)})
        ));
        assert!(!ok(
            json!({"id":"echo","description":"d".repeat(MAX_MANIFEST_DESCRIPTION_CHARS+1)})
        ));
        let media_at: Vec<String> = (0..MAX_MANIFEST_MEDIA_ENTRIES)
            .map(|i| format!("media/{i}.png"))
            .collect();
        assert!(ok(json!({"id":"echo","media":media_at})));
        let mut media_over = media_at.clone();
        media_over.push("media/extra.png".into());
        assert!(!ok(json!({"id":"echo","media":media_over})));
        assert!(!ok(
            json!({"id":"echo","media":["x".repeat(MAX_MANIFEST_MEDIA_ENTRY_BYTES+1)]})
        ));
        let build_at: Vec<Vec<String>> = (0..MAX_MANIFEST_BUILD_COMMANDS)
            .map(|_| vec!["make".to_string()])
            .collect();
        assert!(ok(json!({"id":"echo","build":build_at})));
        let mut build_over = build_at.clone();
        build_over.push(vec!["make".to_string()]);
        assert!(!ok(json!({"id":"echo","build":build_over})));
        assert!(!ok(
            json!({"id":"echo","build":[vec!["x".to_string(); MAX_MANIFEST_COMMAND_ARGS+1]]})
        ));
        assert!(!ok(
            json!({"id":"echo","build":[["make", "x".repeat(MAX_MANIFEST_COMMAND_ARG_BYTES+1)]]})
        ));
    }

    #[test]
    fn manifest_env_key_syntax_and_caps() {
        for key in ["", "1ABC", "A-B", "A B", "A=B", "A.B", "éclair", "A\0B"] {
            assert!(
                manifest_with_env(&[(key, "x")]).is_err(),
                "should reject env key {key:?}"
            );
        }
        // Case-insensitive duplicates are ambiguous; refuse them.
        assert!(manifest_with_env(&[("Mode", "a"), ("MODE", "b")]).is_err());
        // Non-string values.
        assert!(validate_plugin_manifest(&json!({"id": "echo", "env": {"MODE": 1}})).is_err());
        // NUL in a value can never reach execve.
        assert!(manifest_with_env(&[("MODE", "a\0b")]).is_err());

        // Entry-count cap, at and over.
        let at_cap: Vec<(String, String)> = (0..MAX_MANIFEST_ENV_ENTRIES)
            .map(|i| (format!("PLUGIN_VAR_{i}"), "x".to_string()))
            .collect();
        let refs: Vec<(&str, &str)> = at_cap
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        assert!(manifest_with_env(&refs).is_ok());
        let mut over = refs.clone();
        over.push(("PLUGIN_VAR_EXTRA", "x"));
        assert!(manifest_with_env(&over).is_err());

        // Key-length cap, at and over.
        assert!(manifest_with_env(&[(&"A".repeat(MAX_MANIFEST_ENV_KEY_CHARS), "x")]).is_ok());
        assert!(manifest_with_env(&[(&"A".repeat(MAX_MANIFEST_ENV_KEY_CHARS + 1), "x")]).is_err());

        // Value-size cap, at and over.
        assert!(manifest_with_env(&[("MODE", &"x".repeat(MAX_MANIFEST_ENV_VALUE_BYTES))]).is_ok());
        assert!(
            manifest_with_env(&[("MODE", &"x".repeat(MAX_MANIFEST_ENV_VALUE_BYTES + 1))]).is_err()
        );

        // Total cap: entries that each pass the value cap but
        // together exceed the total are refused.
        let big = "x".repeat(MAX_MANIFEST_ENV_VALUE_BYTES);
        let entries: Vec<(&str, &str)> = [
            "PLUGIN_A", "PLUGIN_B", "PLUGIN_C", "PLUGIN_D", "PLUGIN_E", "PLUGIN_F", "PLUGIN_G",
            "PLUGIN_H", "PLUGIN_I",
        ]
        .iter()
        .map(|k| (*k, big.as_str()))
        .collect();
        assert!(manifest_with_env(&entries).is_err());
    }

    #[test]
    fn manifest_id_and_command_caps() {
        let id_at_cap = "a".repeat(MAX_PLUGIN_ID_CHARS);
        assert!(is_valid_plugin_id(&id_at_cap));
        assert!(validate_plugin_manifest(&json!({"id": id_at_cap})).is_ok());
        let id_over = "a".repeat(MAX_PLUGIN_ID_CHARS + 1);
        assert!(!is_valid_plugin_id(&id_over));
        assert!(validate_plugin_manifest(&json!({"id": id_over})).is_err());

        let argv_at_cap: Vec<String> = (0..MAX_MANIFEST_COMMAND_ARGS)
            .map(|i| format!("arg{i}"))
            .collect();
        assert!(validate_plugin_manifest(&json!({"id": "echo", "command": argv_at_cap})).is_ok());
        let mut argv_over = argv_at_cap.clone();
        argv_over.push("extra".to_string());
        assert!(validate_plugin_manifest(&json!({"id": "echo", "command": argv_over})).is_err());

        let arg_at_cap = "x".repeat(MAX_MANIFEST_COMMAND_ARG_BYTES);
        assert!(validate_plugin_manifest(
            &json!({"id": "echo", "command": ["python3", arg_at_cap]})
        )
        .is_ok());
        let arg_over = "x".repeat(MAX_MANIFEST_COMMAND_ARG_BYTES + 1);
        assert!(
            validate_plugin_manifest(&json!({"id": "echo", "command": ["python3", arg_over]}))
                .is_err()
        );
        assert!(
            validate_plugin_manifest(&json!({"id": "echo", "command": ["python3", "a\0b"]}))
                .is_err()
        );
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
