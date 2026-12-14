//! Ports of `configurationEnvironment`/`daemonLaunchEnvironment` from
//! `packages/daemon-control/src/config-environment.ts` and
//! `stripAppImageRuntimeEnv` from `packages/process/src/paseo-env.ts`.
//! Platform is explicit; `std::env` is never read — the caller's map is the
//! input, matching the TS signature (which reads `process.platform` only
//! when the option is not supplied).

use serde_json::{Map, Value};

pub const DAEMON_SETTING_ENV_KEYS: &[&str] = &[
    "MCP_DEBUG",
    "PASEO_ALLOWED_HOSTS",
    "PASEO_APP_BASE_URL",
    "PASEO_CORS_ORIGINS",
    "PASEO_GIT_CONCURRENCY",
    "PASEO_GIT_MAX_PROCESSES_PER_SECOND",
    "PASEO_GIT_MAX_PROCESS_CONCURRENCY",
    "PASEO_HOSTNAMES",
    "PASEO_LISTEN",
    "PASEO_LOG",
    "PASEO_LOG_CONSOLE_FORMAT",
    "PASEO_LOG_CONSOLE_LEVEL",
    "PASEO_LOG_FILE_LEVEL",
    "PASEO_LOG_FILE_PATH",
    "PASEO_LOG_FILE_ROTATE_COUNT",
    "PASEO_LOG_FILE_ROTATE_SIZE",
    "PASEO_LOG_FORMAT",
    "PASEO_LOG_LEVEL",
    "PASEO_LOG_ROTATE_COUNT",
    "PASEO_LOG_ROTATE_SIZE",
    "PASEO_PASSWORD",
    "PASEO_PLUGIN_REGISTRY",
    "PASEO_RELAY_ENABLED",
    "PASEO_RELAY_ENDPOINT",
    "PASEO_RELAY_PUBLIC_ENDPOINT",
    "PASEO_RELAY_PUBLIC_USE_TLS",
    "PASEO_RELAY_USE_TLS",
    // COMPAT(serviceProxyRemoved): added in v0.19.0, remove after 2027-06-01.
    "PASEO_SERVICE_PROXY_ENABLED",
    "PASEO_SERVICE_PROXY_LISTEN",
    "PASEO_SERVICE_PROXY_PUBLIC_BASE_URL",
    "PASEO_TERMINALS_ENABLED",
    "PASEO_TRUSTED_PROXIES",
    "PORT",
];

const CONFIG_CONTEXT_ENV_KEYS: &[&str] = &[
    "PASEO_NODE_ENV",
    "PASEO_DESKTOP_MANAGED",
    "OPENAI_API_KEY",
    "OPENAI_BASE_URL",
];

const APPIMAGE_RUNTIME_ENV_KEYS: &[&str] = &[
    "APPIMAGE",
    "APPDIR",
    "ARGV0",
    "OWD",
    "APPIMAGE_LIBRARY_PATH",
];

fn env_get<'a>(obj: &'a Map<String, Value>, key: &str) -> Option<&'a str> {
    obj.get(key).and_then(Value::as_str)
}

/// `configurationEnvironment(env)` — keeps only the daemon-setting and
/// config-context keys; values are copied as strings, missing keys omitted.
pub fn configuration_environment(env: &Map<String, Value>) -> Map<String, Value> {
    let mut out = Map::new();
    for key in DAEMON_SETTING_ENV_KEYS
        .iter()
        .chain(CONFIG_CONTEXT_ENV_KEYS)
    {
        // AGENTS_CORE_* primary, PASEO_* compat alias: new
        // wins, both spellings emitted so old consumers work.
        let alias = key
            .strip_prefix("PASEO_")
            .map(|s| format!("AGENTS_CORE_{s}"));
        let value = alias
            .as_deref()
            .and_then(|a| env_get(env, a))
            .or_else(|| env_get(env, key));
        if let Some(v) = value {
            out.insert(key.to_string(), Value::String(v.to_string()));
            if let Some(alias) = alias {
                out.insert(alias, Value::String(v.to_string()));
            }
        }
    }
    out
}

fn posix_normalize(path: &str) -> String {
    posix_resolve(".", path)
}

fn posix_resolve(cwd: &str, target: &str) -> String {
    agents_git::git_rev_parse_path::posix_resolve(cwd, target)
}

fn normalize_app_dir(raw: Option<&str>) -> Option<String> {
    let raw = raw.filter(|s| !s.is_empty())?;
    let normalized = posix_normalize(raw).trim_end_matches('/').to_string();
    if normalized.starts_with('/') {
        Some(normalized)
    } else {
        None
    }
}

fn is_app_dir_path_segment(segment: &str, app_dir: &str) -> bool {
    if !segment.starts_with('/') {
        return false;
    }
    let normalized = posix_normalize(segment).trim_end_matches('/').to_string();
    normalized == app_dir || normalized.starts_with(&format!("{app_dir}/"))
}

fn strip_app_dir_segments(
    value: &str,
    app_dir: &str,
    split_on_colon_or_semicolon: bool,
) -> Option<String> {
    let segments: Vec<&str> = if split_on_colon_or_semicolon {
        value.split([':', ';']).collect()
    } else {
        value.split(':').collect()
    };
    let filtered: Vec<&str> = segments
        .iter()
        .copied()
        .filter(|seg| !is_app_dir_path_segment(seg, app_dir))
        .collect();
    if filtered.len() == segments.len() {
        return if value.is_empty() {
            None
        } else {
            Some(value.to_string())
        };
    }
    let joined = filtered.join(":");
    if joined.is_empty() {
        None
    } else {
        Some(joined)
    }
}

/// `stripAppImageRuntimeEnv(env, { platform })` mutated in place on the map.
pub fn strip_app_image_runtime_env(env: &mut Map<String, Value>, platform: &str) {
    if platform != "linux" {
        return;
    }
    let has_appimage = env_get(env, "APPIMAGE").is_some_and(|v| !v.is_empty());
    let has_appdir = env_get(env, "APPDIR").is_some_and(|v| !v.is_empty());
    if !has_appimage && !has_appdir {
        return;
    }
    let app_dir = normalize_app_dir(env_get(env, "APPDIR").map(|s| s.to_string()).as_deref());
    for key in APPIMAGE_RUNTIME_ENV_KEYS {
        env.shift_remove(*key);
    }
    let Some(app_dir) = app_dir else { return };
    for (key, split_colon_or_semicolon) in [
        ("PATH", false),
        ("LD_LIBRARY_PATH", true),
        ("XDG_DATA_DIRS", false),
        ("GSETTINGS_SCHEMA_DIR", false),
    ] {
        let Some(value) = env_get(env, key).map(|s| s.to_string()) else {
            continue;
        };
        match strip_app_dir_segments(&value, &app_dir, split_colon_or_semicolon) {
            None => {
                env.shift_remove(key);
            }
            Some(scrubbed) => {
                env.insert(key.to_string(), Value::String(scrubbed));
            }
        }
    }
}

/// `daemonLaunchEnvironment({ env, home, mode, desktopManaged, platform })`.
pub fn daemon_launch_environment(
    env: &Map<String, Value>,
    home: &str,
    mode: &str,
    desktop_managed: bool,
    platform: &str,
) -> Map<String, Value> {
    let mut out = env.clone();
    if mode == "managed" {
        for key in DAEMON_SETTING_ENV_KEYS {
            out.shift_remove(*key);
            if let Some(suffix) = key.strip_prefix("PASEO_") {
                out.shift_remove(&format!("AGENTS_CORE_{suffix}"));
            }
        }
    }
    out.shift_remove("PASEO_HOST");
    out.shift_remove("PASEO_DESKTOP_MANAGED");
    strip_app_image_runtime_env(&mut out, platform);
    out.insert("PASEO_HOME".to_string(), Value::String(home.to_string()));
    out.insert(
        "AGENTS_CORE_HOME".to_string(),
        Value::String(home.to_string()),
    );
    if desktop_managed {
        out.insert(
            "PASEO_DESKTOP_MANAGED".to_string(),
            Value::String("1".to_string()),
        );
    }
    out
}
