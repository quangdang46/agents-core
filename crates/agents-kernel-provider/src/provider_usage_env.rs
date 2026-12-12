//! Pure provider usage env selection
//! (`packages/server/src/server/plugins/usage-sources/provider-env.ts`).

use serde_json::Value;

pub const USAGE_DISCOVERY_LOCATOR_ENV_KEYS: &[&str] = &[
    "HOME",
    "USERPROFILE",
    "USER",
    "APPDATA",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_STATE_HOME",
    "CLAUDE_CONFIG_DIR",
    "CLAUDE_SECURESTORAGE_CONFIG_DIR",
    "CODEX_HOME",
    "OPENCODE_CONFIG_DIR",
    "OPENCODE_DB",
    "PI_CODING_AGENT_DIR",
    "PI_CONFIG_DIR",
    "PI_PROFILE",
    "OMP_PROFILE",
    "KIMI_CODE_HOME",
    "AGENT_CLI_CREDENTIAL_STORE",
];

fn env_get<'a>(env: &'a Value, key: &str) -> Option<&'a str> {
    env.get(key).and_then(|v| v.as_str())
}

fn has_non_empty(env: &Value, key: &str) -> bool {
    env_get(env, key).is_some_and(|v| !agents_kernel_js::js_text::js_trim(v).is_empty())
}

fn is_enabled_flag(env: &Value, key: &str) -> bool {
    match env_get(env, key) {
        Some(v) => v == "1" || v.to_lowercase() == "true" || v.to_lowercase() == "yes",
        None => false,
    }
}

fn is_wrapper_launch(launch: Option<&Value>, expected_binary: &str) -> bool {
    let Some(launch) = launch else {
        return false;
    };
    if launch
        .get("args")
        .and_then(|v| v.as_array())
        .is_some_and(|a| !a.is_empty())
    {
        return true;
    }
    let command = launch.get("command").and_then(|v| v.as_str()).unwrap_or("");
    let trimmed = agents_kernel_js::js_text::js_trim(command);
    if trimmed.is_empty() {
        return false;
    }
    let base = trimmed.replace('\\', "/");
    let base = base.rsplit('/').next().unwrap_or("").to_lowercase();
    let stem = ["exe", "cmd", "bat", "ps1"]
        .iter()
        .fold(base.clone(), |acc, ext| {
            let suffix = format!(".{ext}");
            if let Some(stripped) = acc.strip_suffix(&suffix) {
                stripped.to_string()
            } else {
                acc
            }
        });
    stem != expected_binary
}

pub fn targets_foreign_usage_endpoint(
    base_provider: &str,
    env: &Value,
    launch: Option<&Value>,
) -> bool {
    match base_provider {
        "claude" => {
            if is_wrapper_launch(launch, "claude") {
                return true;
            }
            if has_non_empty(env, "CLAUDE_CODE_OAUTH_TOKEN")
                || has_non_empty(env, "ANTHROPIC_API_KEY")
                || has_non_empty(env, "ANTHROPIC_AUTH_TOKEN")
            {
                return true;
            }
            let base_url = env_get(env, "ANTHROPIC_BASE_URL").map(|s| s.trim());
            let foreign = match base_url {
                Some(u) if !u.is_empty() => {
                    u.trim_end_matches('/').to_lowercase() != "https://api.anthropic.com"
                }
                _ => false,
            };
            is_enabled_flag(env, "CLAUDE_CODE_USE_BEDROCK")
                || is_enabled_flag(env, "CLAUDE_CODE_USE_VERTEX")
                || is_enabled_flag(env, "CLAUDE_CODE_USE_FOUNDRY")
                || foreign
        }
        "codex" => {
            if is_wrapper_launch(launch, "codex") {
                return true;
            }
            has_non_empty(env, "CODEX_API_KEY")
                || has_non_empty(env, "CODEX_ACCESS_TOKEN")
                || has_non_empty(env, "OPENAI_BASE_URL")
        }
        "cursor" => {
            env_get(env, "CURSOR_API_KEY").is_some() || env_get(env, "CURSOR_AUTH_TOKEN").is_some()
        }
        _ => false,
    }
}

pub fn filter_usage_discovery_env(env: &Value) -> serde_json::Map<String, Value> {
    let mut out = serde_json::Map::new();
    for key in USAGE_DISCOVERY_LOCATOR_ENV_KEYS {
        if let Some(v) = env_get(env, key) {
            out.insert(key.to_string(), Value::String(v.to_string()));
        }
    }
    out
}

pub fn select_provider_usage_env(
    provider: &str,
    env: &Value,
    configured_env_keys: Option<&[String]>,
    launch: Option<&Value>,
) -> Option<Value> {
    if let Some(keys) = configured_env_keys {
        let has_locator = keys.iter().any(|k| {
            env_get(env, k).is_some() && USAGE_DISCOVERY_LOCATOR_ENV_KEYS.contains(&k.as_str())
        });
        if !has_locator {
            return None;
        }
    }
    if targets_foreign_usage_endpoint(provider, env, launch) {
        return None;
    }
    let sanitized = filter_usage_discovery_env(env);
    if sanitized.is_empty() {
        None
    } else {
        Some(Value::Object(sanitized))
    }
}
