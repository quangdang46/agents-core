//! Secret redaction for operator-facing JSON views (CLI
//! `--json`, daemon config read, agent snapshots).
//!
//! Stored state legitimately carries secrets: provider `env`
//! values, MCP server `env`/`headers`, plugin settings, host
//! credentials, provider options like `apiKey`. A read view
//! must show the shape (which keys are set) without the
//! values, so `--json` output is safe to paste into logs and
//! issues. Redaction is by key name, recursively, plus whole
//! `env`/`headers` maps (every value is a potential secret
//! whatever the variable is called) and URL userinfo /
//! secret-named query parameters inside string values.
//!
//! Deliberately not redacted: identifiers (`credentialId`,
//! `principalId`), usage counters (`inputTokens`,
//! `tokenCount`), and the pairing `code` / issued credential
//! token a command exists to print once for the operator —
//! those call sites print explicit fields, not stored state.

use serde_json::Value;

/// Sentinel replacing secret values in read views.
pub const REDACTED: &str = "[redacted]";

fn normalized(key: &str) -> String {
    key.chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect()
}

/// Whether a JSON object key names a secret value. Suffix
/// matching catches `authToken`, `clientSecret`, `x-api-key`;
/// `tokenCount`/`maxTokens` (usage) and `credentialId`
/// (identifier) do not match.
pub fn is_secret_key(key: &str) -> bool {
    let key = normalized(key);
    if matches!(
        key.as_str(),
        "authorization" | "bearer" | "cookie" | "setcookie" | "tokenhash" | "codehash"
    ) {
        return true;
    }
    [
        "password",
        "passwd",
        "passphrase",
        "secret",
        "credential",
        "credentials",
        "apikey",
        "privatekey",
        "accesskey",
        "sessionkey",
        "signingkey",
        "encryptionkey",
        "token",
    ]
    .iter()
    .any(|suffix| key.ends_with(suffix))
}

fn is_env_map_key(key: &str) -> bool {
    matches!(normalized(key).as_str(), "env" | "headers" | "environment")
}

/// Redact URL userinfo and secret-named query values inside a
/// string. Non-URL strings pass through unchanged.
fn redact_url_secrets(text: &str) -> String {
    let mut out = text.to_string();
    if let Some(scheme_end) = out.find("://") {
        let authority_start = scheme_end + 3;
        let authority_end = out[authority_start..]
            .find(['/', '?', '#'])
            .map(|i| authority_start + i)
            .unwrap_or(out.len());
        if let Some(at) = out[authority_start..authority_end].rfind('@') {
            let at = authority_start + at;
            out.replace_range(authority_start..at, REDACTED);
        }
    }
    if let Some(query_start) = out.find('?') {
        let (head, query) = out.split_at(query_start + 1);
        let (query, tail) = match query.find('#') {
            Some(hash) => query.split_at(hash),
            None => (query, ""),
        };
        let redacted: Vec<String> = query
            .split('&')
            .map(|pair| match pair.split_once('=') {
                Some((name, _)) if is_secret_key(name) => format!("{name}={REDACTED}"),
                _ => pair.to_string(),
            })
            .collect();
        out = format!("{head}{}{tail}", redacted.join("&"));
    }
    out
}

/// Redact every secret-named value in `value`, recursively.
/// Keys stay visible; values become [`REDACTED`]. `null`
/// stays `null` (unset is not a secret).
pub fn redact_secret_values(value: &mut Value) {
    match value {
        Value::Object(map) => {
            for (key, entry) in map.iter_mut() {
                // Null (unset) and booleans (`hasCredential`)
                // carry no secret value.
                if entry.is_null() || entry.is_boolean() {
                    continue;
                }
                if is_secret_key(key) {
                    *entry = Value::String(REDACTED.to_string());
                } else if is_env_map_key(key) {
                    match entry {
                        Value::Object(env) => {
                            for env_value in env.values_mut() {
                                if !env_value.is_null() {
                                    *env_value = Value::String(REDACTED.to_string());
                                }
                            }
                        }
                        other => redact_secret_values(other),
                    }
                } else {
                    redact_secret_values(entry);
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                redact_secret_values(item);
            }
        }
        Value::String(text) => {
            *text = redact_url_secrets(text);
        }
        _ => {}
    }
}

/// Owned convenience wrapper for print sites.
pub fn redacted_json<T: serde::Serialize>(value: &T) -> Value {
    let mut value = serde_json::to_value(value).unwrap_or(Value::Null);
    redact_secret_values(&mut value);
    value
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn planted_secrets_never_survive_redaction() {
        let mut value = json!({
            "daemon": { "auth": { "password": "PLANTED-PASSWORD" } },
            "agents": { "providers": { "custom": {
                "env": { "CUSTOM_API_KEY": "PLANTED-ENV", "PLAIN": "PLANTED-PLAIN-ENV" },
                "options": { "apiKey": "PLANTED-OPTION", "supportsMcpServers": false },
                "command": "custom-cli"
            }}},
            "mcpServers": { "srv": {
                "env": { "TOKEN": "PLANTED-MCP-ENV" },
                "headers": { "Authorization": "Bearer PLANTED-HEADER" },
                "url": "https://user:PLANTED-URLPASS@example.com/mcp?api_key=PLANTED-QUERY&mode=fast"
            }},
            "plugins": { "p": { "settings": { "theme": "dark", "nested": { "clientSecret": "PLANTED-PLUGIN" } } } },
            "host": { "credential": "PLANTED-HOST", "hasCredential": true, "authKind": "credential" },
            "principal": { "credentialId": "cred-1", "tokenHash": "PLANTED-HASH" },
            "usage": { "inputTokens": 10, "tokenCount": 3, "maxTokens": 100 },
            "label": "nightly",
            "unset": { "password": null }
        });
        redact_secret_values(&mut value);
        let text = value.to_string();
        assert!(!text.contains("PLANTED"), "secret leaked: {text}");
        // Shape and non-secrets survive.
        assert_eq!(
            value["agents"]["providers"]["custom"]["command"],
            "custom-cli"
        );
        assert_eq!(
            value["agents"]["providers"]["custom"]["options"]["supportsMcpServers"],
            false
        );
        assert_eq!(value["plugins"]["p"]["settings"]["theme"], "dark");
        assert_eq!(value["host"]["hasCredential"], true);
        assert_eq!(value["host"]["authKind"], "credential");
        assert_eq!(value["principal"]["credentialId"], "cred-1");
        assert_eq!(value["usage"]["inputTokens"], 10);
        assert_eq!(value["usage"]["tokenCount"], 3);
        assert_eq!(value["unset"]["password"], Value::Null);
        assert!(value["mcpServers"]["srv"]["url"]
            .as_str()
            .unwrap()
            .contains("mode=fast"));
    }
}
