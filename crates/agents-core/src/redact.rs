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
/// matching catches `authToken`, `clientSecret`, `x-api-key`,
/// `databaseDsn`, `dbConnectionString`, `accessJwt`,
/// `webhookSignature`; `tokenCount`/`maxTokens` (usage) and
/// `credentialId` (identifier) do not match. `auth` matches
/// exactly only: `authKind` (a kind tag) and `author` (a name)
/// are not secrets, while a bare `auth` value is a credential
/// blob (`"auth": "Bearer …"`, a basic-auth string, …).
pub fn is_secret_key(key: &str) -> bool {
    let key = normalized(key);
    if matches!(
        key.as_str(),
        "auth" | "authorization" | "bearer" | "cookie" | "setcookie" | "tokenhash" | "codehash"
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
        "dsn",
        "connectionstring",
        "jwt",
        "signature",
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

/// Whether a `--flag` token names a secret value
/// (`--api-key`, `--token`, `--access-token`, `--password`,
/// `--dsn`, …). The flag name goes through [`is_secret_key`],
/// so `--token-count`, `--auth-kind`, and `--author` — usage
/// counters, kind tags, names — are not secret flags.
fn is_secret_flag(flag: &str) -> bool {
    let Some(name) = flag.strip_prefix("--") else {
        return false;
    };
    let name = name.split('=').next().unwrap_or(name);
    !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
        && is_secret_key(name)
}

/// Length of the flag value starting at `value` (the text
/// right after `--flag=` or after the whitespace following
/// `--flag`): a quoted value runs to its closing quote, an
/// unquoted one to the next whitespace/quote/semicolon.
fn flag_value_len(value: &str) -> usize {
    let mut chars = value.char_indices();
    match chars.next() {
        Some((_, quote @ ('"' | '\''))) => {
            for (idx, c) in chars {
                if c == quote {
                    return idx + c.len_utf8();
                }
            }
            value.len()
        }
        _ => value
            .char_indices()
            .take_while(|(_, c)| !c.is_whitespace() && !matches!(c, '"' | '\'' | '`' | ';'))
            .map(|(idx, c)| idx + c.len_utf8())
            .last()
            .unwrap_or(0),
    }
}

/// Redact credential-shaped substrings inside free text
/// (error messages, stderr, log lines): `Bearer <token>`
/// (any case), `sk-`/`sk_`-style API keys, and secret flag
/// values (`--api-key=…`, `--token …`) wherever they
/// appear — not only under a secret-named JSON key. A bare
/// word `bearer` with no token after it is left alone, as is
/// a secret flag with no value (`--token` at end of text, or
/// followed by another flag).
pub fn redact_secret_text(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    while i < bytes.len() {
        let rest = &text[i..];
        // Secret flag values: `--api-key=…` / `--token …` at a
        // boundary (start, or a non-word, non-dash byte before).
        if rest.starts_with("--")
            && (i == 0
                || !bytes[i - 1].is_ascii_alphanumeric()
                    && bytes[i - 1] != b'_'
                    && bytes[i - 1] != b'-')
        {
            let name_len = rest[2..]
                .char_indices()
                .take_while(|(_, c)| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
                .map(|(idx, c)| idx + c.len_utf8())
                .last()
                .unwrap_or(0);
            let flag = &rest[..2 + name_len];
            if name_len > 0 && is_secret_flag(flag) {
                let after = &rest[flag.len()..];
                if let Some(value) = after.strip_prefix('=') {
                    let value_len = flag_value_len(value);
                    if value_len > 0 {
                        out.push_str(flag);
                        out.push('=');
                        out.push_str(REDACTED);
                        i += flag.len() + 1 + value_len;
                        continue;
                    }
                } else if after.starts_with([' ', '\t']) {
                    let ws_len = after.len() - after.trim_start_matches([' ', '\t']).len();
                    let value = &after[ws_len..];
                    // Another flag (or end of text) means this
                    // flag carried no value; never eat the next
                    // flag as if it were the secret.
                    if !value.is_empty() && !value.starts_with("--") {
                        let value_len = flag_value_len(value);
                        if value_len > 0 {
                            out.push_str(&rest[..flag.len() + ws_len]);
                            out.push_str(REDACTED);
                            i += flag.len() + ws_len + value_len;
                            continue;
                        }
                    }
                }
            }
        }
        let lower_rest = rest.get(..7).map(|s| s.to_ascii_lowercase());
        // Bearer <token>: word boundary before, whitespace, token.
        if lower_rest.as_deref() == Some("bearer ") || lower_rest.as_deref() == Some("bearer\t") {
            let boundary = i == 0 || !bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_';
            if boundary {
                let after = &rest[7..];
                let token_len = after
                    .char_indices()
                    .take_while(|(_, c)| {
                        c.is_ascii_alphanumeric()
                            || matches!(c, '.' | '_' | '~' | '+' | '/' | '=' | '-')
                    })
                    .map(|(idx, c)| idx + c.len_utf8())
                    .last()
                    .unwrap_or(0);
                if token_len >= 4 {
                    out.push_str(&rest[..7]);
                    out.push_str(REDACTED);
                    i += 7 + token_len;
                    continue;
                }
            }
        }
        // sk-... / sk_... API keys at a word boundary.
        if (rest.starts_with("sk-") || rest.starts_with("sk_"))
            && (i == 0 || !bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_')
        {
            let token_len = rest
                .char_indices()
                .take_while(|(_, c)| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
                .map(|(idx, c)| idx + c.len_utf8())
                .last()
                .unwrap_or(0);
            if token_len >= 11 {
                out.push_str(REDACTED);
                i += token_len;
                continue;
            }
        }
        let ch_len = rest.chars().next().map(char::len_utf8).unwrap_or(1);
        out.push_str(&rest[..ch_len]);
        i += ch_len;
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
                if normalized(key) == "auth" && entry.is_object() {
                    // `daemon.auth` is a section, not a credential
                    // blob: recurse so its `password`/`token`
                    // subkeys redact while the section shape (and
                    // non-secret subfields) stays visible. A
                    // scalar/array `auth` is wholesale below.
                    redact_secret_values(entry);
                } else if is_secret_key(key) {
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
            // Argv shape: a bare secret flag (`"--token"`) makes
            // the next element its value. `--api-key=…` inside
            // one element is handled by the string redaction.
            let mut redact_next = false;
            for item in items {
                if redact_next {
                    redact_next = false;
                    let flag_shaped = item
                        .as_str()
                        .is_some_and(|s| s.starts_with("--") && s.len() > 2);
                    if !item.is_null() && !item.is_boolean() && !flag_shaped {
                        *item = Value::String(REDACTED.to_string());
                        continue;
                    }
                }
                if let Some(flag) = item.as_str() {
                    if !flag.contains('=') && is_secret_flag(flag) {
                        redact_next = true;
                    }
                }
                redact_secret_values(item);
            }
        }
        Value::String(text) => {
            *text = redact_secret_text(&redact_url_secrets(text));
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
        let fake = concat!("PLA", "NTED");
        let mut value = json!({
            "daemon": { "auth": { "password": format!("{fake}-PASSWORD") } },
            "agents": { "providers": { "custom": {
                "env": { "CUSTOM_API_KEY": format!("{fake}-ENV"), "PLAIN": format!("{fake}-PLAIN-ENV") },
                "options": { "apiKey": format!("{fake}-OPTION"), "supportsMcpServers": false },
                "command": "custom-cli"
            }}},
            "mcpServers": { "srv": {
                "env": { "TOKEN": format!("{fake}-MCP-ENV") },
                "headers": { "Authorization": format!("Bearer {fake}-HEADER") },
                "url": format!("https://user:{fake}-URLPASS@example.com/mcp?api_key={fake}-QUERY&mode=fast")
            }},
            "plugins": { "p": { "settings": { "theme": "dark", "nested": { "clientSecret": format!("{fake}-PLUGIN") } } } },
            "host": { "credential": format!("{fake}-HOST"), "hasCredential": true, "authKind": "credential" },
            "principal": { "credentialId": "cred-1", "tokenHash": format!("{fake}-HASH") },
            "usage": { "inputTokens": 10, "tokenCount": 3, "maxTokens": 100 },
            "label": "nightly",
            "unset": { "password": null }
        });
        redact_secret_values(&mut value);
        let text = value.to_string();
        assert!(!text.contains(fake), "secret leaked: {text}");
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
    #[test]
    fn bearer_and_sk_keys_redacted_in_free_text() {
        let tok = "abcdef123456";
        let key = format!("sk-{}", "1234567890abcdef");
        let input = format!(
            "Authorization: Bearer {tok} failed; key {key} and {} {}, {} {}, task-1234567890 stays",
            "BEARER", "xyz987654", "bear", "er,"
        );
        let out = redact_secret_text(&input);
        assert!(!out.contains(tok), "{out}");
        assert!(!out.contains(&key), "{out}");
        assert!(!out.contains("xyz987654"), "{out}");
        assert!(out.contains("er,"), "{out}");
        assert!(out.contains("task-1234567890"), "{out}");
        let mut value = json!({"note": format!("use Bearer {tok} or {key}")});
        redact_secret_values(&mut value);
        assert!(!value.to_string().contains(tok), "{value}");
    }

    #[test]
    fn auth_dsn_connection_string_jwt_signature_keys_redacted() {
        // Split marker: obviously fake test values, assembled
        // so no secret-shaped literal sits in source.
        let fake = concat!("PLA", "NTED");
        let mut value = json!({
            "auth": format!("{fake}-AUTH"),
            "daemon": { "auth": { "password": format!("{fake}-PW"), "method": "password" } },
            "db": {
                "dsn": format!("{fake}-DSN"),
                "databaseDsn": format!("{fake}-DBDSN"),
                "connectionString": format!("{fake}-CONN"),
                "dbConnectionString": format!("{fake}-DBCONN")
            },
            "session": { "jwt": format!("{fake}-JWT"), "accessJwt": format!("{fake}-ACCESSJWT") },
            "hook": { "signature": format!("{fake}-SIG"), "webhookSignature": format!("{fake}-WHSIG") },
            "host": { "authKind": "credential" },
            "meta": { "author": "someone", "signatureCount": 2, "jwtExpiry": 3600 }
        });
        redact_secret_values(&mut value);
        let text = value.to_string();
        assert!(!text.contains(fake), "secret leaked: {text}");
        // auth exact only: kind tags and names survive, and the
        // daemon.auth section keeps its shape.
        assert_eq!(value["host"]["authKind"], "credential");
        assert_eq!(value["meta"]["author"], "someone");
        assert_eq!(value["meta"]["signatureCount"], 2);
        assert_eq!(value["meta"]["jwtExpiry"], 3600);
        assert_eq!(value["daemon"]["auth"]["method"], "password");
        assert_eq!(value["daemon"]["auth"]["password"], REDACTED);
        assert!(!is_secret_key("authKind"));
        assert!(!is_secret_key("author"));
        assert!(is_secret_key("auth"));
    }

    #[test]
    fn secret_flag_values_redacted_in_strings_and_arrays() {
        // Command string: `--flag=value` and `--flag value`.
        let fake = concat!("PLA", "NTED");
        let out = redact_secret_text(&format!(
            "cli --api-key={fake}1 --token {fake}2 --model fast \
             --token-count 5 --auth-kind oauth --author someone --verbose"
        ));
        assert!(!out.contains(fake), "{out}");
        assert!(out.contains("--api-key=[redacted]"), "{out}");
        assert!(out.contains("--token [redacted]"), "{out}");
        assert!(out.contains("--model fast"), "{out}");
        assert!(out.contains("--token-count 5"), "{out}");
        assert!(out.contains("--auth-kind oauth"), "{out}");
        assert!(out.contains("--author someone"), "{out}");
        // Quoted values, case-insensitive flag names, and a
        // valueless flag never eats the next flag.
        let out = redact_secret_text(&format!(
            "cli --API-KEY=\"{fake}3\" --Token '{fake}4' --token --verbose --dsn={fake}5"
        ));
        assert!(!out.contains(fake), "{out}");
        assert!(out.contains("--token --verbose"), "{out}");
        assert_eq!(redact_secret_text("cli --token"), "cli --token");

        // Argv array: bare flag + next element, `--flag=value`
        // element, nested arrays, non-secret flags preserved.
        let mut value = json!({
            "command": ["cli", format!("--api-key={fake}6"), "--token", format!("{fake}7"),
                        "--model", "fast", "--author", "someone"],
            "nested": [["--password", format!("{fake}8")], "--token-count", "5"]
        });
        redact_secret_values(&mut value);
        let text = value.to_string();
        assert!(!text.contains(fake), "secret leaked: {text}");
        assert_eq!(value["command"][1], "--api-key=[redacted]");
        assert_eq!(value["command"][3], REDACTED);
        assert_eq!(value["command"][5], "fast");
        assert_eq!(value["command"][7], "someone");
        assert_eq!(value["nested"][1], "--token-count");
        assert_eq!(value["nested"][2], "5");
    }
}
