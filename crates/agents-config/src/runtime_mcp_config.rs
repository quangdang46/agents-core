//! Port of `stripInternalPaseoMcpServer`/`withRuntimePaseoMcpServer` from
//! `packages/server/src/server/agent/runtime-mcp-config.ts`.
//! The only non-JSON input is `new URL(config.url).pathname` — the WHATWG
//! pathname of an http/sse server URL. `crate::pairing_format` carries the
//! redaction-oriented URL subset; here only pathname extraction is needed,
//! keeping the same parse failures (missing/empty host on special schemes,
//! forbidden host code points, bad ports) so the `catch -> false` branch
//! matches.

use agents_js::js_url::resolve_dot_segments;
use serde_json::{json, Map, Value};

pub const AGENTS_MCP_SERVER_NAME: &str = "agents-core";
pub const LEGACY_MCP_SERVER_NAME: &str = "paseo";
const AGENTS_MCP_PATHNAME: &str = "/mcp/agents";

fn is_special(scheme: &str) -> bool {
    matches!(scheme, "http" | "https" | "ws" | "wss" | "ftp" | "file")
}

fn parse_pathname(url: &str) -> Option<String> {
    let cleaned: String = url
        .chars()
        .filter(|c| !matches!(c, '\t' | '\n' | '\r'))
        .collect();
    let input = cleaned.trim_matches(|c: char| (c as u32) <= 0x20);
    let mut scheme_end = None;
    for (idx, c) in input.char_indices() {
        if c == ':' {
            scheme_end = Some(idx);
            break;
        }
        let ok = if idx == 0 {
            c.is_ascii_alphabetic()
        } else {
            c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.')
        };
        if !ok {
            return None;
        }
    }
    let scheme_end = scheme_end?;
    let scheme = input[..scheme_end].to_ascii_lowercase();
    let special = is_special(&scheme);
    let mut rest = &input[scheme_end + 1..];
    if let Some(idx) = rest.find('#') {
        rest = &rest[..idx];
    }
    if let Some(idx) = rest.find('?') {
        rest = &rest[..idx];
    }
    if let Some(authority_and_path) = rest.strip_prefix("//") {
        let auth_end = {
            let mut end = authority_and_path.len();
            for (i, c) in authority_and_path.char_indices() {
                if c == '/' || (special && c == '\\') {
                    end = i;
                    break;
                }
            }
            end
        };
        let authority = &authority_and_path[..auth_end];
        let raw_path = &authority_and_path[auth_end..];
        let owned: String;
        let path = if special && raw_path.contains('\\') {
            owned = raw_path.replace('\\', "/");
            &owned
        } else {
            raw_path
        };
        let hostport = match authority.rfind('@') {
            Some(at) => &authority[at + 1..],
            None => authority,
        };
        let (host, port_str) = match hostport.find(':') {
            Some(colon) => (&hostport[..colon], Some(&hostport[colon + 1..])),
            None => (hostport, None),
        };
        if special && host.is_empty() && scheme != "file" {
            return None;
        }
        if host.chars().any(|c| {
            matches!(
                c,
                '\0' | '\t'
                    | '\n'
                    | '\r'
                    | ' '
                    | '#'
                    | '/'
                    | ':'
                    | '<'
                    | '>'
                    | '?'
                    | '@'
                    | '['
                    | '\\'
                    | ']'
                    | '^'
                    | '|'
            ) || (c as u32) < 0x20
        }) {
            return None;
        }
        if let Some(p) = port_str.filter(|p| !p.is_empty()) {
            if !p.chars().all(|c| c.is_ascii_digit()) {
                return None;
            }
            if p.parse::<u32>().ok()? > 65535 {
                return None;
            }
        }
        if path.is_empty() {
            return Some(if special {
                "/".to_string()
            } else {
                String::new()
            });
        }
        // WHATWG pathname is dot-segment resolved (`..`, `%2e%2e`,
        // `.`, `%2e` spellings) before `new URL(url).pathname`
        // returns it; an unresolved path would let
        // `/x/../mcp/agents` evade the internal-server match.
        return Some(resolve_dot_segments(path));
    }
    if special {
        if scheme == "file" {
            return Some(resolve_dot_segments(&rest.replace('\\', "/")));
        }
        return None;
    }
    Some(rest.to_string())
}

fn is_internal_agents_mcp_server(server: &Value) -> bool {
    let ty = server.get("type").and_then(Value::as_str).unwrap_or("");
    if ty != "http" && ty != "sse" {
        return false;
    }
    let Some(url) = server.get("url").and_then(Value::as_str) else {
        return false;
    };
    match parse_pathname(url) {
        Some(pathname) => pathname == AGENTS_MCP_PATHNAME,
        None => false,
    }
}

/// `stripInternalPaseoMcpServer(config)`.
pub fn strip_internal_agents_mcp_server(config: &Value) -> Value {
    let Some(obj) = config.as_object() else {
        return config.clone();
    };
    let Some(mcp_servers) = obj.get("mcpServers").and_then(Value::as_object) else {
        return config.clone();
    };
    let mut next_mcp: Map<String, Value> = mcp_servers.clone();
    let mut stripped = false;
    for name in [AGENTS_MCP_SERVER_NAME, LEGACY_MCP_SERVER_NAME] {
        if let Some(server) = mcp_servers.get(name) {
            if is_internal_agents_mcp_server(server) {
                next_mcp.shift_remove(name);
                stripped = true;
            }
        }
    }
    if !stripped {
        return config.clone();
    }
    let mut next = obj.clone();
    if next_mcp.is_empty() {
        next.shift_remove("mcpServers");
    } else {
        next.insert("mcpServers".to_string(), Value::Object(next_mcp));
    }
    Value::Object(next)
}

/// `withRuntimePaseoMcpServer({ config, agentId, mcpBaseUrl, mcpAuthToken })`.
pub fn with_runtime_agents_mcp_server(
    config: &Value,
    agent_id: &str,
    mcp_base_url: Option<&str>,
    mcp_auth_token: Option<&str>,
) -> Value {
    let stored = strip_internal_agents_mcp_server(config);
    let Some(base_url) = mcp_base_url.filter(|u| !u.is_empty()) else {
        return stored;
    };
    let stored_obj = stored.as_object().cloned().unwrap_or_default();
    let existing = stored_obj
        .get("mcpServers")
        .and_then(Value::as_object)
        .cloned();
    if let Some(servers) = &existing {
        if servers.contains_key(AGENTS_MCP_SERVER_NAME)
            || servers.contains_key(LEGACY_MCP_SERVER_NAME)
        {
            return stored;
        }
    }
    let mut agents_server = Map::new();
    agents_server.insert("type".to_string(), json!("http"));
    agents_server.insert(
        "url".to_string(),
        json!(format!("{base_url}?callerAgentId={agent_id}")),
    );
    if let Some(token) = mcp_auth_token.filter(|t| !t.is_empty()) {
        let mut headers = Map::new();
        headers.insert(
            "Authorization".to_string(),
            json!(format!("Bearer {token}")),
        );
        agents_server.insert("headers".to_string(), Value::Object(headers));
    }
    let mut servers = Map::new();
    servers.insert(
        AGENTS_MCP_SERVER_NAME.to_string(),
        Value::Object(agents_server),
    );
    if let Some(existing) = existing {
        for (k, v) in existing {
            servers.insert(k, v);
        }
    }
    let mut out = stored_obj;
    out.insert("mcpServers".to_string(), Value::Object(servers));
    Value::Object(out)
}
