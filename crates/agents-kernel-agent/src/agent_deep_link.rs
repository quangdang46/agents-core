//! Port of `packages/protocol/src/agent-deep-link.ts`.
//!
//! `parseAgentDeepLink` mirrors the WHATWG `URL` behaviours the TS relies on
//! for `paseo:` links: tab/newline removal, C0/space trimming at the edges,
//! case-folded scheme, opaque-host comparison without case folding (so
//! `PASEO://H/…` fails the TS `hostname !== "h"` check), userinfo/non-empty
//! port rejection, empty search/hash acceptance, and path percent-encoding
//! before segment decoding. Build-side percent-encoding is JS
//! `encodeURIComponent` (unescaped set `A-Za-z0-9-_.!~*'()`).

/// `AgentDeepLinkTarget`: the routed `{ serverId, agentId }` pair.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct AgentDeepLinkTarget {
    #[serde(rename = "serverId")]
    pub server_id: String,
    #[serde(rename = "agentId")]
    pub agent_id: String,
}

const DEEP_LINK_ERROR: &str = "Agent deep links require a server ID and agent ID.";

/// JS `String.prototype.trim()` whitespace set (White_Space + U+FEFF).
fn js_trim(s: &str) -> &str {
    s.trim_matches(|c: char| c.is_whitespace() || c == '\u{FEFF}')
}

fn normalize_target(server_id: &str, agent_id: &str) -> Result<(String, String), String> {
    let server_id = js_trim(server_id);
    let agent_id = js_trim(agent_id);
    if server_id.is_empty() || agent_id.is_empty() {
        return Err(DEEP_LINK_ERROR.to_string());
    }
    Ok((server_id.to_string(), agent_id.to_string()))
}

/// JS `encodeURIComponent`.
fn encode_uri_component(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z'
            | b'a'..=b'z'
            | b'0'..=b'9'
            | b'-'
            | b'_'
            | b'.'
            | b'!'
            | b'~'
            | b'*'
            | b'\''
            | b'('
            | b')' => out.push(byte as char),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// `buildAgentDeepLinkRoute`.
pub fn build_agent_deep_link_route(server_id: &str, agent_id: &str) -> Result<String, String> {
    let (server_id, agent_id) = normalize_target(server_id, agent_id)?;
    Ok(format!(
        "/h/{}/agent/{}",
        encode_uri_component(&server_id),
        encode_uri_component(&agent_id)
    ))
}

/// `buildAgentDeepLink`.
pub fn build_agent_deep_link(server_id: &str, agent_id: &str) -> Result<String, String> {
    Ok(format!(
        "paseo:/{}",
        build_agent_deep_link_route(server_id, agent_id)?
    ))
}

/// JS `decodeURIComponent`: `%XX` bytes decoded as UTF-8 (invalid escapes or
/// invalid UTF-8 reject); `+` stays literal.
fn percent_decode(segment: &str) -> Option<String> {
    fn hex(byte: u8) -> Option<u8> {
        match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            b'A'..=b'F' => Some(byte - b'A' + 10),
            _ => None,
        }
    }
    let bytes = segment.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return None;
            }
            out.push(hex(bytes[i + 1])? * 16 + hex(bytes[i + 2])?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// WHATWG path percent-encode set (non-special scheme): C0 controls, space,
/// `"`, `#`, `<`, `>`, `?`, backtick, and everything above `~`. `#`/`?` never
/// reach here (they delimit), and valid `%XX` passthrough is preserved by
/// leaving `%` alone.
fn encode_url_path(path: &str) -> String {
    let mut out = String::new();
    for c in path.chars() {
        let cp = c as u32;
        if cp <= 0x20 || cp > 0x7E || matches!(c, '"' | '<' | '>' | '`') {
            let mut buf = [0u8; 4];
            for byte in c.encode_utf8(&mut buf).bytes() {
                out.push_str(&format!("%{byte:02X}"));
            }
        } else {
            out.push(c);
        }
    }
    out
}

/// `parseAgentDeepLink`.
pub fn parse_agent_deep_link(input: &str) -> Option<AgentDeepLinkTarget> {
    // WHATWG URL input preprocessing: remove all tabs/newlines, then trim
    // leading/trailing C0 controls or space.
    let cleaned: String = input
        .chars()
        .filter(|c| !matches!(c, '\t' | '\n' | '\r'))
        .collect();
    let input = cleaned.trim_matches(|c: char| (c as u32) <= 0x20);

    let (scheme, rest) = input.split_once(':')?;
    let mut scheme_chars = scheme.chars();
    if !scheme_chars.next().is_some_and(|c| c.is_ascii_alphabetic())
        || !scheme
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
    {
        return None;
    }
    if !scheme.eq_ignore_ascii_case("paseo") {
        return None;
    }

    let rest = rest.strip_prefix("//")?;
    let authority_end = rest
        .find(|c| c == '/' || c == '?' || c == '#')
        .unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    let after = &rest[authority_end..];

    let host_port = match authority.rsplit_once('@') {
        Some((userinfo, host_port)) => {
            let (username, password) = match userinfo.split_once(':') {
                Some((username, password)) => (username, password),
                None => (userinfo, ""),
            };
            if !username.is_empty() || !password.is_empty() {
                return None;
            }
            host_port
        }
        None => authority,
    };
    let (host, port) = match host_port.split_once(':') {
        Some((host, port)) => (host, Some(port)),
        None => (host_port, None),
    };
    // A non-empty port fails TS either way: valid digits make `url.port`
    // truthy, anything else makes `new URL` throw. An empty port is dropped
    // by the URL parser and passes.
    if port.is_some_and(|port| !port.is_empty()) {
        return None;
    }
    // Opaque hosts keep their case in WHATWG parsing, so the TS comparison
    // against "h" is exact.
    if host != "h" {
        return None;
    }

    let (path_and_query, hash) = match after.split_once('#') {
        Some((before, hash)) => (before, Some(hash)),
        None => (after, None),
    };
    // Bare trailing `?`/`#` yield empty search/hash and pass the TS checks.
    if hash.is_some_and(|hash| !hash.is_empty()) {
        return None;
    }
    let (raw_path, search) = match path_and_query.split_once('?') {
        Some((path, search)) => (path, Some(search)),
        None => (path_and_query, None),
    };
    if search.is_some_and(|search| !search.is_empty()) {
        return None;
    }

    let encoded = encode_url_path(raw_path);
    let segments: Vec<&str> = encoded.split('/').filter(|s| !s.is_empty()).collect();
    if segments.len() != 3 || segments[1] != "agent" {
        return None;
    }
    let decoded_server = percent_decode(segments[0])?;
    let decoded_agent = percent_decode(segments[2])?;
    let server_id = js_trim(&decoded_server);
    let agent_id = js_trim(&decoded_agent);
    if server_id.is_empty() || agent_id.is_empty() {
        return None;
    }
    Some(AgentDeepLinkTarget {
        server_id: server_id.to_string(),
        agent_id: agent_id.to_string(),
    })
}
