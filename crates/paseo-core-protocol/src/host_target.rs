//! Port of `packages/protocol/src/host-target.ts` (pure subset).
//! ponytail: URL parsing/normalization uses a small hand-rolled parser (no `url`
//! crate in this workspace) matching the tested TS grammars; exotic percent-encoding
//! or IDNA cases outside host-target tests are not a target. Relay/tcp URI parsing
//! mirrors TS daemon-endpoints logic locally because those helpers are not yet
//! exported from the Rust daemon_endpoints module; upgrade by delegating to shared
//! Rust endpoint parsers when they land.

use serde_json::{json, Map, Value};

use crate::connection_offer::{parse_connection_offer, parse_connection_offer_from_url};
use crate::daemon_endpoints::{
    build_daemon_websocket_url as build_daemon_ws, normalize_host_port,
    should_use_tls_for_default_hosted_relay,
};
use crate::ssh_transport::parse_ssh_transport_uri;

const INVALID: &str = "Invalid host connection. Use host:port, ws(s)://, tcp://, unix://, pipe://, ssh:// or a pairing URL.";

fn invalid() -> String {
    INVALID.to_string()
}

#[derive(Debug, Clone)]
struct SimpleUrl {
    protocol: String, // e.g. "tcp:"
    username: String,
    password: String,
    hostname: String, // may include brackets for ipv6
    port: String,
    pathname: String,
    search: String,
    hash: String,
}

fn parse_simple_url(input: &str) -> Result<SimpleUrl, String> {
    // Minimal WHATWG-ish parser for the schemes we accept.
    let (protocol, rest0) = input
        .split_once("://")
        .ok_or_else(|| "invalid".to_string())?;
    if protocol.is_empty() {
        return Err("invalid".to_string());
    }
    let protocol = format!("{}:", protocol.to_ascii_lowercase());
    let mut rest = rest0;
    let mut hash = String::new();
    if let Some(i) = rest.find('#') {
        hash = rest[i..].to_string();
        rest = &rest[..i];
    }
    let mut search = String::new();
    let mut path_and_query = rest;
    if let Some(i) = rest.find('?') {
        search = rest[i..].to_string();
        path_and_query = &rest[..i];
    }
    // split authority / pathname
    let (authority, pathname) = match path_and_query.find('/') {
        Some(i) => (&path_and_query[..i], path_and_query[i..].to_string()),
        None => (path_and_query, String::new()),
    };
    // authority: [userinfo@]host[:port]
    let (userinfo, hostport) = match authority.rfind('@') {
        Some(i) => (authority[..i].to_string(), authority[i + 1..].to_string()),
        None => (String::new(), authority.to_string()),
    };
    let (username, password) = match userinfo.find(':') {
        Some(i) => (userinfo[..i].to_string(), userinfo[i + 1..].to_string()),
        None => (userinfo, String::new()),
    };
    let (hostname, port) = parse_hostport_authority(&hostport)?;
    Ok(SimpleUrl {
        protocol,
        username,
        password,
        hostname,
        port,
        pathname,
        search,
        hash,
    })
}

fn parse_hostport_authority(hostport: &str) -> Result<(String, String), String> {
    if hostport.is_empty() {
        return Err("missing host".to_string());
    }
    if hostport.starts_with('[') {
        let rb = hostport.find(']').ok_or_else(|| "bad ipv6".to_string())?;
        let host = hostport[..=rb].to_string();
        let rest = &hostport[rb + 1..];
        if rest.is_empty() {
            return Ok((host, String::new()));
        }
        if let Some(p) = rest.strip_prefix(':') {
            if p.is_empty() || !p.bytes().all(|b| b.is_ascii_digit()) {
                return Err("bad port".to_string());
            }
            return Ok((host, p.to_string()));
        }
        return Err("bad authority".to_string());
    }
    // disallow stray brackets/colons weirdness except single :port
    if let Some(i) = hostport.rfind(':') {
        let host = &hostport[..i];
        let port = &hostport[i + 1..];
        // if host contains ':' it's an unbracketed ipv6 or invalid; reject
        if host.contains(':') {
            return Err("ipv6 must be bracketed".to_string());
        }
        if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
            // Could be no-port host with colon? reject.
            return Err("bad port".to_string());
        }
        return Ok((host.to_string(), port.to_string()));
    }
    Ok((hostport.to_string(), String::new()))
}

fn url_host_string(u: &SimpleUrl) -> String {
    if u.port.is_empty() {
        u.hostname.clone()
    } else {
        format!("{}:{}", u.hostname, u.port)
    }
}

fn url_origin(u: &SimpleUrl) -> String {
    format!("{}//{}", u.protocol, url_host_string(u))
}

fn percent_decode(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    let mut out: Vec<u8> = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return None;
            }
            let h = std::str::from_utf8(&bytes[i + 1..i + 3]).ok()?;
            out.push(u8::from_str_radix(h, 16).ok()?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

fn parse_query(search: &str) -> Vec<(String, String)> {
    let s = search.strip_prefix('?').unwrap_or(search);
    if s.is_empty() {
        return Vec::new();
    }
    s.split('&')
        .filter(|p| !p.is_empty())
        .map(|p| {
            let (k, v) = match p.find('=') {
                Some(i) => (&p[..i], &p[i + 1..]),
                None => (p, ""),
            };
            let dec =
                |x: &str| percent_decode(&x.replace('+', " ")).unwrap_or_else(|| x.to_string());
            (dec(k), dec(v))
        })
        .collect()
}

fn get_query_param_all(search: &str, key: &str) -> Vec<String> {
    parse_query(search)
        .into_iter()
        .filter(|(k, _)| k == key)
        .map(|(_, v)| v)
        .collect()
}

fn get_query_param(search: &str, key: &str) -> Option<String> {
    get_query_param_all(search, key).into_iter().next()
}

fn search_without_password(u: &SimpleUrl) -> String {
    let mut kept: Vec<(String, String)> = parse_query(&u.search)
        .into_iter()
        .filter(|(k, _)| k != "password")
        .collect();
    // preserve stable order of remaining params
    if kept.is_empty() {
        return String::new();
    }
    // minimal encoding: preserve safe chars roughly; use percent-encoding for spaces and %
    fn enc(v: &str) -> String {
        let mut out = String::new();
        for b in v.bytes() {
            match b {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                    out.push(b as char)
                }
                b' ' => out.push_str("%20"),
                _ => out.push_str(&format!("%{:02X}", b)),
            }
        }
        out
    }
    let mut s = String::from("?");
    for (i, (k, v)) in kept.drain(..).enumerate() {
        if i > 0 {
            s.push('&');
        }
        s.push_str(&enc(&k));
        s.push('=');
        s.push_str(&enc(&v));
    }
    s
}

fn build_url_string(u: &SimpleUrl) -> String {
    let mut out = String::new();
    out.push_str(&u.protocol);
    out.push_str("//");
    if !u.username.is_empty() || !u.password.is_empty() {
        out.push_str(&u.username);
        if !u.password.is_empty() {
            out.push(':');
            out.push_str(&u.password);
        }
        out.push('@');
    }
    out.push_str(&url_host_string(u));
    let path = if u.pathname.is_empty() {
        ""
    } else {
        &u.pathname
    };
    out.push_str(path);
    out.push_str(&u.search);
    out.push_str(&u.hash);
    out
}

fn validated_endpoint(input: &str) -> Result<String, String> {
    // TS regex gate
    let ok = regex_like_hostport(input);
    if !ok {
        return Err("Invalid endpoint".to_string());
    }
    // URL parse validates IPv6 literals / authority; also ensures hostname exists
    let parsed = parse_simple_url(&format!("http://{input}"))?;
    if parsed.hostname.is_empty() {
        return Err("Missing endpoint host".to_string());
    }
    normalize_host_port(input).map_err(|_| "Invalid endpoint".to_string())
}

fn regex_like_hostport(input: &str) -> bool {
    // ^(?:[a-zA-Z0-9_][a-zA-Z0-9_.-]*|\[[0-9a-fA-F:.]+\]):[0-9]{1,5}$
    let bytes = input.as_bytes();
    if bytes.is_empty() {
        return false;
    }
    let (host_end, port_start) = if bytes[0] == b'[' {
        let Some(rb) = input.find(']') else {
            return false;
        };
        let inner = &input[1..rb];
        if inner.is_empty()
            || !inner
                .bytes()
                .all(|b| b.is_ascii_hexdigit() || b == b':' || b == b'.')
        {
            return false;
        }
        if rb + 1 >= input.len() || bytes[rb + 1] != b':' {
            return false;
        }
        (rb + 1, rb + 2)
    } else {
        let Some(colon) = input.rfind(':') else {
            return false;
        };
        let host = &input[..colon];
        if host.is_empty() {
            return false;
        }
        let hb = host.as_bytes();
        let first = hb[0];
        if !(first.is_ascii_alphanumeric() || first == b'_') {
            return false;
        }
        if !hb
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'_' || *b == b'.' || *b == b'-')
        {
            return false;
        }
        (colon, colon + 1)
    };
    let _ = host_end;
    let port = &input[port_start..];
    !port.is_empty() && port.len() <= 5 && port.bytes().all(|b| b.is_ascii_digit())
}

fn parse_connection_uri(input: &str) -> Result<Value, String> {
    let trimmed = crate::js_text::js_trim(input);
    if trimmed.is_empty() {
        return Err("Connection URI is required".to_string());
    }
    let parsed = parse_simple_url(trimmed).map_err(|_| "Invalid connection URI".to_string())?;
    if parsed.protocol != "tcp:" {
        return Err("Connection URI protocol must be tcp:".to_string());
    }
    if parsed.hostname.is_empty() {
        return Err("Connection URI host is required".to_string());
    }
    if parsed.port.is_empty() {
        return Err("Connection URI port is required".to_string());
    }
    if !parsed.username.is_empty() || !parsed.password.is_empty() {
        return Err("Connection URI userinfo is not supported".to_string());
    }
    let is_ipv6 = parsed.hostname.starts_with('[') && parsed.hostname.ends_with(']');
    let host = if is_ipv6 {
        parsed.hostname[1..parsed.hostname.len() - 1].to_string()
    } else {
        parsed.hostname.clone()
    };
    let port: i64 = parsed
        .port
        .parse::<i64>()
        .map_err(|_| "Invalid connection URI: port must be between 1 and 65535".to_string())?;
    if !(1..=65535).contains(&port) {
        return Err("Invalid connection URI: port must be between 1 and 65535".to_string());
    }
    let password = get_query_param(&parsed.search, "password").filter(|s| !s.is_empty());
    let use_tls = get_query_param(&parsed.search, "ssl").as_deref() == Some("true");
    let mut out = Map::new();
    out.insert("host".into(), Value::String(host));
    out.insert("port".into(), Value::from(port));
    out.insert("isIpv6".into(), Value::Bool(is_ipv6));
    out.insert("useTls".into(), Value::Bool(use_tls));
    if let Some(p) = password {
        out.insert("password".into(), Value::String(p));
    }
    Ok(Value::Object(out))
}

fn parse_relay_connection_uri(input: &str) -> Result<(Value, Option<String>), String> {
    let trimmed = crate::js_text::js_trim(input);
    let mut uri = trimmed.to_string();
    if let Some(idx) = trimmed.find("#connect=") {
        let rest = &trimmed[idx + "#connect=".len()..];
        uri = percent_decode(rest).ok_or_else(|| "Invalid relay connection URI".to_string())?;
    }
    let url = parse_simple_url(&uri).map_err(|_| "Invalid relay connection URI".to_string())?;
    if url.protocol != "relay:"
        || url.hostname.is_empty()
        || url.port.is_empty()
        || !url.username.is_empty()
        || !url.password.is_empty()
    {
        return Err("Invalid relay connection URI".to_string());
    }
    let path_no_slash = url.pathname.strip_prefix('/').unwrap_or(&url.pathname);
    let server_id = percent_decode(path_no_slash)
        .ok_or_else(|| "Relay connection URI requires a server id and key".to_string())?;
    let key = get_query_param(&url.search, "key");
    if server_id.is_empty()
        || key.as_deref().map(|k| k.is_empty()).unwrap_or(true)
        || server_id.contains('/')
    {
        return Err("Relay connection URI requires a server id and key".to_string());
    }
    let endpoint = normalize_host_port(&url_host_string(&url))?;
    let password = get_query_param(&url.search, "password").filter(|s| !s.is_empty());
    let security = get_query_param(&url.search, "security");
    if let Some(s) = &security {
        if s != "protected" {
            return Err("Relay connection URI has an unsupported security mode".to_string());
        }
    }
    let mut relay = Map::new();
    relay.insert("endpoint".into(), Value::String(endpoint));
    relay.insert(
        "useTls".into(),
        Value::Bool(get_query_param(&url.search, "ssl").as_deref() == Some("true")),
    );
    let mut offer = Map::new();
    offer.insert("v".into(), Value::from(2));
    offer.insert("serverId".into(), Value::String(server_id));
    offer.insert("daemonPublicKeyB64".into(), Value::String(key.unwrap()));
    offer.insert("relay".into(), Value::Object(relay));
    if security.is_some() {
        offer.insert(
            "minimumSecurityMode".into(),
            Value::String("protected".into()),
        );
    }
    Ok((Value::Object(offer), password))
}

fn build_relay_websocket_url(
    endpoint: &str,
    server_id: &str,
    use_tls: bool,
) -> Result<String, String> {
    let p = crate::daemon_endpoints::parse_host_port(endpoint)?;
    let protocol = if use_tls { "wss" } else { "ws" };
    let host_part = if p.is_ipv6 {
        format!("[{}]", p.host)
    } else {
        p.host.clone()
    };
    let enc = encode_query_value(server_id);
    Ok(format!(
        "{protocol}://{host_part}:{}/ws?serverId={enc}&role=client&v=2",
        p.port
    ))
}

fn encode_query_value(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            b' ' => out.push('+'),
            _ => out.push_str(&format!("%{:02X}", b)),
        }
    }
    out
}

fn encode_uri_component(s: &str) -> String {
    // JS encodeURIComponent
    fn enc_byte(b: u8) -> bool {
        matches!(b, b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'!' | b'~' | b'\'' | b'(' | b')')
    }
    let mut out = String::new();
    for b in s.bytes() {
        if enc_byte(b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{:02X}", b));
        }
    }
    out
}

pub fn parse_host_target(input: &str) -> Result<Value, String> {
    parse_inner(input).map_err(|_| invalid())
}

fn parse_inner(input: &str) -> Result<Value, String> {
    let trimmed = crate::js_text::js_trim(input);
    if trimmed.is_empty() {
        return Err("empty".into());
    }
    let input = trimmed;
    if input.starts_with("ssh://") {
        return ssh_target(input);
    }
    if input.starts_with("relay://") || input.contains("#connect=") {
        let (offer, password) = parse_relay_connection_uri(input)?;
        return relay_target(&offer, password);
    }
    let offer_opt = parse_connection_offer_from_url(input)?;
    if let Some(offer) = offer_opt {
        return relay_target(&offer, None);
    }
    if input.starts_with("unix://")
        || input.starts_with("pipe://")
        || input.starts_with('/')
        || input.starts_with('~')
        || input.starts_with("\\\\.\\pipe\\")
    {
        let socket_path = if let Some(s) = input.strip_prefix("unix://") {
            s
        } else if let Some(s) = input.strip_prefix("pipe://") {
            s
        } else {
            input
        };
        if socket_path.is_empty() || socket_path == "~" {
            return Err("empty socket".into());
        }
        let pipe = input.starts_with("pipe://") || input.starts_with("\\\\.\\pipe\\");
        let url = if pipe {
            "ws://localhost/ws".to_string()
        } else {
            format!("ws+unix://{}:/ws", socket_path)
        };
        let description = format!("{}://{}", if pipe { "pipe" } else { "unix" }, socket_path);
        return Ok(json!({
            "kind": "socket",
            "url": url,
            "socketPath": socket_path,
            "description": description,
        }));
    }
    if input.starts_with("tcp://") {
        return tcp_target(input);
    }
    if starts_with_ws(input) {
        return websocket_target(input);
    }
    let bare = if input.bytes().all(|b| b.is_ascii_digit()) && !input.is_empty() {
        format!("127.0.0.1:{input}")
    } else {
        input.to_string()
    };
    let endpoint = validated_endpoint(&bare)?;
    let url = build_daemon_ws(&endpoint, false)?;
    Ok(json!({"kind":"socket","url":url,"description":format!("tcp://{endpoint}")}))
}

fn starts_with_ws(input: &str) -> bool {
    input.starts_with("ws://") || input.starts_with("wss://")
}

fn relay_target(offer: &Value, password: Option<String>) -> Result<Value, String> {
    let endpoint_raw = offer
        .get("relay")
        .and_then(|r| r.get("endpoint"))
        .and_then(Value::as_str)
        .ok_or_else(|| "missing relay endpoint".to_string())?
        .to_string();
    let endpoint = validated_endpoint(&endpoint_raw)?;
    let server_id = offer
        .get("serverId")
        .and_then(Value::as_str)
        .ok_or_else(|| "missing serverId".to_string())?
        .to_string();
    let use_tls = offer
        .get("relay")
        .and_then(|r| r.get("useTls"))
        .and_then(Value::as_bool)
        .unwrap_or_else(|| should_use_tls_for_default_hosted_relay(&endpoint_raw));
    let url = build_relay_websocket_url(&endpoint, &server_id, use_tls)?;
    let mut out = Map::new();
    out.insert("kind".into(), Value::String("socket".into()));
    out.insert("url".into(), Value::String(url));
    out.insert("offer".into(), offer.clone());
    if let Some(p) = password {
        out.insert("password".into(), Value::String(p));
    }
    out.insert(
        "description".into(),
        Value::String(format!(
            "relay://{}/{}",
            endpoint,
            encode_uri_component(&server_id)
        )),
    );
    Ok(Value::Object(out))
}

fn tcp_target(input: &str) -> Result<Value, String> {
    let uri = parse_simple_url(input)?;
    if !uri.pathname.is_empty() && uri.pathname != "/" {
        return Err("Unexpected TCP path".into());
    }
    if !uri.hash.is_empty() {
        return Err("Unexpected TCP fragment".into());
    }
    let parts = parse_connection_uri(input)?;
    let host_str = parts
        .get("host")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let port = parts.get("port").cloned().unwrap_or_else(|| json!(0));
    let is_ipv6 = parts
        .get("isIpv6")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let endpoint_src = format!(
        "{}:{}",
        if is_ipv6 {
            format!("[{}]", host_str)
        } else {
            host_str.clone()
        },
        port
    );
    let endpoint = validated_endpoint(&endpoint_src)?;
    let use_tls = parts
        .get("useTls")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let url = build_daemon_ws(&endpoint, use_tls)?;
    let mut out = Map::new();
    out.insert("kind".into(), Value::String("socket".into()));
    out.insert("url".into(), Value::String(url));
    if let Some(p) = parts.get("password").and_then(Value::as_str) {
        out.insert("password".into(), Value::String(p.to_string()));
    }
    out.insert(
        "description".into(),
        Value::String(format!("tcp://{}", endpoint)),
    );
    Ok(Value::Object(out))
}

fn websocket_target(input: &str) -> Result<Value, String> {
    let mut url_parts = parse_simple_url(input)?;
    if url_parts.hostname.is_empty()
        || !url_parts.username.is_empty()
        || !url_parts.password.is_empty()
        || !url_parts.hash.is_empty()
    {
        return Err("invalid url".into());
    }
    let password = get_query_param(&url_parts.search, "password");
    if url_parts.pathname == "/" || url_parts.pathname.is_empty() {
        url_parts.pathname = "/ws".into();
    }
    url_parts.search = search_without_password(&url_parts);
    let full = build_url_string(&url_parts);
    let origin = url_origin(&url_parts);
    let mut out = Map::new();
    out.insert("kind".into(), Value::String("socket".into()));
    out.insert("url".into(), Value::String(full));
    if let Some(p) = password {
        out.insert("password".into(), Value::String(p));
    }
    out.insert("description".into(), Value::String(origin));
    Ok(Value::Object(out))
}

fn ssh_target(input: &str) -> Result<Value, String> {
    let mut uri = parse_simple_url(input)?;
    let all_pw = get_query_param_all(&uri.search, "password");
    if all_pw.len() > 1 {
        return Err("Duplicate daemon password".into());
    }
    let password = get_query_param(&uri.search, "password").filter(|s| !s.is_empty());
    // TS: delete password param, keep username, then parseSshTransportUri(uri.toString()).
    uri.search = {
        let kept: Vec<(String, String)> = parse_query(&uri.search)
            .into_iter()
            .filter(|(k, _)| k != "password")
            .collect();
        if kept.is_empty() {
            String::new()
        } else {
            let mut s = String::from("?");
            for (i, (k, v)) in kept.iter().enumerate() {
                if i > 0 {
                    s.push('&');
                }
                s.push_str(&encode_query_value(&k));
                s.push('=');
                s.push_str(&encode_query_value(&v));
            }
            s
        }
    };
    let cleaned = build_url_string(&uri);
    let ssh = parse_ssh_transport_uri(&cleaned)?;
    // Description uses hostname (no userinfo) like TS uri.hostname.
    let hostname = uri.hostname.clone();
    let ssh_port = ssh.get("sshPort").cloned();
    let daemon_port = ssh
        .get("daemonPort")
        .cloned()
        .unwrap_or_else(|| json!(6767));
    let mut description = format!("ssh://{hostname}");
    if let Some(p) = ssh_port {
        description.push_str(&format!(":{}", p));
    }
    description.push_str(&format!(" (daemon port {})", daemon_port));
    let mut out = Map::new();
    out.insert("kind".into(), Value::String("ssh".into()));
    out.insert("ssh".into(), ssh);
    if let Some(p) = password {
        out.insert("password".into(), Value::String(p));
    }
    out.insert("description".into(), Value::String(description));
    Ok(Value::Object(out))
}

pub fn local_listen_of_host_target(target: &Value) -> Option<String> {
    if target.get("kind").and_then(Value::as_str) != Some("socket") {
        return None;
    }
    if target.get("offer").map(|v| !v.is_null()).unwrap_or(false) {
        return None;
    }
    if let Some(sp) = target.get("socketPath").and_then(Value::as_str) {
        let url = target.get("url").and_then(Value::as_str).unwrap_or("");
        let scheme = if url.starts_with("ws+unix:") {
            "unix"
        } else {
            "pipe"
        };
        return Some(format!("{scheme}://{sp}"));
    }
    let url_str = target.get("url").and_then(Value::as_str)?;
    // URL parse; if fails -> TS throws; here we have Result? mirror Option None approx? Callers pass valid targets from parse_host_target.
    // ponytail: return None for unparseable stored values instead of throwing.
    let Ok(u) = parse_simple_url(url_str) else {
        return None;
    };
    let port = if !u.port.is_empty() {
        u.port
    } else if u.protocol == "wss:" {
        "443".to_string()
    } else {
        "80".to_string()
    };
    Some(format!("{}:{}", u.hostname, port))
}

// JSON string boundary helpers (napi seam)
pub fn parse_host_target_json(input: &str) -> Result<String, String> {
    let v = parse_host_target(input)?;
    Ok(serde_json::to_string(&v).unwrap_or_default())
}

pub fn local_listen_of_host_target_json(target_json: &str) -> Option<String> {
    let v: Value = serde_json::from_str(target_json).ok()?;
    local_listen_of_host_target(&v)
}

// helper alias used in tests
pub fn _parse_offer_check(payload: &Value) -> Result<Value, String> {
    parse_connection_offer(payload)
}
