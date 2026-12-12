//! Port of pure host/port + connection-URI helpers
//! (`packages/protocol/src/daemon-endpoints.ts`).
//! WHATWG `URL` serialization differences (trailing `?`, default-port elision,
//! percent-encoding) are approximated for the tested grammars — see inline notes.

use serde_json::Value;

fn js_trim(s: &str) -> &str {
    crate::js_text::js_trim(s)
}

fn parse_port(port_str: &str, context: &str) -> Result<i64, String> {
    // JS Number(portStr): only decimal digits reach here (regex \d{1,5}).
    let port: i64 = port_str
        .parse()
        .map_err(|_| format!("{context}: port must be between 1 and 65535"))?;
    if !(1..=65535).contains(&port) {
        return Err(format!("{context}: port must be between 1 and 65535"));
    }
    Ok(port)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostPortParts {
    pub host: String,
    pub port: i64,
    pub is_ipv6: bool,
}

pub fn parse_host_port(input: &str) -> Result<HostPortParts, String> {
    let trimmed = js_trim(input);
    if trimmed.is_empty() {
        return Err("Host is required".to_string());
    }
    if let Some(rest) = trimmed.strip_prefix('[') {
        let Some(close) = rest.find(']') else {
            return Err("Invalid host:port (expected [::1]:6767)".to_string());
        };
        let host_raw = &rest[..close];
        let after = &rest[close + 1..];
        let Some(port_str) = after.strip_prefix(':') else {
            return Err("Invalid host:port (expected [::1]:6767)".to_string());
        };
        if port_str.is_empty()
            || port_str.len() > 5
            || !port_str.bytes().all(|b| b.is_ascii_digit())
        {
            return Err("Invalid host:port (expected [::1]:6767)".to_string());
        }
        let host = js_trim(host_raw);
        if host.is_empty() {
            return Err("Host is required".to_string());
        }
        return Ok(HostPortParts {
            host: host.to_string(),
            port: parse_port(port_str, "Invalid host:port")?,
            is_ipv6: true,
        });
    }
    let Some(colon) = trimmed.rfind(':') else {
        return Err("Invalid host:port (expected localhost:6767)".to_string());
    };
    let port_str = &trimmed[colon + 1..];
    if port_str.is_empty() || port_str.len() > 5 || !port_str.bytes().all(|b| b.is_ascii_digit()) {
        return Err("Invalid host:port (expected localhost:6767)".to_string());
    }
    let host = js_trim(&trimmed[..colon]);
    if host.is_empty() {
        return Err("Host is required".to_string());
    }
    Ok(HostPortParts {
        host: host.to_string(),
        port: parse_port(port_str, "Invalid host:port")?,
        is_ipv6: false,
    })
}

pub fn normalize_host_port(input: &str) -> Result<String, String> {
    let p = parse_host_port(input)?;
    Ok(normalize_from_parts(&p))
}

pub fn normalize_from_parts(p: &HostPortParts) -> String {
    if p.is_ipv6 {
        format!("[{}]:{}", p.host, p.port)
    } else {
        format!("{}:{}", p.host, p.port)
    }
}

pub fn normalize_relay_protocol_version(value: Option<&Value>) -> Result<String, String> {
    let fallback = "2";
    let Some(v) = value else {
        return Ok(fallback.to_string());
    };
    if v.is_null() {
        return Ok(fallback.to_string());
    }
    let s = match v {
        Value::String(s) => js_trim(s).to_string(),
        Value::Number(n) => n
            .as_f64()
            .map(|f| {
                if f == f.trunc() && f.abs() < 1e15 {
                    format!("{}", f as i64)
                } else {
                    f.to_string()
                }
            })
            .unwrap_or_default(),
        _ => String::new(),
    };
    if s.is_empty() {
        return Ok(fallback.to_string());
    }
    if s == "1" || s == "2" {
        Ok(s)
    } else {
        Err("Relay version must be \"1\" or \"2\"".to_string())
    }
}

pub fn normalize_loopback_to_localhost(endpoint: &str) -> Result<String, String> {
    let p = parse_host_port(endpoint)?;
    if p.host == "127.0.0.1" || (!p.is_ipv6 && p.host == "0.0.0.0") {
        return Ok(format!("localhost:{}", p.port));
    }
    if p.is_ipv6 && (p.host == "::1" || p.host == "::") {
        return Ok(format!("localhost:{}", p.port));
    }
    Ok(endpoint.to_string())
}

pub fn derive_label_from_endpoint(endpoint: &str) -> String {
    match parse_host_port(endpoint) {
        Ok(p) if !p.host.is_empty() => p.host,
        _ => "Unnamed Host".to_string(),
    }
}

pub fn build_daemon_websocket_url(endpoint: &str, use_tls: bool) -> Result<String, String> {
    let p = parse_host_port(endpoint)?;
    let protocol = if use_tls { "wss" } else { "ws" };
    let host_part = if p.is_ipv6 {
        format!("[{}]", p.host)
    } else {
        p.host.clone()
    };
    Ok(format!("{protocol}://{host_part}:{}/ws", p.port))
}

pub fn should_use_tls_for_default_hosted_relay(endpoint: &str) -> bool {
    match parse_host_port(endpoint) {
        Ok(p) => p.port == 443,
        Err(_) => false,
    }
}
