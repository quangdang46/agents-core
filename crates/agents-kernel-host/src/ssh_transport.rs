//! Port of `packages/protocol/src/ssh-transport.ts` pure helpers.
//! openSSH spawn / socket wiring remains TS-side.

use serde_json::{json, Map, Value};

pub const DEFAULT_SSH_DAEMON_PORT: i64 = 6767;

pub fn validate_port(value: &Value, label: &str) -> Result<i64, String> {
    let port = match value {
        Value::Number(n) => n
            .as_f64()
            .ok_or_else(|| format!("{label} must be between 1 and 65535"))?,
        Value::String(s) => s
            .trim()
            .parse::<f64>()
            .map_err(|_| format!("{label} must be between 1 and 65535"))?,
        _ => return Err(format!("{label} must be between 1 and 65535")),
    };
    if port.fract() != 0.0 || port < 1.0 || port > 65535.0 {
        return Err(format!("{label} must be between 1 and 65535"));
    }
    Ok(port as i64)
}

pub fn validate_ssh_host(host: &str) -> Result<String, String> {
    let normalized = host.trim();
    if normalized.is_empty() {
        return Err("SSH host is required".to_string());
    }
    if normalized.chars().any(|c| c.is_whitespace()) || normalized.starts_with('-') {
        return Err("SSH host is invalid".to_string());
    }
    Ok(normalized.to_string())
}

fn parse_simple_uri(value: &str) -> Option<ParsedUri> {
    // returns None => invalid URI (caller throws "Invalid SSH host URI"` style)
    let lower = value.to_ascii_lowercase();
    if !lower.starts_with("ssh:") {
        return None;
    }
    // require ssh://authority where authority may be empty?
    let rest = if lower.starts_with("ssh://") {
        &value[6..]
    } else {
        return None;
    };
    let mut auth_end = rest.len();
    let mut pathname = String::new();
    let mut search = String::new();
    let mut hash = String::new();
    let mut idx = 0usize;
    let bytes = rest.as_bytes();
    while idx < bytes.len() {
        let c = bytes[idx] as char;
        if c == '/' || c == '?' || c == '#' {
            auth_end = idx;
            break;
        }
        idx += 1;
    }
    let authority = &rest[..auth_end];
    let suffix = &rest[auth_end..];
    // pathname
    let mut cur = suffix;
    if cur.starts_with('/') {
        let endp = cur.find(|c| c == '?' || c == '#').unwrap_or(cur.len());
        pathname = cur[..endp].to_string();
        cur = &cur[endp..];
    }
    if cur.starts_with('?') {
        let endq = cur.find('#').unwrap_or(cur.len());
        search = cur[..endq].to_string();
        cur = &cur[endq..];
    }
    if cur.starts_with('#') {
        hash = cur.to_string();
    }
    // authority: [userinfo@]host[:portrazil]
    let (userinfo, hostport) = match authority.rfind('@') {
        Some(i) => (authority[..i].to_string(), authority[i + 1..].to_string()),
        None => (String::new(), authority.to_string()),
    };
    // password in userinfo?
    let has_password = userinfo.contains(':');
    let username = if has_password {
        userinfo.split(':').next().unwrap_or("").to_string()
    } else {
        userinfo.clone()
    };
    // host/port with IPv6 brackets
    let (host_raw, port_str) = if hostport.starts_with('[') {
        let rb = hostport.find(']')?;
        // JS URL.hostname keeps brackets for IPv6 ("[::1]")
        let host = hostport[..=rb].to_string();
        let restp = &hostport[rb + 1..];
        if restp.is_empty() {
            (host, None)
        } else if restp.starts_with(':') {
            (host, Some(restp[1..].to_string()))
        } else {
            return None;
        }
    } else {
        match hostport.rfind(':') {
            Some(i) => (
                hostport[..i].to_string(),
                Some(hostport[i + 1..].to_string()),
            ),
            None => (hostport.clone(), None),
        }
    };
    let _ = pathname.clone();
    Some(ParsedUri {
        hostname: host_raw,
        port_str,
        username_encoded: username,
        has_password,
        pathname,
        search,
        hash,
    })
}

struct ParsedUri {
    hostname: String,
    port_str: Option<String>,
    username_encoded: String,
    has_password: bool,
    pathname: String,
    search: String,
    hash: String,
}

pub fn parse_ssh_transport_uri(value: &str) -> Result<Value, String> {
    let parsed = parse_simple_uri(value).ok_or_else(|| "Invalid SSH host URI".to_string())?;
    if parsed.has_password || (parsed.pathname != "" && parsed.pathname != "/") {
        return Err("Invalid SSH host URI".to_string());
    }
    if !parsed.hash.is_empty() {
        return Err("SSH host URI does not support fragments".to_string());
    }
    // query daemonPort only
    let mut daemon_ports: Vec<String> = Vec::new();
    if parsed.search.len() > 1 {
        for part in parsed.search[1..].split('&') {
            if part.is_empty() {
                continue;
            }
            let (k, v) = match part.find('=') {
                Some(i) => (&part[..i], &part[i + 1..]),
                None => (part, ""),
            };
            if k != "daemonPort" {
                return Err(format!("Unsupported SSH host option: {k}"));
            }
            daemon_ports.push(percent_decode_plus(v));
        }
    }
    if daemon_ports.len() > 1 {
        return Err("daemonPort may only be specified once".to_string());
    }
    // hostname brackets strip per TS
    let host_inner = if parsed.hostname.starts_with('[') && parsed.hostname.ends_with(']') {
        parsed.hostname[1..parsed.hostname.len() - 1].to_string()
    } else {
        parsed.hostname.clone()
    };
    let hostname_validated = validate_ssh_host(&host_inner)?;
    let username =
        percent_decode(&parsed.username_encoded).unwrap_or_else(|| parsed.username_encoded.clone());
    let host = if username.is_empty() {
        hostname_validated
    } else {
        validate_ssh_host(&format!("{username}@{hostname_validated}"))?
    };
    let mut out = Map::new();
    out.insert("host".to_string(), Value::String(host));
    if let Some(p) = &parsed.port_str {
        if !p.is_empty() {
            let n = validate_port(&Value::String(p.clone()), "SSH port")?;
            out.insert("sshPort".to_string(), Value::from(n));
        }
    }
    let daemon_port = if daemon_ports.is_empty() {
        DEFAULT_SSH_DAEMON_PORT
    } else {
        validate_port(&Value::String(daemon_ports[0].clone()), "Daemon port")?
    };
    out.insert("daemonPort".to_string(), Value::from(daemon_port));
    Ok(Value::Object(out))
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
            let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).ok()?;
            let v = u8::from_str_radix(hex, 16).ok()?;
            out.push(v);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

fn percent_decode_plus(s: &str) -> String {
    if s.contains('+') {
        percent_decode(&s.replace('+', " ")).unwrap_or_else(|| s.to_string())
    } else {
        s.to_string()
    }
}

pub fn percent_encode_component(s: &str) -> String {
    // encodeURIComponent
    let mut out = String::new();
    for &b in s.as_bytes() {
        let c = b as char;
        if c.is_ascii_alphanumeric() || "-_.!~*'()".contains(c) {
            out.push(c);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

pub fn serialize_ssh_transport_uri(target: &Value) -> Result<String, String> {
    let host_raw = target.get("host").and_then(Value::as_str).unwrap_or("");
    let host = validate_ssh_host(host_raw)?;
    let (user, hostname_with_brackets) = match host.rfind('@') {
        Some(i) => (host[..i].to_string(), host[i + 1..].to_string()),
        None => (String::new(), host.clone()),
    };
    let hostname = {
        if hostname_with_brackets.starts_with('[')
            && hostname_with_brackets.ends_with(']')
            && hostname_with_brackets.len() >= 2
        {
            hostname_with_brackets[1..hostname_with_brackets.len() - 1].to_string()
        } else {
            hostname_with_brackets.clone()
        }
    };
    let ssh_port = match target.get("sshPort") {
        Some(v) if !v.is_null() => format!(":{}", validate_port(v, "SSH port")?),
        _ => String::new(),
    };
    let daemon_port = match target.get("daemonPort") {
        Some(v) if !v.is_null() => validate_port(v, "Daemon port")?,
        _ => DEFAULT_SSH_DAEMON_PORT,
    };
    let query = if daemon_port == DEFAULT_SSH_DAEMON_PORT {
        String::new()
    } else {
        format!("?daemonPort={daemon_port}")
    };
    let user_part = if user.is_empty() {
        String::new()
    } else {
        format!("{}@", percent_encode_component(&user))
    };
    let host_part = if hostname.contains(':') {
        format!("[{hostname}]")
    } else {
        hostname
    };
    Ok(format!("ssh://{user_part}{host_part}{ssh_port}{query}"))
}

pub fn build_ssh_tunnel_args(target: &Value) -> Result<Vec<String>, String> {
    let host_raw = target.get("host").and_then(Value::as_str).unwrap_or("");
    let host = validate_ssh_host(host_raw)?;
    let daemon_port_val = target
        .get("daemonPort")
        .cloned()
        .unwrap_or(Value::from(DEFAULT_SSH_DAEMON_PORT));
    let daemon_port = validate_port(&daemon_port_val, "Daemon port")?;
    let mut args: Vec<String> = vec![
        "-T".to_string(),
        "-o".to_string(),
        "BatchMode=yes".to_string(),
        "-o".to_string(),
        "ConnectTimeout=10".to_string(),
        "-o".to_string(),
        "ClearAllForwardings=yes".to_string(),
        "-o".to_string(),
        "ExitOnForwardFailure=yes".to_string(),
    ];
    if let Some(v) = target.get("sshPort") {
        if !v.is_null() {
            let p = validate_port(v, "SSH port")?;
            args.push("-p".to_string());
            args.push(p.to_string());
        }
    }
    args.push("-W".to_string());
    args.push(format!("127.0.0.1:{daemon_port}"));
    args.push(host);
    Ok(args)
}

pub fn ssh_transport_target_json(target: &Value) -> Value {
    json!(target)
}
