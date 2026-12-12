//! Port of `packages/cli/src/commands/hub/origin.ts` (origin normalization).

pub const INVALID_HUB_ORIGIN_MESSAGE: &str = "Hub URL must be an HTTPS origin without credentials, path, query, or hash. HTTP is allowed only for localhost, 127.0.0.1, or [::1].";

/// `normalizeHubOrigin`. Returns normalized origin string or `Err` with the
/// stable invalid-origin message.
pub fn normalize_hub_origin(value: &str) -> Result<String, String> {
    // URL parse (subset): scheme://host[:port] with no userinfo/path/query/hash.
    let (scheme, rest) = value.split_once("://").ok_or_else(invalid)?;
    let scheme = scheme.to_ascii_lowercase();
    if scheme != "http" && scheme != "https" {
        return Err(invalid());
    }
    if rest.is_empty()
        || rest.contains('@')
        || rest.contains('?')
        || rest.contains('#')
        || rest.chars().any(|c| c.is_whitespace())
    {
        return Err(invalid());
    }
    // Accept a single trailing "/" only (URL pathname "/"); reject deeper paths.
    let authority = if rest.contains('/') {
        let mut parts = rest.splitn(2, '/');
        let authority = parts.next().unwrap_or("");
        let tail = parts.next().unwrap_or("");
        if !tail.is_empty() {
            return Err(invalid());
        }
        authority
    } else {
        rest
    };
    let (hostname, port) = parse_authority(authority)?;
    let hostname_normalized = hostname.to_ascii_lowercase();
    if scheme == "http" && !is_loopback_hostname(&hostname_normalized) {
        return Err(invalid());
    }
    let host = match port {
        Some(port) => format!("{hostname_normalized}:{port}"),
        None => hostname_normalized,
    };
    Ok(format!("{scheme}://{host}"))
}

fn parse_authority(authority: &str) -> Result<(String, Option<u16>), String> {
    if authority.starts_with('[') {
        let end = authority.find(']').ok_or_else(invalid)?;
        let host = &authority[1..end];
        if host.is_empty() || host.contains('[') || host.contains(']') {
            return Err(invalid());
        }
        let after = &authority[end + 1..];
        if after.is_empty() {
            return Ok((format!("[{host}]"), None));
        }
        let port = after.strip_prefix(':').ok_or_else(invalid)?;
        let port = parse_port(port)?;
        return Ok((format!("[{host}]"), Some(port)));
    }
    if authority.matches(':').count() > 1 {
        // Unbracketed IPv6 or malformed.
        return Err(invalid());
    }
    if let Some((host, port)) = authority.rsplit_once(':') {
        if host.is_empty() {
            return Err(invalid());
        }
        let port = parse_port(port)?;
        return Ok((host.to_string(), Some(port)));
    }
    if authority.is_empty() {
        return Err(invalid());
    }
    Ok((authority.to_string(), None))
}

fn parse_port(port: &str) -> Result<u16, String> {
    if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid());
    }
    port.parse::<u16>().map_err(|_| invalid())
}

fn is_loopback_hostname(hostname: &str) -> bool {
    matches!(hostname, "localhost" | "127.0.0.1" | "[::1]")
}

fn invalid() -> String {
    INVALID_HUB_ORIGIN_MESSAGE.to_string()
}
