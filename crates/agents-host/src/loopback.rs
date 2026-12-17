//! Resolved-address loopback classification.
//!
//! This is the one loopback predicate for *addresses*: bind checks,
//! bound-address checks, and peer checks all classify the IP they
//! actually have, never a hostname string. The string policies that
//! look similar are deliberately separate and must not be unified
//! into this one:
//!
//! - the daemon's pre-bind host-string check (`localhost`,
//!   `*.localhost`, loopback IP literals) is an early-fail heuristic;
//!   the bound address classified here is the authoritative gate;
//! - the hub origin allowlist (`agents-hub`) accepts exactly
//!   `localhost` / `127.0.0.1` / `[::1]` for plain-`http` hub origins
//!   and must not widen to `*.localhost` or 127/8;
//! - the workspace service-env default (`agents-workspace`)
//!   treats "not configured" as loopback, which is a policy default,
//!   not a classification;
//! - the Host-header allowlist ([`crate::hostnames`]) accepts every
//!   IP literal, loopback or not, because IP literals cannot be
//!   DNS-rebound; it is not a loopback predicate at all.

use std::net::IpAddr;

/// Is this resolved address loopback? IPv4-mapped IPv6
/// (`::ffff:127.0.0.1`) counts by its embedded IPv4 address, matching
/// how the socket actually behaves on dual-stack listeners.
pub fn is_loopback_ip(ip: IpAddr) -> bool {
    let ip = match ip {
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => IpAddr::V6(v6),
        },
        v4 => v4,
    };
    ip.is_loopback()
}

/// Is the host in a `ws://`/`wss://` URL certainly loopback?
/// Strict on purpose: exactly `localhost` or a loopback IP
/// literal. `*.localhost` and other names are DNS answers, not
/// facts, so they do not count where a credential would ride
/// plaintext. Unparseable URLs are not loopback.
pub fn url_host_is_loopback(url: &str) -> bool {
    // Backslash is a path delimiter to WHATWG URL parsers and
    // tab/CR/LF are stripped by them: `ws://evil\\@127.0.0.1`
    // would classify by the loopback suffix while a real
    // parser connects to evil. Never loopback.
    if url.chars().any(|c| matches!(c, '\\' | '\t' | '\r' | '\n')) {
        return false;
    }
    let Some((_, rest)) = url.split_once("://") else {
        return false;
    };
    let authority = rest.split(['/', '\\', '?', '#']).next().unwrap_or("");
    let hostport = authority.rsplit('@').next().unwrap_or("");
    let host = if let Some(stripped) = hostport.strip_prefix('[') {
        match stripped.split_once(']') {
            Some((inside, _)) => inside,
            None => return false,
        }
    } else {
        hostport.split(':').next().unwrap_or("")
    };
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    match host.parse::<IpAddr>() {
        Ok(ip) => is_loopback_ip(ip),
        Err(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loopback_ip_matrix() {
        for raw in [
            "127.0.0.1",
            "127.0.0.2",
            "127.1.5.9",
            "::1",
            "::ffff:127.0.0.1",
            "::ffff:127.0.0.2",
        ] {
            assert!(is_loopback_ip(raw.parse().unwrap()), "{raw}");
        }
        for url in [
            "ws://127.0.0.1:6767/",
            "ws://127.5.0.9/",
            "ws://localhost:6767",
            "wss://LOCALHOST/",
            "ws://[::1]:6767/",
            "ws://[::ffff:127.0.0.1]/",
            "ws://user:pass@127.0.0.1:6767/",
        ] {
            assert!(url_host_is_loopback(url), "{url}");
        }
        for url in [
            "ws://192.168.1.5:6767/",
            "ws://example.com/",
            "ws://foo.localhost:6767/",
            "ws://127.0.0.1.evil.example/",
            "ws://user@evil.example@127.0.0.1.evil.example/",
            "ws://[::ffff:192.168.1.5]/",
            "ws://0.0.0.0/",
            "ws://evil.example\\@127.0.0.1/",
            "ws://127.0.0.1\\@evil.example/",
            "ws://evil.example\t@127.0.0.1/",
            "ws://127.0.0.1\r\n@evil.example/",
            "not-a-url",
            "ws:///path",
        ] {
            assert!(!url_host_is_loopback(url), "{url}");
        }
        for raw in [
            "0.0.0.0",
            "::",
            "192.168.1.5",
            "10.0.0.1",
            "8.8.8.8",
            "fe80::1",
            "::ffff:192.168.1.5",
            "::ffff:0.0.0.0",
        ] {
            assert!(!is_loopback_ip(raw.parse().unwrap()), "{raw}");
        }
    }
}
