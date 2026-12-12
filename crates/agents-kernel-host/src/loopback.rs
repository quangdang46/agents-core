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
//! - the hub origin allowlist (`agents-kernel-hub`) accepts exactly
//!   `localhost` / `127.0.0.1` / `[::1]` for plain-`http` hub origins
//!   and must not widen to `*.localhost` or 127/8;
//! - the workspace service-env default (`agents-kernel-workspace`)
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
