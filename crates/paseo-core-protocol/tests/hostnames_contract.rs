//! Mirrors packages/server/src/server/hostnames.test.ts (the `.test.ts`
//! beside the `@agentcore/configuration` re-export) plus edge vectors for
//! Host-header parsing, pattern matching, de-duplication, and env parsing.

use paseo_core_protocol::hostnames::{
    is_hostname_allowed, merge_hostnames, parse_hostnames_env, HostnamesConfig,
};
use serde_json::json;

fn list(patterns: &[&str]) -> HostnamesConfig {
    HostnamesConfig::List(patterns.iter().map(|p| p.to_string()).collect())
}

#[test]
fn allows_localhost_by_default() {
    assert!(is_hostname_allowed(
        Some("localhost:6767"),
        &HostnamesConfig::Undefined
    ));
}

#[test]
fn allows_subdomains_of_localhost_by_default() {
    assert!(is_hostname_allowed(
        Some("foo.localhost:6767"),
        &HostnamesConfig::Undefined
    ));
}

#[test]
fn allows_ip_addresses_by_default() {
    assert!(is_hostname_allowed(
        Some("127.0.0.1:6767"),
        &HostnamesConfig::Undefined
    ));
    assert!(is_hostname_allowed(
        Some("[::1]:6767"),
        &HostnamesConfig::Undefined
    ));
}

#[test]
fn rejects_non_default_hosts_without_allowlist() {
    assert!(!is_hostname_allowed(
        Some("evil.com:6767"),
        &HostnamesConfig::Undefined
    ));
}

#[test]
fn allows_any_host_when_true() {
    assert!(is_hostname_allowed(
        Some("evil.com:6767"),
        &HostnamesConfig::True
    ));
}

#[test]
fn supports_leading_dot_patterns() {
    let hostnames = list(&[".example.com"]);
    assert!(is_hostname_allowed(Some("example.com:6767"), &hostnames));
    assert!(is_hostname_allowed(
        Some("foo.example.com:6767"),
        &hostnames
    ));
    assert!(is_hostname_allowed(
        Some("foo.bar.example.com:6767"),
        &hostnames
    ));
    assert!(!is_hostname_allowed(
        Some("notexample.com:6767"),
        &hostnames
    ));
}

#[test]
fn merges_arrays_with_dedupe_and_true_short_circuit() {
    assert_eq!(
        merge_hostnames(&[list(&["a"]), list(&["a", "b"])]),
        list(&["a", "b"])
    );
    assert_eq!(
        merge_hostnames(&[list(&["a"]), HostnamesConfig::True, list(&["b"])]),
        HostnamesConfig::True
    );
}

#[test]
fn parses_env_values() {
    assert_eq!(parse_hostnames_env(None), HostnamesConfig::Undefined);
    assert_eq!(parse_hostnames_env(Some("")), HostnamesConfig::Undefined);
    assert_eq!(parse_hostnames_env(Some("true")), HostnamesConfig::True);
    assert_eq!(
        parse_hostnames_env(Some("localhost,.example.com")),
        list(&["localhost", ".example.com"])
    );
}

#[test]
fn host_header_parsing_edges() {
    // Empty / whitespace-only / missing headers never match, even with true.
    assert!(!is_hostname_allowed(None, &HostnamesConfig::True));
    assert!(!is_hostname_allowed(Some(""), &HostnamesConfig::True));
    assert!(!is_hostname_allowed(Some("   "), &HostnamesConfig::True));
    // Unterminated bracket.
    assert!(!is_hostname_allowed(
        Some("[::1"),
        &HostnamesConfig::Undefined
    ));
    // Bracketed host without a port.
    assert!(is_hostname_allowed(
        Some("[::1]"),
        &HostnamesConfig::Undefined
    ));
    // Bare IPv6 without brackets is cut at the first colon in TS.
    assert!(!is_hostname_allowed(
        Some("::1"),
        &HostnamesConfig::Undefined
    ));
    // Port-less hostname.
    assert!(is_hostname_allowed(
        Some("localhost"),
        &HostnamesConfig::Undefined
    ));
    // Leading/trailing whitespace on the header is trimmed.
    assert!(is_hostname_allowed(
        Some("  localhost:6767  "),
        &HostnamesConfig::Undefined
    ));
    // A host header that is only a port parses to the empty hostname, which
    // TS's `!hostname` guard rejects before the `true` gate is reached.
    assert!(!is_hostname_allowed(
        Some(":6767"),
        &HostnamesConfig::Undefined
    ));
    assert!(!is_hostname_allowed(Some(":6767"), &HostnamesConfig::True));
    assert!(!is_hostname_allowed(
        Some(":6767"),
        &list(&[".example.com"])
    ));
}

#[test]
fn hostname_matching_is_case_and_whitespace_insensitive() {
    assert!(is_hostname_allowed(
        Some("LOCALHOST:6767"),
        &HostnamesConfig::Undefined
    ));
    assert!(is_hostname_allowed(
        Some("Foo.LocalHost:6767"),
        &HostnamesConfig::Undefined
    ));
    assert!(is_hostname_allowed(
        Some("EXAMPLE.COM:6767"),
        &list(&[".example.com"])
    ));
    assert!(is_hostname_allowed(
        Some("example.com:6767"),
        &list(&[" .Example.COM "])
    ));
    // Empty/blank patterns never match.
    assert!(!is_hostname_allowed(Some("example.com:6767"), &list(&[""])));
    assert!(!is_hostname_allowed(
        Some("example.com:6767"),
        &list(&["   "])
    ));
    // A bare "." pattern has no base and never matches.
    assert!(!is_hostname_allowed(
        Some("example.com:6767"),
        &list(&["."])
    ));
    // Exact (non-dot) pattern must match the whole hostname.
    assert!(is_hostname_allowed(Some("myhost:6767"), &list(&["myhost"])));
    assert!(!is_hostname_allowed(
        Some("sub.myhost:6767"),
        &list(&["myhost"])
    ));
    // Empty allowlist behaves like undefined (defaults only).
    assert!(is_hostname_allowed(Some("localhost:6767"), &list(&[])));
    assert!(!is_hostname_allowed(Some("evil.com:6767"), &list(&[])));
}

#[test]
fn ip_detection_mirrors_node_net_isip() {
    // Accepted bare IPs (defaults allow them without any pattern).
    for host in [
        "0.0.0.0",
        "[::ffff:127.0.0.1]:6767",
        "[fe80::1%lo0]:6767",
        "[::]:6767",
    ] {
        assert!(
            is_hostname_allowed(Some(host), &HostnamesConfig::Undefined),
            "expected default-allowed IP: {host}"
        );
    }
    // Node rejects these; they fall through to the pattern check and miss.
    // "::" is a valid IP for net.isIP but, unbracketed, header parsing cuts
    // it to the empty hostname first, so it is rejected before the IP check.
    for host in [
        "010.0.0.1",
        "1.2.3.04",
        "256.1.1.1",
        "127.1",
        "0177.0.0.1",
        "[::ffff:010.0.0.1]:6767",
        "[fe80::1%]:6767",
        "::",
    ] {
        assert!(
            !is_hostname_allowed(Some(host), &HostnamesConfig::Undefined),
            "expected rejected non-IP: {host}"
        );
    }
}

#[test]
fn merge_trims_drops_empties_and_keeps_order() {
    assert_eq!(merge_hostnames(&[]), list(&[]));
    assert_eq!(
        merge_hostnames(&[
            HostnamesConfig::Undefined,
            list(&[" a ", "", "b"]),
            list(&["a", " "])
        ]),
        list(&["a", "b"])
    );
    // Case is preserved by merge (only matching lowercases).
    assert_eq!(merge_hostnames(&[list(&["A", "a"])]), list(&["A", "a"]));
}

#[test]
fn parse_env_edges() {
    assert_eq!(parse_hostnames_env(Some("   ")), HostnamesConfig::Undefined);
    assert_eq!(parse_hostnames_env(Some(" TRUE ")), HostnamesConfig::True);
    assert_eq!(parse_hostnames_env(Some("True")), HostnamesConfig::True);
    assert_eq!(parse_hostnames_env(Some("truex")), list(&["truex"]));
    assert_eq!(parse_hostnames_env(Some("a,,b,")), list(&["a", "b"]));
    assert_eq!(
        parse_hostnames_env(Some(" a , .b.com ")),
        list(&["a", ".b.com"])
    );
    // A lone separator yields an empty (but present) list, not undefined.
    assert_eq!(parse_hostnames_env(Some(",")), list(&[]));
}

#[test]
fn hostnames_config_json_round_trip() {
    assert_eq!(
        HostnamesConfig::from_json(&json!(true)),
        HostnamesConfig::True
    );
    assert_eq!(
        HostnamesConfig::from_json(&json!(["a", "b"])),
        list(&["a", "b"])
    );
    assert_eq!(
        HostnamesConfig::from_json(&json!(null)),
        HostnamesConfig::Undefined
    );
    assert_eq!(HostnamesConfig::True.to_json(), json!(true));
    assert_eq!(HostnamesConfig::Undefined.to_json(), json!(null));
    assert_eq!(list(&["a"]).to_json(), json!(["a"]));
}
