//! Port of `packages/configuration/src/hostnames.ts` (re-exported by
//! `packages/server/src/server/hostnames.ts`).
//!
//! `HostnamesConfig` (`true | string[] | undefined`) crosses the napi
//! boundary as a JSON value: `true` stays `true`, an array stays an array of
//! strings, and `undefined`/`null`/absent all decode as [`HostnamesConfig::Undefined`]
//! (JS `undefined` arrives as `null` over JSON). The two functions that
//! return a `HostnamesConfig` encode `undefined` back as JSON `null`; the
//! TS harness normalizes both sides through a JSON round-trip, so `null`
//! compares equal there. Non-string array elements decode as empty strings,
//! matching the forgiving `String()`-free reads the other ports make of
//! opaque JSON; well-typed callers never produce them.
//!
//! `net.isIP` from the TS source is reimplemented as
//! [`std::net::IpAddr`] parsing plus Node's two deviations: a trailing
//! `%zone` suffix on an IPv6 literal (any non-empty, whitespace-free zone),
//! and rejection of leading-zero IPv4 components (already rejected by
//! Rust's parser except inside an IPv4-mapped IPv6 tail, which is checked
//! explicitly).

use agents_js::js_text::js_trim;
use serde_json::Value;
use std::borrow::Cow;
use std::collections::HashSet;
use std::net::IpAddr;

/// Bounds on a configured hostname pattern list. The list is
/// operator config (file/env/override), but it is consulted on
/// every handshake, so an oversized list must not turn each
/// handshake into an unbounded scan/normalize. 256 patterns of
/// at most 253 bytes (the DNS name length limit) is far beyond
/// any real allowlist; entries past the cap, and entries longer
/// than a DNS name, are dropped/ignored.
pub const MAX_HOSTNAME_PATTERNS: usize = 256;
pub const MAX_HOSTNAME_PATTERN_BYTES: usize = 253;

/// TS `HostnamesConfig`: `true | string[] | undefined`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HostnamesConfig {
    True,
    List(Vec<String>),
    Undefined,
}

impl HostnamesConfig {
    /// Decode the JSON form of a `HostnamesConfig`. Only JSON `true` is
    /// "allow any"; a JSON array is the pattern list; everything else
    /// (null/absent/undefined) is the default-only config.
    pub fn from_json(value: &Value) -> Self {
        match value {
            Value::Bool(true) => HostnamesConfig::True,
            Value::Array(items) => HostnamesConfig::List(
                items
                    .iter()
                    .filter_map(|item| item.as_str())
                    .filter(|item| {
                        let trimmed = js_trim(item);
                        !trimmed.is_empty() && trimmed.len() <= MAX_HOSTNAME_PATTERN_BYTES
                    })
                    .take(MAX_HOSTNAME_PATTERNS)
                    .map(str::to_string)
                    .collect(),
            ),
            _ => HostnamesConfig::Undefined,
        }
    }

    /// Encode back to JSON. `Undefined` becomes `null` (JSON has no
    /// `undefined`); the contract harness JSON-normalizes both sides.
    pub fn to_json(&self) -> Value {
        match self {
            HostnamesConfig::True => Value::Bool(true),
            HostnamesConfig::List(patterns) => {
                Value::Array(patterns.iter().map(|p| Value::String(p.clone())).collect())
            }
            HostnamesConfig::Undefined => Value::Null,
        }
    }
}

/// JS `String.prototype.toLowerCase` is locale-insensitive Unicode default
/// casing (final sigma, multi-char expansions); Rust `to_lowercase` applies
/// the same Unicode Default Case Conversion, so this is a direct port.
fn normalize_hostname(hostname: &str) -> Cow<'_, str> {
    let trimmed = js_trim(hostname);
    // Borrowed fast path: already lowercase (the common case for
    // both Host headers and configured patterns), so the
    // per-handshake check allocates nothing.
    if trimmed
        .chars()
        .all(|c| c.to_lowercase().eq(std::iter::once(c)))
    {
        Cow::Borrowed(trimmed)
    } else {
        Cow::Owned(trimmed.to_lowercase())
    }
}

fn parse_hostname_from_host_header(host_header: &str) -> Option<Cow<'_, str>> {
    let trimmed = js_trim(host_header);
    if trimmed.is_empty() {
        return None;
    }

    // IPv6 in brackets: [::1]:6767
    if let Some(rest) = trimmed.strip_prefix('[') {
        let end = rest.find(']')?;
        return Some(normalize_hostname(&rest[..end]));
    }

    // IPv4/hostname with optional port: localhost:6767
    let hostname = match trimmed.find(':') {
        Some(colon) => &trimmed[..colon],
        None => trimmed,
    };
    Some(normalize_hostname(hostname))
}

fn matches_hostname_pattern(hostname: &str, pattern: &str) -> bool {
    let normalized_pattern = normalize_hostname(pattern);
    if normalized_pattern.is_empty() || normalized_pattern.len() > MAX_HOSTNAME_PATTERN_BYTES {
        return false;
    }

    if let Some(base) = normalized_pattern.strip_prefix('.') {
        if base.is_empty() {
            return false;
        }
        // Suffix match without allocating ".{base}": the hostname
        // ends with the base and the byte before it is the dot.
        // `base` starts after an ASCII dot in a char-boundary
        // string and hostname is normalized the same way, so the
        // split point is a boundary whenever ends_with holds and
        // the preceding byte is ASCII '.'.
        return hostname == base
            || (hostname.len() > base.len()
                && hostname.ends_with(base)
                && hostname.as_bytes()[hostname.len() - base.len() - 1] == b'.');
    }

    hostname == normalized_pattern.as_ref()
}

/// Node `net.isIP(hostname) !== 0`. Rust's `IpAddr` parser already rejects
/// short forms (`127.1`), >4 components, out-of-range octets, and
/// leading-zero octets. Two Node deviations remain:
///
/// - IPv6 zone ids: Node accepts `fe80::1%lo0` (any non-empty zone without
///   whitespace); Rust's parser rejects them, so strip the zone and retry.
/// - IPv4-mapped IPv6 tails (`::ffff:127.0.0.1`): Rust parses these, but
///   accepts a leading-zero octet in the tail (`::ffff:010.0.0.1`) where
///   Node rejects it, so the tail is validated on its own first.
fn is_ip(hostname: &str) -> bool {
    let host = match hostname.split_once('%') {
        Some((addr, zone)) => {
            if zone.is_empty() || zone.chars().any(char::is_whitespace) {
                return false;
            }
            addr
        }
        None => hostname,
    };
    if let Some((_, tail)) = host.rsplit_once(':') {
        if tail.contains('.') && !is_ipv4_strict(tail) {
            return false;
        }
    }
    host.parse::<IpAddr>().is_ok()
}

/// Strict dotted-quad check with the leading-zero rule Node applies.
fn is_ipv4_strict(s: &str) -> bool {
    let mut components = s.split('.');
    let mut count = 0;
    for part in components.by_ref() {
        count += 1;
        if part.is_empty() || !part.bytes().all(|b| b.is_ascii_digit()) {
            return false;
        }
        if part.len() > 1 && part.starts_with('0') {
            return false;
        }
        if part.parse::<u32>().map_or(true, |n| n > 255) {
            return false;
        }
    }
    count == 4
}

fn is_default_allowed_hostname(hostname: &str) -> bool {
    // Vite-style defaults: localhost, *.localhost, and all IP addresses.
    if hostname == "localhost" {
        return true;
    }
    if hostname.ends_with(".localhost") {
        return true;
    }
    if is_ip(hostname) {
        return true;
    }
    false
}

/// Vite-style hostname allowlist check, adapted to raw Host headers.
///
/// Semantics:
/// - `hostnames === true` => allow any host.
/// - `hostnames === []` or `undefined` => allow localhost, *.localhost, and all IPs.
/// - `hostnames === ['.example.com', 'myhost']` => allow those *in addition* to defaults.
pub fn is_hostname_allowed(host_header: Option<&str>, hostnames: &HostnamesConfig) -> bool {
    // TS: `if (!hostname) return false` — both an unparseable header (null)
    // and an empty parsed hostname ("", e.g. a port-only header) reject.
    let Some(hostname) = host_header
        .and_then(parse_hostname_from_host_header)
        .filter(|hostname| !hostname.is_empty())
    else {
        return false;
    };

    if *hostnames == HostnamesConfig::True {
        return true;
    }

    // Defaults are always allowed.
    if is_default_allowed_hostname(&hostname) {
        return true;
    }

    let patterns: &[String] = match hostnames {
        HostnamesConfig::List(patterns) => patterns,
        _ => &[],
    };
    patterns
        .iter()
        .take(MAX_HOSTNAME_PATTERNS)
        .any(|pattern| matches_hostname_pattern(&hostname, pattern))
}

pub fn merge_hostnames(values: &[HostnamesConfig]) -> HostnamesConfig {
    // First-occurrence order (Array.from(new Set(...)) in TS),
    // deduped on the trimmed entry via a borrowed HashSet: no
    // clone-all pass and no quadratic scan. Capped at
    // MAX_HOSTNAME_PATTERNS kept entries; a `True` anywhere in
    // the inputs still wins even past the cap, so the scan
    // continues (enum check only) after the list fills.
    let mut deduped: Vec<String> = Vec::new();
    let mut seen: HashSet<&str> = HashSet::new();
    for value in values {
        match value {
            HostnamesConfig::True => return HostnamesConfig::True,
            HostnamesConfig::List(patterns) => {
                if deduped.len() >= MAX_HOSTNAME_PATTERNS {
                    continue;
                }
                for pattern in patterns {
                    if deduped.len() >= MAX_HOSTNAME_PATTERNS {
                        break;
                    }
                    let trimmed = js_trim(pattern);
                    if trimmed.is_empty() || trimmed.len() > MAX_HOSTNAME_PATTERN_BYTES {
                        continue;
                    }
                    if seen.insert(trimmed) {
                        deduped.push(trimmed.to_string());
                    }
                }
            }
            HostnamesConfig::Undefined => {}
        }
    }
    HostnamesConfig::List(deduped)
}

pub fn parse_hostnames_env(raw: Option<&str>) -> HostnamesConfig {
    let Some(raw) = raw else {
        return HostnamesConfig::Undefined;
    };
    let trimmed = js_trim(raw);
    if trimmed.is_empty() {
        return HostnamesConfig::Undefined;
    }
    if trimmed.to_lowercase() == "true" {
        return HostnamesConfig::True;
    }
    HostnamesConfig::List(
        trimmed
            .split(',')
            .map(js_trim)
            .filter(|s| !s.is_empty() && s.len() <= MAX_HOSTNAME_PATTERN_BYTES)
            .take(MAX_HOSTNAME_PATTERNS)
            .map(str::to_string)
            .collect(),
    )
}

/// A parsed `Origin` header value: `scheme://host[:port]`, normalized
/// (scheme and host lowercased, default port dropped). Browsers send
/// exactly this shape; anything else (`null`, a path, userinfo, a
/// fragment) is not an origin and parses as `None`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Origin {
    pub scheme: String,
    pub host: String,
    pub port: Option<u16>,
}

impl Origin {
    pub fn parse(raw: &str) -> Option<Origin> {
        let raw = js_trim(raw);
        let (scheme, rest) = raw.split_once("://")?;
        let scheme = scheme.to_ascii_lowercase();
        if scheme != "http" && scheme != "https" {
            return None;
        }
        if rest.is_empty() || rest.contains(['/', '?', '#', '@', ' ', '\t', '%']) {
            return None;
        }
        let (host, port) = if let Some(bracketed) = rest.strip_prefix('[') {
            let (addr, tail) = bracketed.split_once(']')?;
            let port = match tail {
                "" => None,
                _ => Some(tail.strip_prefix(':')?.parse::<u16>().ok()?),
            };
            (addr.to_ascii_lowercase(), port)
        } else {
            match rest.rsplit_once(':') {
                Some((host, port))
                    if !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()) =>
                {
                    (host.to_ascii_lowercase(), Some(port.parse::<u16>().ok()?))
                }
                _ => (rest.to_ascii_lowercase(), None),
            }
        };
        if host.is_empty() {
            return None;
        }
        let port = match (scheme.as_str(), port) {
            ("http", Some(80)) | ("https", Some(443)) => None,
            (_, port) => port,
        };
        Some(Origin { scheme, host, port })
    }

    /// Canonical serialized form, for exact-match allowlists.
    pub fn serialize(&self) -> String {
        let host = if self.host.contains(':') {
            format!("[{}]", self.host)
        } else {
            self.host.clone()
        };
        match self.port {
            Some(port) => format!("{}://{}:{}", self.scheme, host, port),
            None => format!("{}://{}", self.scheme, host),
        }
    }

    /// Loopback origin: `localhost`, `*.localhost`, or a loopback IP
    /// literal (IPv4-mapped IPv6 unwrapped; zone ids rejected — a
    /// browser origin never carries one).
    pub fn is_loopback(&self) -> bool {
        if self.host == "localhost" || self.host.ends_with(".localhost") {
            return true;
        }
        match self.host.parse::<IpAddr>() {
            Ok(ip) => crate::loopback::is_loopback_ip(ip),
            Err(_) => false,
        }
    }
}

/// Normalize a configured allowed-origin entry the same way incoming
/// origins are parsed. A trailing slash is tolerated in config;
/// entries that do not parse as origins never match.
pub fn normalize_allowed_origin(raw: &str) -> Option<String> {
    Origin::parse(raw.trim_end_matches('/')).map(|origin| origin.serialize())
}

#[cfg(test)]
mod bounded_tests {
    use super::*;

    fn list(patterns: Vec<String>) -> HostnamesConfig {
        HostnamesConfig::List(patterns)
    }

    #[test]
    fn merge_caps_dedupes_and_drops_oversized() {
        let mut patterns: Vec<String> = (0..300).map(|i| format!("h{i}.example")).collect();
        patterns.push("h0.example".to_string());
        patterns.push("x".repeat(MAX_HOSTNAME_PATTERN_BYTES + 1));
        patterns.push("  padded.example  ".to_string());
        let HostnamesConfig::List(merged) = merge_hostnames(&[list(patterns)]) else {
            panic!("list");
        };
        assert_eq!(merged.len(), MAX_HOSTNAME_PATTERNS);
        assert_eq!(merged[0], "h0.example");
        // Dedupe is on the trimmed entry, first occurrence wins,
        // and case variants stay distinct (contract behavior).
        assert_eq!(
            merge_hostnames(&[list(vec![
                " A.example ".into(),
                "A.example".into(),
                "a.example".into(),
                "y".repeat(MAX_HOSTNAME_PATTERN_BYTES + 1),
            ])]),
            list(vec!["A.example".into(), "a.example".into()])
        );
        // True past the cap still wins.
        let full: Vec<String> = (0..MAX_HOSTNAME_PATTERNS)
            .map(|i| format!("h{i}.example"))
            .collect();
        assert_eq!(
            merge_hostnames(&[list(full), HostnamesConfig::True]),
            HostnamesConfig::True
        );
    }

    #[test]
    fn parse_env_and_from_json_are_capped() {
        let raw = (0..300)
            .map(|i| format!("h{i}.example"))
            .collect::<Vec<_>>()
            .join(",");
        let HostnamesConfig::List(parsed) = parse_hostnames_env(Some(&raw)) else {
            panic!("list");
        };
        assert_eq!(parsed.len(), MAX_HOSTNAME_PATTERNS);
        let long = "x".repeat(MAX_HOSTNAME_PATTERN_BYTES + 1);
        assert_eq!(
            parse_hostnames_env(Some(&format!("{long},ok.example"))),
            list(vec!["ok.example".into()])
        );
        let json = serde_json::json!([long, "", 7, "ok.example"]);
        assert_eq!(
            HostnamesConfig::from_json(&json),
            list(vec!["ok.example".into()])
        );
    }

    #[test]
    fn is_allowed_ignores_past_cap_and_oversized_patterns() {
        let mut patterns: Vec<String> = (0..MAX_HOSTNAME_PATTERNS)
            .map(|i| format!("h{i}.example"))
            .collect();
        patterns.push("late.example".to_string());
        assert!(!is_hostname_allowed(
            Some("late.example:6767"),
            &list(patterns)
        ));
        let long = format!("{}.example", "x".repeat(MAX_HOSTNAME_PATTERN_BYTES));
        assert!(!is_hostname_allowed(
            Some(&format!("{long}:6767")),
            &list(vec![long])
        ));
        // Suffix patterns still match subdomains and the base.
        let suffix = list(vec![".Example.COM".into()]);
        assert!(is_hostname_allowed(Some("a.example.com"), &suffix));
        assert!(is_hostname_allowed(Some("example.com"), &suffix));
        assert!(!is_hostname_allowed(Some("badexample.com"), &suffix));
    }
}

#[cfg(test)]
mod origin_tests {
    use super::*;

    #[test]
    fn origin_parse_and_loopback() {
        for (raw, loopback) in [
            ("http://localhost:5173", true),
            ("https://foo.localhost", true),
            ("http://127.0.0.1:5173", true),
            ("http://127.0.0.2", true),
            ("http://[::1]:6767", true),
            ("http://[::ffff:127.0.0.1]", true),
            ("https://evil.example", false),
            ("http://192.168.1.5:6767", false),
            ("http://localhost.evil.example", false),
            ("http://evillocalhost", false),
        ] {
            let origin = Origin::parse(raw).unwrap_or_else(|| panic!("parse {raw}"));
            assert_eq!(origin.is_loopback(), loopback, "{raw}");
        }
        for raw in [
            "null",
            "",
            "evil.example",
            "ftp://localhost",
            "http://localhost/path",
            "http://user@localhost",
            "http://localhost:99999",
            "http://[fe80::1%25lo0]",
            "http://",
        ] {
            assert!(Origin::parse(raw).is_none(), "{raw}");
        }
        assert_eq!(
            Origin::parse("HTTPS://App.Example.COM:443")
                .unwrap()
                .serialize(),
            "https://app.example.com"
        );
        assert_eq!(
            normalize_allowed_origin("https://app.example.com/").as_deref(),
            Some("https://app.example.com")
        );
        assert_eq!(normalize_allowed_origin("not an origin"), None);
    }
}
