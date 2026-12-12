//! Port of `packages/protocol/src/git-remote.ts`.
//!
//! Pure remote-URL parsing: transports, host/path extraction, GitHub
//! identity, and the forge cloud-host helpers. The forge `cloudHosts`
//! table is copied from `packages/protocol/src/forge-manifest.ts`
//! (`forgejo` has none); keep the two in sync when a forge gains hosts.
//!
//! Parity notes (no `url` crate — the WHATWG parser is hand-rolled):
//! - The TS scp branch mirrors `/^[^@]+@([^:]+):(.+)$/u`: user part up to
//!   the first `@`, host up to the first `:` after it, path is the rest.
//!   JS `.` excludes line terminators, so an scp path containing one does
//!   not match (and the URL fallback then fails too, matching TS).
//! - The URL branch mirrors the WHATWG parsing the TS `new URL()` relies
//!   on for the inputs git remotes actually take: scheme lowercasing,
//!   tabs/newlines stripped anywhere, backslash-as-slash for the special
//!   schemes (http/https), last-`@` userinfo split, bracketed IPv6 kept
//!   verbatim (brackets included, lowercased), port validation with
//!   leading-zero normalization and the >65535 rejection, percent-decoded
//!   host and pathname (invalid sequences/UTF-8 reject, like
//!   `decodeURIComponent`), and dot-segment resolution including the
//!   `%2e` spellings.
//! - Known divergences on pathological inputs the TS accepts: extra
//!   leading slashes after the scheme (`https:///host/...` collapses in
//!   WHATWG), IDNA/punycode hostnames, and IPv6 compression
//!   (`[0:0:...:1]` stays uncompressed here). None occur in real remotes.
//! - `normalize_host` / `normalize_remote_path` mirror JS `trim()`
//!   (whitespace set + U+FEFF), hence the explicit predicate below.

/// One parsed git remote (TS `GitRemoteLocation`). `port` is the explicit
/// non-default port as a string, or `None` for default-port/scp remotes;
/// it is omitted from JSON when `None`, matching TS `undefined`.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct GitRemoteLocation {
    pub transport: String,
    pub host: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<String>,
    pub path: String,
}

/// `owner/name` split of a GitHub remote path (TS `GitHubRemoteIdentity`).
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct GitHubRemoteIdentity {
    pub owner: String,
    pub name: String,
    pub repo: String,
}

const GITHUB_HOSTS: [&str; 2] = ["github.com", "ssh.github.com"];

fn forge_cloud_hosts(forge: &str) -> &'static [&'static str] {
    match forge {
        "github" => &["github.com", "ssh.github.com"],
        "gitlab" => &["gitlab.com"],
        "gitea" => &["gitea.com"],
        "codeberg" => &["codeberg.org"],
        _ => &[],
    }
}

/// JS `String.prototype.trim()` whitespace set (White_Space + U+FEFF).
fn is_js_whitespace(c: char) -> bool {
    matches!(
        c,
        '\t' | '\n' | '\x0B' | '\x0C' | '\r' | ' ' | '\u{00A0}' | '\u{1680}' | '\u{2000}'
            ..='\u{200A}'
                | '\u{2028}'
                | '\u{2029}'
                | '\u{202F}'
                | '\u{205F}'
                | '\u{3000}'
                | '\u{FEFF}'
    )
}

fn js_trim(s: &str) -> &str {
    s.trim_matches(is_js_whitespace)
}

fn transport_for_protocol(protocol: &str) -> Option<&'static str> {
    match protocol {
        "https:" => Some("https"),
        "http:" => Some("http"),
        "ssh:" => Some("ssh"),
        _ => None,
    }
}

fn default_port_for_protocol(protocol: &str) -> Option<&'static str> {
    match protocol {
        "https:" => Some("443"),
        "http:" => Some("80"),
        "ssh:" => Some("22"),
        _ => None,
    }
}

pub fn parse_git_remote_location(remote_url: &str) -> Option<GitRemoteLocation> {
    let trimmed = js_trim(remote_url);
    if trimmed.is_empty() {
        return None;
    }

    // scp form has no scheme. Testing it first would match
    // `ssh://git@host:22/x` and swallow the port into the path.
    if !trimmed.contains("://") {
        return parse_scp_location(trimmed);
    }

    parse_url_location(trimmed)
}

/// Mirrors `/^[^@]+@([^:]+):(.+)$/u` (see module header).
fn parse_scp_location(trimmed: &str) -> Option<GitRemoteLocation> {
    let at = trimmed.find('@')?;
    if at == 0 {
        return None;
    }
    let after_at = &trimmed[at + 1..];
    let colon = after_at.find(':')?;
    if colon == 0 {
        return None;
    }
    let path_raw = &after_at[colon + 1..];
    if path_raw.is_empty()
        || path_raw
            .chars()
            .any(|c| matches!(c, '\n' | '\r' | '\u{2028}' | '\u{2029}'))
    {
        return None;
    }
    let host = normalize_host(&after_at[..colon]);
    if !is_valid_remote_host(&host) {
        return None;
    }
    let path = normalize_remote_path(path_raw)?;
    Some(GitRemoteLocation {
        transport: "scp".to_string(),
        host,
        port: None,
        path,
    })
}

fn parse_url_location(trimmed: &str) -> Option<GitRemoteLocation> {
    // WHATWG URL parsing strips ASCII tab/newline from the input.
    let cleaned: String = trimmed
        .chars()
        .filter(|c| !matches!(c, '\t' | '\n' | '\r'))
        .collect();
    let scheme_end = cleaned.find("://")?;
    let scheme_raw = &cleaned[..scheme_end];
    let mut scheme_bytes = scheme_raw.bytes();
    let first = scheme_bytes.next()?;
    if !first.is_ascii_alphabetic()
        || !scheme_bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
    {
        return None;
    }
    let protocol = format!("{}:", scheme_raw.to_ascii_lowercase());
    let transport = transport_for_protocol(&protocol)?;

    let rest = &cleaned[scheme_end + 3..];
    // http/https are WHATWG "special" schemes: backslash counts as slash.
    let rest_owned: String;
    let rest = if protocol == "http:" || protocol == "https:" {
        rest_owned = rest.replace('\\', "/");
        &rest_owned
    } else {
        rest
    };

    let authority_end = rest
        .find(|c| c == '/' || c == '?' || c == '#')
        .unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    // Pathname is empty unless the authority is followed by `/...`.
    let raw_path = if rest[authority_end..].starts_with('/') {
        let after = &rest[authority_end..];
        let path_end = after.find(|c| c == '?' || c == '#').unwrap_or(after.len());
        &after[..path_end]
    } else {
        ""
    };

    let decoded_path = percent_decode(&resolve_dot_segments(raw_path))?;
    let path = normalize_remote_path(&decoded_path)?;

    // Userinfo ends at the last `@` in the authority.
    let host_port = match authority.rfind('@') {
        Some(at) => &authority[at + 1..],
        None => authority,
    };
    let (host_raw, port) = parse_host_port(host_port)?;
    // URL percent-decodes the host before IDNA; bracketed IPv6 is exempt.
    let host_decoded = if host_raw.starts_with('[') {
        host_raw.to_string()
    } else {
        percent_decode(host_raw)?
    };
    let host = normalize_host(&host_decoded);
    // URL already validates bracketed IPv6 literals. Keep the brackets.
    if !host.starts_with('[') && !is_valid_remote_host(&host) {
        return None;
    }

    let port = port.filter(|p| Some(p.as_str()) != default_port_for_protocol(&protocol));
    Some(GitRemoteLocation {
        transport: transport.to_string(),
        host,
        port,
        path,
    })
}

/// Splits `host[:port]`, validating brackets and the port the way the
/// WHATWG parser does (empty port = no port, digits only, <= 65535,
/// leading zeros normalized away). Returns the host slice (brackets
/// included for IPv6) and the normalized port string.
fn parse_host_port(host_port: &str) -> Option<(&str, Option<String>)> {
    if let Some(inner) = host_port.strip_prefix('[') {
        let close = inner.find(']')?;
        let literal = &inner[..close];
        // Minimal IPv6-literal validation: URL rejects anything that is
        // not a bracketed IP literal; real remotes only ever carry a
        // canonical `[::1]`-style literal here.
        if literal.is_empty()
            || !literal.contains(':')
            || !literal
                .bytes()
                .all(|b| b.is_ascii_hexdigit() || matches!(b, b':' | b'.' | b'%'))
        {
            return None;
        }
        let host = &host_port[..close + 2];
        let tail = &host_port[close + 2..];
        if tail.is_empty() {
            return Some((host, None));
        }
        let port = tail.strip_prefix(':')?;
        return Some((host, parse_port(port)?));
    }
    match host_port.find(':') {
        None => Some((host_port, None)),
        Some(i) => Some((&host_port[..i], parse_port(&host_port[i + 1..])?)),
    }
}

fn parse_port(port: &str) -> Option<Option<String>> {
    if port.is_empty() {
        return Some(None);
    }
    if !port.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let stripped = port.trim_start_matches('0');
    let value: u64 = if stripped.is_empty() {
        0
    } else {
        stripped.parse().ok()?
    };
    if value > 65535 {
        return None;
    }
    Some(Some(value.to_string()))
}

/// WHATWG dot-segment resolution on the raw (still percent-encoded)
/// pathname: `.` segments drop out, `..` pops one segment, and the
/// `%2e` spellings count as dots. A trailing dot segment leaves a
/// trailing slash.
fn resolve_dot_segments(path: &str) -> String {
    if !path.starts_with('/') {
        return path.to_string();
    }
    let segments: Vec<&str> = path.split('/').collect();
    let last = segments.len() - 1;
    let mut out: Vec<&str> = Vec::new();
    for (i, segment) in segments.iter().enumerate().skip(1) {
        let lower = segment.to_ascii_lowercase();
        if matches!(lower.as_str(), ".." | ".%2e" | "%2e." | "%2e%2e") {
            out.pop();
            if i == last {
                out.push("");
            }
        } else if matches!(lower.as_str(), "." | "%2e") {
            if i == last {
                out.push("");
            }
        } else {
            out.push(segment);
        }
    }
    let mut resolved = String::from("/");
    resolved.push_str(&out.join("/"));
    resolved
}

/// Strict percent-decoding like `decodeURIComponent`: malformed `%`
/// escapes or non-UTF-8 results are errors.
fn percent_decode(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return None;
            }
            let hi = hex_value(bytes[i + 1])?;
            let lo = hex_value(bytes[i + 2])?;
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

fn hex_value(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

pub fn parse_git_hub_remote_url(remote_url: &str) -> Option<GitHubRemoteIdentity> {
    let location = parse_git_remote_location(remote_url)?;
    if !is_git_hub_host(&location.host) {
        return None;
    }
    parse_git_hub_remote_identity(&location.path)
}

/// Whether `repo` is already a complete git remote (a URL or scp-like
/// address) rather than `owner/repo` shorthand.
pub fn is_complete_git_remote(repo: &str) -> bool {
    parse_git_remote_location(repo).is_some()
}

pub fn parse_git_hub_remote_identity(path: &str) -> Option<GitHubRemoteIdentity> {
    let segments: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    if segments.len() != 2 {
        return None;
    }
    let owner = segments[0];
    let name = segments[1];
    Some(GitHubRemoteIdentity {
        owner: owner.to_string(),
        name: name.to_string(),
        repo: format!("{owner}/{name}"),
    })
}

pub fn is_git_hub_host(host: &str) -> bool {
    GITHUB_HOSTS.contains(&host)
}

pub fn normalize_host(host: &str) -> String {
    js_trim(host).trim_end_matches('.').to_lowercase()
}

/// Whether `host` is one of the forge's public cloud hosts, SSH aliases
/// included.
pub fn is_forge_cloud_host(forge: &str, host: &str) -> bool {
    let normalized = normalize_host(host);
    forge_cloud_hosts(forge)
        .iter()
        .any(|cloud| normalize_host(cloud) == normalized)
}

/// Web host for a remote host of `forge`. A cloud SSH alias maps to the
/// forge's web host (`cloudHosts[0]`); any other host is returned as is.
pub fn forge_web_host(forge: &str, host: &str) -> String {
    let normalized = normalize_host(host);
    if !is_forge_cloud_host(forge, &normalized) {
        return normalized;
    }
    match forge_cloud_hosts(forge).first() {
        Some(first) => normalize_host(first),
        None => normalized,
    }
}

fn normalize_remote_path(path: &str) -> Option<String> {
    let trimmed = js_trim(path).trim_matches('/');
    let normalized = match trimmed.strip_suffix(".git") {
        Some(stripped) => stripped,
        None => trimmed,
    };
    if normalized.is_empty() {
        None
    } else {
        Some(normalized.to_string())
    }
}

/// Mirrors `/^[a-z0-9](?:[a-z0-9._-]*[a-z0-9])?$/` — the host is already
/// lowercased by `normalize_host` at both call sites. The regex only
/// pins the first/last chars; a hyphen *can* sit before a trailing dot
/// group (`bad-.com` passes), so interior chars are unrestricted beyond
/// the class.
fn is_valid_remote_host(host: &str) -> bool {
    let bytes = host.as_bytes();
    if bytes.is_empty() {
        return false;
    }
    let alnum = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    if !alnum(bytes[0]) {
        return false;
    }
    if bytes.len() == 1 {
        return true;
    }
    alnum(bytes[bytes.len() - 1])
        && bytes
            .iter()
            .all(|&b| alnum(b) || matches!(b, b'.' | b'_' | b'-'))
}
