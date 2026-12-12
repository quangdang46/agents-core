//! Port of `formatPairingInstructions` from
//! `packages/cli/src/output/pairing.ts`.
//!
//! `redactConnectionUri` leans on the WHATWG `URL` parser; this module
//! implements the subset of that parser the redaction path can observe:
//! scheme/host lowercasing for special schemes, default-port dropping,
//! dot-segment resolution, and the path/query/fragment percent-encode
//! sets. On `password` presence the whole query is re-serialized with
//! the `URLSearchParams` form encoder, matching `set()` semantics
//! (first position kept, later duplicates dropped).

use agents_kernel_js::js_text::js_len;

/// Strip SGR sequences (`ESC [ [0-9;]* m`) — the TS `ANSI_PATTERN`.
fn strip_sgr(s: &str) -> String {
    let bytes: Vec<char> = s.chars().collect();
    let mut out = String::with_capacity(s.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == '\u{1b}' && i + 1 < bytes.len() && bytes[i + 1] == '[' {
            let mut j = i + 2;
            while j < bytes.len() && (bytes[j].is_ascii_digit() || bytes[j] == ';') {
                j += 1;
            }
            if j < bytes.len() && bytes[j] == 'm' {
                i = j + 1;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    out
}

/// `visibleWidth(qr)`: longest line length in UTF-16 code units after
/// SGR stripping. `qr` is non-empty here, so the split always yields a line.
fn visible_width(qr: &str) -> usize {
    strip_sgr(qr).split('\n').map(js_len).max().unwrap_or(0)
}

/// `formatQr(qr, columns)`.
fn format_qr(qr: Option<&str>, columns: Option<i64>) -> String {
    let Some(qr) = qr.filter(|q| !q.is_empty()) else {
        return "QR code is unavailable. Use the pairing link below.".to_string();
    };
    let Some(columns) = columns else {
        return "QR code not shown because terminal width could not be detected.".to_string();
    };
    let width = visible_width(qr) as i64;
    if columns <= width {
        return format!(
            "QR code not shown. Resize the terminal to at least {} columns, then run this command again.",
            width + 1
        );
    }
    qr.to_string()
}

const SPECIAL_PORTS: &[(&str, u16)] = &[
    ("http", 80),
    ("https", 443),
    ("ws", 80),
    ("wss", 443),
    ("ftp", 21),
];

fn is_special(scheme: &str) -> bool {
    SPECIAL_PORTS.iter().any(|(s, _)| *s == scheme) || scheme == "file"
}

/// Percent-encode with the given extra encode set (on top of C0 controls,
/// space, `"`, `<`, `>`, backtick per the relevant WHATWG set). Existing
/// `%XX` escapes pass through untouched (callers only see raw input here
/// where `%` is a valid URL code point).
fn pct_encode(s: &str, extra: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        let u = c as u32;
        let encode = u <= 0x1f
            || c == ' '
            || c == '"'
            || c == '<'
            || c == '>'
            || c == '`'
            || extra.contains(c);
        if encode {
            let mut buf = [0u8; 4];
            for b in c.encode_utf8(&mut buf).bytes() {
                out.push_str(&format!("%{b:02X}"));
            }
        } else {
            out.push(c);
        }
    }
    out
}

fn encode_path(path: &str, special: bool) -> String {
    // Backslash is a valid path char for non-special schemes and a
    // separator for special ones (normalized away before this is called).
    if special {
        pct_encode(path, "'")
    } else {
        pct_encode(path, "")
    }
}

fn encode_query(query: &str, special: bool) -> String {
    if special {
        pct_encode(query, "'")
    } else {
        pct_encode(query, "")
    }
}

fn encode_fragment(fragment: &str) -> String {
    pct_encode(fragment, "")
}

/// WHATWG dot-segment resolution over `/`-split segments.
fn resolve_dot_segments(path: &str) -> String {
    if path.is_empty() {
        return String::new();
    }
    let absolute = path.starts_with('/');
    let trailing_slash = path.ends_with('/') || path.ends_with("/.") || path.ends_with("/..");
    let mut segments: Vec<&str> = Vec::new();
    for seg in path.split('/') {
        match seg {
            "." => {}
            ".." => {
                segments.pop();
            }
            _ => segments.push(seg),
        }
    }
    let mut joined = segments.join("/");
    if absolute && !joined.starts_with('/') {
        joined = format!("/{joined}");
    }
    if trailing_slash && !joined.ends_with('/') {
        joined.push('/');
    }
    if joined.is_empty() && absolute {
        "/".to_string()
    } else {
        joined
    }
}

fn pct_decode_form(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len()
                && (bytes[i + 1] as char).is_ascii_hexdigit()
                && (bytes[i + 2] as char).is_ascii_hexdigit() =>
            {
                let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or("0");
                out.push(u8::from_str_radix(hex, 16).unwrap_or(0));
                i += 3;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// `application/x-www-form-urlencoded` serializer (URLSearchParams).
fn form_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for &b in s.as_bytes() {
        match b {
            b' ' => out.push('+'),
            b'*' | b'-' | b'.' | b'_' | b'0'..=b'9' | b'A'..=b'Z' | b'a'..=b'z' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// Re-serialize `query` with every `password` value set to `[redacted]`
/// (URLSearchParams.set semantics). Returns None when no `password`
/// parameter exists.
fn redact_query(query: &str) -> Option<String> {
    let mut pairs: Vec<(String, String)> = Vec::new();
    for part in query.split('&') {
        if part.is_empty() {
            continue;
        }
        let (name, value) = match part.find('=') {
            Some(idx) => (&part[..idx], &part[idx + 1..]),
            None => (part, ""),
        };
        pairs.push((pct_decode_form(name), pct_decode_form(value)));
    }
    if !pairs.iter().any(|(n, _)| n == "password") {
        return None;
    }
    let mut out_pairs: Vec<(String, String)> = Vec::new();
    let mut replaced = false;
    for (name, value) in pairs {
        if name == "password" {
            if !replaced {
                out_pairs.push((name, "[redacted]".to_string()));
                replaced = true;
            }
            // later duplicates dropped, like URLSearchParams.set
        } else {
            out_pairs.push((name, value));
        }
    }
    Some(
        out_pairs
            .iter()
            .map(|(n, v)| format!("{}={}", form_encode(n), form_encode(v)))
            .collect::<Vec<_>>()
            .join("&"),
    )
}

fn is_forbidden_host_code_point(c: char) -> bool {
    matches!(
        c,
        '\0' | '\t'
            | '\n'
            | '\r'
            | ' '
            | '#'
            | '/'
            | ':'
            | '<'
            | '>'
            | '?'
            | '@'
            | '['
            | '\\'
            | ']'
            | '^'
            | '|'
    ) || (c as u32) < 0x20
}

/// Minimal WHATWG URL subset sufficient for `redactConnectionUri`:
/// returns the serialized URL, or None on parse failure.
fn parse_and_serialize(raw: &str) -> Option<(String, Option<String>)> {
    // Strip tabs/newlines; trim leading/trailing C0-or-space.
    let cleaned: String = raw
        .chars()
        .filter(|c| !matches!(c, '\t' | '\n' | '\r'))
        .collect();
    let input = cleaned.trim_matches(|c: char| (c as u32) <= 0x20);
    // Scheme: ALPHA *( ALPHA / DIGIT / "+" / "-" / "." ) followed by ":".
    let mut scheme_end = None;
    for (idx, c) in input.char_indices() {
        if c == ':' {
            scheme_end = Some(idx);
            break;
        }
        let ok = if idx == 0 {
            c.is_ascii_alphabetic()
        } else {
            c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.')
        };
        if !ok {
            return None;
        }
    }
    let scheme_end = scheme_end?;
    let scheme = input[..scheme_end].to_ascii_lowercase();
    let mut rest = &input[scheme_end + 1..];
    let special = is_special(&scheme);
    let mut out = format!("{scheme}:");
    let mut query: Option<String> = None;

    // Split fragment first, then query (fragment chars never re-enter query).
    let mut fragment: Option<String> = None;
    if let Some(idx) = rest.find('#') {
        fragment = Some(rest[idx + 1..].to_string());
        rest = &rest[..idx];
    }
    if let Some(idx) = rest.find('?') {
        query = Some(rest[idx + 1..].to_string());
        rest = &rest[..idx];
    }

    if let Some(authority_and_path) = rest.strip_prefix("//") {
        // Authority ends at the first "/" (or "\\" for special schemes).
        let auth_end = {
            let mut end = authority_and_path.len();
            for (i, c) in authority_and_path.char_indices() {
                if c == '/' || (special && c == '\\') {
                    end = i;
                    break;
                }
            }
            end
        };
        let authority = &authority_and_path[..auth_end];
        let mut path = &authority_and_path[auth_end..];
        if special {
            // backslash is a path separator for special schemes
            let owned;
            if path.contains('\\') {
                owned = path.replace('\\', "/");
                path = Box::leak(owned.into_boxed_str());
            }
        }
        // userinfo
        let (userinfo, hostport) = match authority.rfind('@') {
            Some(at) => (Some(&authority[..at]), &authority[at + 1..]),
            None => (None, authority),
        };
        // host/port (no IPv6 support needed for connection URIs; brackets
        // are forbidden host code points outside IPv6 literals, and a
        // bracketed literal without proper parsing would misclassify —
        // connection URIs in this codebase are DNS names).
        let (host, port_str) = match hostport.find(':') {
            Some(colon) => (&hostport[..colon], Some(&hostport[colon + 1..])),
            None => (hostport, None),
        };
        if special && host.is_empty() && scheme != "file" {
            return None;
        }
        if host.chars().any(is_forbidden_host_code_point) {
            return None;
        }
        let mut port: Option<u16> = None;
        if let Some(p) = port_str {
            if !p.is_empty() {
                if !p.chars().all(|c| c.is_ascii_digit()) {
                    return None;
                }
                let value: u32 = p.parse().ok()?;
                if value > 65535 {
                    return None;
                }
                port = Some(value as u16);
            }
        }
        if special {
            if let Some(default) = SPECIAL_PORTS
                .iter()
                .find(|(s, _)| *s == scheme)
                .map(|(_, p)| *p)
            {
                if port == Some(default) {
                    port = None;
                }
            }
        }
        out.push_str("//");
        if let Some(userinfo) = userinfo {
            out.push_str(&pct_encode(userinfo, ""));
            out.push('@');
        }
        if special {
            out.push_str(&host.to_ascii_lowercase());
        } else {
            out.push_str(host);
        }
        if let Some(port) = port {
            out.push_str(&format!(":{port}"));
        }
        if path.is_empty() && special {
            path = "/";
        }
        let resolved = resolve_dot_segments(path);
        out.push_str(&encode_path(&resolved, special));
    } else if special {
        // Special schemes require "//" (file tolerates a bare path).
        if scheme == "file" {
            let resolved = resolve_dot_segments(&rest.replace('\\', "/"));
            out.push_str(&encode_path(&resolved, true));
        } else {
            return None;
        }
    } else {
        // Opaque path: cannot-be-a-base URL.
        out.push_str(&encode_path(rest, false));
    }

    if let Some(q) = &query {
        out.push('?');
        out.push_str(&encode_query(q, special));
    }
    if let Some(f) = &fragment {
        out.push('#');
        out.push_str(&encode_fragment(f));
    }
    Some((out, query))
}

/// `redactConnectionUri(uri)`.
pub fn redact_connection_uri(uri: &str) -> String {
    let Some((serialized, query)) = parse_and_serialize(uri) else {
        return "Invalid connection URI".to_string();
    };
    let Some(query) = query else {
        return serialized;
    };
    let Some(redacted) = redact_query(&query) else {
        return serialized;
    };
    // Rebuild: serialized up to '?', then the re-serialized query, then any
    // fragment (which parse_and_serialize placed after the query).
    let qpos = serialized.find('?').unwrap_or(serialized.len());
    let head = &serialized[..qpos];
    let tail = match serialized[qpos..].find('#') {
        Some(idx) => &serialized[qpos + idx..],
        None => "",
    };
    format!("{head}?{redacted}{tail}")
}

/// `formatPairingInstructions({ url, qr, columns, connectionUri })`.
pub fn format_pairing_instructions(
    url: &str,
    qr: Option<&str>,
    columns: Option<i64>,
    connection_uri: Option<&str>,
) -> String {
    let mut out = format!(
        "\nScan to pair:\n{}\n\nPairing link:\n{url}",
        format_qr(qr, columns)
    );
    if let Some(uri) = connection_uri.filter(|u| !u.is_empty()) {
        out.push_str(&format!(
            "\n\nConnection URI:\n{}",
            redact_connection_uri(uri)
        ));
    }
    out.push_str(
        "\n\nTreat this pairing link like a password. Anyone with it can access this daemon.\n",
    );
    out
}
