//! Port of `packages/protocol/src/path-utils.ts`.
//!
//! Parity notes:
//! - The TS regexes are hand-rolled; no regex engine. JS `.` excludes line
//!   terminators (`\n`, `\r`, U+2028, U+2029) and `$` anchors only at end of
//!   input, so a `.*` capture matches only when its text is
//!   line-terminator-free (`no_line_terminators`).
//! - `trim()` uses the JS whitespace set (White_Space + U+FEFF), same
//!   predicate as `cron_expression` / `git_remote`.
//! - `decodeURIComponent` is hand-rolled: the percent-decoded bytes must be
//!   valid UTF-8, otherwise the original string is kept (TS try/catch).
//! - UNC `host`/`share`/`segments` compare via Unicode lowercase, mirroring
//!   JS `toLowerCase()`.
//! - `stripCwdPrefix`'s napi export already lives in the `tool-call-parsers`
//!   bindings; `strip_cwd_prefix` here is the canonical port.

use serde::{Deserialize, Serialize};

/// TS `ParsedLocalImagePath`. `parse_unc_path` returns this type narrowed
/// to the `Unc` variant (TS `Extract<..., { kind: "unc" }>`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum ParsedLocalImagePath {
    Drive {
        path: String,
    },
    Posix {
        path: String,
    },
    Relative {
        path: String,
    },
    Unc {
        host: String,
        share: String,
        segments: Vec<String>,
        canonical: String,
    },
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

fn is_line_terminator(c: char) -> bool {
    matches!(c, '\n' | '\r' | '\u{2028}' | '\u{2029}')
}

fn no_line_terminators(s: &str) -> bool {
    !s.chars().any(is_line_terminator)
}

fn is_sep_byte(b: u8) -> bool {
    b == b'/' || b == b'\\'
}

/// TS `/^[\\/]{2}\?[\\/]/` (the 4-byte extended-length prefix).
fn has_extended_prefix(value: &str) -> bool {
    let b = value.as_bytes();
    b.len() >= 4 && is_sep_byte(b[0]) && is_sep_byte(b[1]) && b[2] == b'?' && is_sep_byte(b[3])
}

fn starts_with_ascii_ignore_case(s: &str, prefix: &str) -> bool {
    s.len() >= prefix.len() && s.as_bytes()[..prefix.len()].eq_ignore_ascii_case(prefix.as_bytes())
}

/// TS `EXTENDED_LOCAL_DRIVE_PATH`
/// (`/^[\\/]{2}\?[\\/]([A-Za-z]:[\\/].*)$/`): the captured drive path.
fn extended_drive_capture(value: &str) -> Option<&str> {
    if !has_extended_prefix(value) {
        return None;
    }
    let rest = &value[4..];
    let b = rest.as_bytes();
    if b.len() < 3 || !b[0].is_ascii_alphabetic() || b[1] != b':' || !is_sep_byte(b[2]) {
        return None;
    }
    if !no_line_terminators(&rest[3..]) {
        return None;
    }
    Some(rest)
}

/// Shared UNC body after the leading separators:
/// `([^\\/]+)[\\/]([^\\/]+)(?:[\\/](.*))?$`. Returns `(host, share, rest)`
/// with `rest` empty when the optional group is absent. Host/share are
/// maximal non-separator runs (the regex cannot backtrack past a
/// separator), so exactly one separator is consumed between parts.
fn unc_body(body: &str) -> Option<(&str, &str, &str)> {
    let b = body.as_bytes();
    let host_end = b.iter().position(|&x| is_sep_byte(x)).unwrap_or(b.len());
    if host_end == 0 || host_end == b.len() {
        return None;
    }
    let share_start = host_end + 1;
    if share_start >= b.len() {
        return None;
    }
    let share_end = (share_start..b.len())
        .find(|&i| is_sep_byte(b[i]))
        .unwrap_or(b.len());
    if share_end == share_start {
        return None;
    }
    let rest = if share_end == b.len() {
        ""
    } else {
        &body[share_end + 1..]
    };
    if !no_line_terminators(rest) {
        return None;
    }
    Some((&body[..host_end], &body[share_start..share_end], rest))
}

fn build_unc(host: &str, share: &str, rest: &str) -> Option<ParsedLocalImagePath> {
    if host.is_empty() || share.is_empty() || host == "." || host == "?" {
        return None;
    }
    let mut segments: Vec<String> = Vec::new();
    for segment in rest.split(|c: char| c == '/' || c == '\\') {
        if segment.is_empty() || segment == "." {
            continue;
        }
        if segment == ".." {
            if segments.pop().is_none() {
                return None;
            }
            continue;
        }
        segments.push(segment.to_string());
    }
    let mut canonical = format!("\\\\{host}\\{share}");
    if !segments.is_empty() {
        canonical.push('\\');
        canonical.push_str(&segments.join("\\"));
    }
    Some(ParsedLocalImagePath::Unc {
        host: host.to_string(),
        share: share.to_string(),
        segments,
        canonical,
    })
}

fn unc_fields(candidate: &ParsedLocalImagePath) -> Option<(&str, &str, &[String])> {
    match candidate {
        ParsedLocalImagePath::Unc {
            host,
            share,
            segments,
            ..
        } => Some((host, share, segments)),
        _ => None,
    }
}

/// TS `[?#].*$` replacement: truncate at the first `?`/`#` whose tail to
/// end-of-input is line-terminator-free (the trailing `.*$` must match).
fn strip_query_fragment(s: &str) -> &str {
    for (i, c) in s.char_indices() {
        if (c == '?' || c == '#') && no_line_terminators(&s[i..]) {
            return &s[..i];
        }
    }
    s
}

fn hex_value(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// TS `decodeFileUriComponentOnce`: `decodeURIComponent` with the original
/// string kept on any malformed percent escape or invalid UTF-8.
fn decode_file_uri_component_once(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' => {
                if i + 2 >= bytes.len() {
                    return value.to_string();
                }
                match (hex_value(bytes[i + 1]), hex_value(bytes[i + 2])) {
                    (Some(hi), Some(lo)) => out.push(hi * 16 + lo),
                    _ => return value.to_string(),
                }
                i += 3;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8(out).unwrap_or_else(|_| value.to_string())
}

/// TS `stripCwdPrefix(filePath, cwd?)`.
pub fn strip_cwd_prefix(file_path: &str, cwd: Option<&str>) -> String {
    let Some(cwd) = cwd else {
        return file_path.to_string();
    };
    if cwd.is_empty() || file_path.is_empty() {
        return file_path.to_string();
    }
    let normalized_cwd = cwd.replace('\\', "/");
    let normalized_cwd = normalized_cwd.trim_end_matches('/');
    let normalized_path = file_path.replace('\\', "/");
    let prefix = format!("{normalized_cwd}/");
    if let Some(stripped) = normalized_path.strip_prefix(&prefix) {
        return stripped.to_string();
    }
    if normalized_path == normalized_cwd {
        return ".".to_string();
    }
    file_path.to_string()
}

/// TS `parseUncPath`: extended-UNC first, then plain UNC; extended local
/// drive paths and device-namespace hosts (`.`/`?`) are rejected, as are
/// `..` segments that would escape the share root.
pub fn parse_unc_path(value: &str) -> Option<ParsedLocalImagePath> {
    if extended_drive_capture(value).is_some() {
        return None;
    }

    if has_extended_prefix(value) {
        let after = &value[4..];
        let b = after.as_bytes();
        if b.len() >= 4 && b[..3].eq_ignore_ascii_case(b"UNC") && is_sep_byte(b[3]) {
            if let Some((host, share, rest)) = unc_body(&after[4..]) {
                // The extended regex matched; a host rejection here is
                // final (TS does not fall through to the plain pattern).
                return build_unc(host, share, rest);
            }
        }
    }

    let b = value.as_bytes();
    if b.len() >= 2 && is_sep_byte(b[0]) && is_sep_byte(b[1]) {
        let (host, share, rest) = unc_body(&value[2..])?;
        return build_unc(host, share, rest);
    }
    None
}

/// TS `isUncPathWithinRoot`: case-insensitive host/share compare, then a
/// segment-prefix check against the parsed `workspace_root`.
pub fn is_unc_path_within_root(
    candidate: &ParsedLocalImagePath,
    workspace_root: Option<&str>,
) -> bool {
    let Some(workspace_root) = workspace_root else {
        return false;
    };
    let trimmed_root = js_trim(workspace_root);
    if trimmed_root.is_empty() {
        return false;
    }
    let Some(root) = parse_unc_path(trimmed_root) else {
        return false;
    };
    let Some((candidate_host, candidate_share, candidate_segments)) = unc_fields(candidate) else {
        return false;
    };
    let Some((root_host, root_share, root_segments)) = unc_fields(&root) else {
        return false;
    };
    if candidate_host.to_lowercase() != root_host.to_lowercase()
        || candidate_share.to_lowercase() != root_share.to_lowercase()
    {
        return false;
    }
    if candidate_segments.len() < root_segments.len() {
        return false;
    }
    candidate_segments[..root_segments.len()]
        .iter()
        .zip(root_segments)
        .all(|(a, b)| a.to_lowercase() == b.to_lowercase())
}

/// TS `relativeUncPath`: the `/`-joined remainder segments inside the root,
/// `"."` at the root itself, or `None` (TS `null`) outside it.
pub fn relative_unc_path(candidate: &ParsedLocalImagePath, workspace_root: &str) -> Option<String> {
    if !is_unc_path_within_root(candidate, Some(workspace_root)) {
        return None;
    }
    let root = parse_unc_path(js_trim(workspace_root))?;
    let (_, _, candidate_segments) = unc_fields(candidate)?;
    let (_, _, root_segments) = unc_fields(&root)?;
    let remainder = &candidate_segments[root_segments.len()..];
    Some(if remainder.is_empty() {
        ".".to_string()
    } else {
        remainder.join("/")
    })
}

/// TS `stripLocalImageQueryAndFragment`: strip the `?query`/`#fragment`
/// suffix, preserving a leading `\\?\` extended-length prefix intact.
pub fn strip_local_image_query_and_fragment(source: &str) -> String {
    if has_extended_prefix(source) {
        format!("{}{}", &source[..4], strip_query_fragment(&source[4..]))
    } else {
        strip_query_fragment(source).to_string()
    }
}

/// TS `parseLocalImagePath`: parse a local filesystem image path or `file:`
/// URI into a normalized drive, POSIX, relative, or UNC path, rejecting
/// Win32 device namespace paths and malformed `file:` URIs.
pub fn parse_local_image_path(source: &str) -> Option<ParsedLocalImagePath> {
    let trimmed = js_trim(source);
    if trimmed.is_empty() {
        return None;
    }

    if starts_with_ascii_ignore_case(trimmed, "file:") {
        let without_query_or_fragment = strip_query_fragment(trimmed);
        if starts_with_ascii_ignore_case(without_query_or_fragment, "file:///") {
            let decoded = decode_file_uri_component_once(&without_query_or_fragment[7..]);
            let b = decoded.as_bytes();
            if b.len() >= 2 && b[0] == b'/' && is_sep_byte(b[1]) {
                let target: &str = if decoded.starts_with("/\\") {
                    &decoded[1..]
                } else {
                    &decoded[..]
                };
                return parse_unc_path(target);
            }
            // `/^\/([A-Za-z]:[\\/].*)$/` on the decoded string.
            if b.len() >= 4
                && b[0] == b'/'
                && b[1].is_ascii_alphabetic()
                && b[2] == b':'
                && is_sep_byte(b[3])
                && no_line_terminators(&decoded[4..])
            {
                return Some(ParsedLocalImagePath::Drive {
                    path: decoded[1..].replace('\\', "/"),
                });
            }
            return Some(ParsedLocalImagePath::Posix { path: decoded });
        }
        if starts_with_ascii_ignore_case(without_query_or_fragment, "file://") {
            let decoded = decode_file_uri_component_once(&without_query_or_fragment[7..]);
            return parse_unc_path(&format!("//{decoded}"));
        }
        return None;
    }

    if let Some(capture) = extended_drive_capture(trimmed) {
        return Some(ParsedLocalImagePath::Drive {
            path: capture.replace('\\', "/"),
        });
    }

    let b = trimmed.as_bytes();
    if b.len() >= 2 && is_sep_byte(b[0]) && is_sep_byte(b[1]) {
        return parse_unc_path(trimmed);
    }

    if b.len() >= 3 && b[0].is_ascii_alphabetic() && b[1] == b':' && is_sep_byte(b[2]) {
        return Some(ParsedLocalImagePath::Drive {
            path: trimmed.replace('\\', "/"),
        });
    }

    if trimmed.starts_with('/') {
        return Some(ParsedLocalImagePath::Posix {
            path: trimmed.to_string(),
        });
    }

    Some(ParsedLocalImagePath::Relative {
        path: trimmed.to_string(),
    })
}
