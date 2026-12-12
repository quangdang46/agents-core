//! Port of `projectDirNameFromCwd` from
//! `packages/server/src/server/agent/agent-storage.ts`.
//!
//! The TS implementation uses `path.win32.parse` on every platform so that
//! persisted agent directories are stable across hosts. This port replicates
//! the win32 root extraction (drive letters, UNC roots, Unix roots) plus the
//! sanitization rules exactly:
//!
//! - `root` is sliced off; trailing separators are stripped from the rest.
//! - The root is sanitized by replacing runs of `:`, `\`, `/` with `-`, then
//!   trimming leading/trailing `-`; a non-empty sanitized root becomes a
//!   `"<root>-"` prefix.
//! - With no remaining path, the result is the sanitized root or `"root"`.
//! - Otherwise separator runs in the remainder collapse to single `-`.
//!
//! No napi binding is provided for this unit: `agent-storage.ts` is
//! server-internal persistence, not part of the `@agentcore/protocol`
//! surface, and the Rust core will call this directly once it owns storage.

fn is_separator(byte: u8) -> bool {
    byte == b'\\' || byte == b'/'
}

/// Length of the `path.win32.parse(cwd).root` prefix, in bytes.
///
/// Mirrors Node's win32 root rules:
/// - UNC: `\\server\share\...` (either separator after the leading pair)
///   consumes `\\server\share` plus one following separator when present.
///   A lone `\` or `/` at the start is a rooted path with a 1-char root.
///   `\\?\C:\` style device paths fall out of the UNC rule naturally.
/// - Drive: `C:` or `C:\` / `C:/` (2-3 chars).
/// - Otherwise, including a single leading separator, the root is either
///   empty (relative path) or the single leading separator.
fn win32_root_len(cwd: &str) -> usize {
    let bytes = cwd.as_bytes();
    if bytes.is_empty() {
        return 0;
    }

    // UNC: two leading separators.
    if bytes.len() >= 2 && is_separator(bytes[0]) && is_separator(bytes[1]) {
        let rest = &bytes[2..];
        // server: up to the next separator
        let server_end = rest.iter().position(|&b| is_separator(b));
        return match server_end {
            None => bytes.len(),
            Some(server_len) => {
                let after_server = 2 + server_len + 1; // leading pair + sep
                if after_server >= bytes.len() {
                    return bytes.len();
                }
                let share = &bytes[after_server..];
                match share.iter().position(|&b| is_separator(b)) {
                    // share + one following separator
                    Some(share_len) => (after_server + share_len + 1).min(bytes.len()),
                    None => bytes.len(),
                }
            }
        };
    }

    // Drive: letter + ':'
    if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        if bytes.len() >= 3 && is_separator(bytes[2]) {
            return 3;
        }
        return 2;
    }

    // Rooted-relative or relative.
    if is_separator(bytes[0]) {
        // Single leading separator is its own root (e.g. `\foo`, `/foo`).
        // Mixed `\/foo` also lands here: first char is a separator and the
        // second char check above already handled the UNC pair case.
        return 1;
    }

    0
}

/// Replace runs of `:`, `\`, `/` with a single `-`, then trim `-` from both
/// ends. Matches `.replace(/[:\\/]+/g, "-").replace(/^-+|-+$/g, "")`.
fn sanitize_root(root: &str) -> String {
    let mut out = String::with_capacity(root.len());
    let mut in_run = false;
    for ch in root.chars() {
        if ch == ':' || ch == '\\' || ch == '/' {
            if !in_run {
                out.push('-');
                in_run = true;
            }
        } else {
            out.push(ch);
            in_run = false;
        }
    }
    out.trim_matches('-').to_string()
}

/// Collapse separator runs to a single `-`. Matches `.replace(/[\\/]+/g, "-")`.
fn collapse_separators(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut in_run = false;
    for ch in s.chars() {
        if ch == '\\' || ch == '/' {
            if !in_run {
                out.push('-');
                in_run = true;
            }
        } else {
            out.push(ch);
            in_run = false;
        }
    }
    out
}

/// Port of `projectDirNameFromCwd(cwd)` used to lay out
/// `$PASEO_HOME/agents/<project-dir>/<agent-id>.json`.
pub fn project_dir_name_from_cwd(cwd: &str) -> String {
    let root_len = win32_root_len(cwd);
    let root = &cwd[..root_len];
    let without_root_raw = &cwd[root_len..];
    // `.replace(/[\\/]+$/, "")` — trailing separators only.
    let without_root = {
        let mut end = without_root_raw.len();
        let bytes = without_root_raw.as_bytes();
        while end > 0 && is_separator(bytes[end - 1]) {
            end -= 1;
        }
        &without_root_raw[..end]
    };

    let sanitized_root = sanitize_root(root);
    let prefix = if sanitized_root.is_empty() {
        String::new()
    } else {
        format!("{sanitized_root}-")
    };

    if without_root.is_empty() {
        if sanitized_root.is_empty() {
            return "root".to_string();
        }
        return sanitized_root;
    }

    format!("{}{}", prefix, collapse_separators(without_root))
}
