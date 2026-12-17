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
//! Two safety caps sit on top of the port (the TS original had
//! neither, and both produced unusable or escaping directories):
//!
//! - Dot safety: a derived name that is `.`/`..` (or only dots, or
//!   ends in a dot/space, which Windows strips) is never returned
//!   as-is — `agents/..` would write records outside the agents
//!   root, and `agents/.` scatters them into the root itself.
//! - Length cap: a deep cwd derives a name past the 255-byte
//!   single-component filesystem limit, so creating the directory
//!   failed outright. Names over [`MAX_PROJECT_DIR_NAME_BYTES`]
//!   are truncated (char-boundary safe) and suffixed with a hash
//!   of the full cwd, so distinct long cwds sharing a prefix keep
//!   distinct directories.
//!
//! Short, dot-safe names are returned byte-identical to the TS
//! derivation, so existing homes keep their layout.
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

/// Cap on the derived directory name, in bytes. Comfortably
/// under the 255-byte single-component limit (ext4/APFS/NTFS)
/// while leaving the human-readable prefix recognizable.
pub const MAX_PROJECT_DIR_NAME_BYTES: usize = 200;

/// Hex chars of sha256(cwd) appended (after `-`) when the plain
/// derivation is over the cap or dot-unsafe.
const HASH_SUFFIX_HEX: usize = 16;

/// Names that must never be a directory component as-is: `.` and
/// `..` traverse, an all-dots name collapses to nothing on
/// Windows, and a trailing dot/space is stripped by Windows —
/// each would either escape the agents root or collide with the
/// stripped spelling (`foo.` vs `foo`).
fn is_dot_unsafe(name: &str) -> bool {
    name.is_empty() || name.bytes().all(|b| b == b'.') || name.ends_with('.') || name.ends_with(' ')
}

/// Capped, hash-suffixed form of `name` for `cwd`: keep as much
/// readable prefix as fits, then `-<sha256(cwd)[..16]>`. The
/// hash covers the full original cwd (not the truncated name),
/// so two cwds differing only past the cap stay distinct, and
/// dot-unsafe spellings (`foo.` vs `foo`) do not collide. A
/// prefix with nothing readable left (`.`/`..`) becomes `root`.
fn capped_hashed_name(name: &str, cwd: &str) -> String {
    let hash = crate::sha256::sha256_hex(cwd.as_bytes());
    let suffix = format!("-{}", &hash[..HASH_SUFFIX_HEX]);
    let budget = MAX_PROJECT_DIR_NAME_BYTES - suffix.len();
    let mut end = name.len().min(budget);
    while end > 0 && !name.is_char_boundary(end) {
        end -= 1;
    }
    let prefix = name[..end].trim_end_matches(['-', '.', ' ']);
    let prefix = if prefix.is_empty() { "root" } else { prefix };
    format!("{prefix}{suffix}")
}

/// Port of `projectDirNameFromCwd(cwd)` used to lay out
/// `$AGENTS_CORE_HOME/agents/<project-dir>/<agent-id>.json`,
/// with the dot-safety and length caps described above.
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

    let name = if without_root.is_empty() {
        if sanitized_root.is_empty() {
            "root".to_string()
        } else {
            sanitized_root
        }
    } else {
        format!("{}{}", prefix, collapse_separators(without_root))
    };

    if name.len() <= MAX_PROJECT_DIR_NAME_BYTES && !is_dot_unsafe(&name) {
        name
    } else {
        capped_hashed_name(&name, cwd)
    }
}

#[cfg(test)]
mod tests {
    use super::{project_dir_name_from_cwd, MAX_PROJECT_DIR_NAME_BYTES};

    #[test]
    fn short_names_unchanged() {
        for (cwd, expected) in [
            ("/home/angel/work/app", "home-angel-work-app"),
            ("/", "root"),
            ("", "root"),
            (r"C:\work\app", "C-work-app"),
            (r"\\server\share\app", "server-share-app"),
            ("relative/path", "relative-path"),
            // Leading dot is a plain hidden name, not traversal.
            (".hidden/proj", ".hidden-proj"),
            (r"C:\with space\Sub Dir", "C-with space-Sub Dir"),
        ] {
            assert_eq!(project_dir_name_from_cwd(cwd), expected, "cwd={cwd:?}");
        }
    }

    #[test]
    fn dot_names_never_traverse_or_collide() {
        // `.`/`..` previously returned themselves: records landed
        // in (or above) the agents root.
        for cwd in [".", "..", "...", "./", "../"] {
            let name = project_dir_name_from_cwd(cwd);
            assert!(
                !name.is_empty()
                    && !name.bytes().all(|b| b == b'.')
                    && !name.ends_with('.')
                    && !name.contains('/')
                    && !name.contains('\\'),
                "cwd={cwd:?} name={name:?}"
            );
        }
        // Distinct dot spellings stay distinct, and a trailing-dot
        // name does not collide with its stripped spelling.
        assert_ne!(
            project_dir_name_from_cwd("."),
            project_dir_name_from_cwd("..")
        );
        assert_ne!(
            project_dir_name_from_cwd("/tmp/foo."),
            project_dir_name_from_cwd("/tmp/foo")
        );
        assert_ne!(
            project_dir_name_from_cwd("/tmp/foo "),
            project_dir_name_from_cwd("/tmp/foo")
        );
        assert!(project_dir_name_from_cwd("/tmp/foo.").starts_with("tmp-foo-"));
    }

    #[test]
    fn long_names_capped_hashed_and_distinct() {
        let deep = format!("/{}", "segment/".repeat(80));
        let name = project_dir_name_from_cwd(&deep);
        assert!(name.len() <= MAX_PROJECT_DIR_NAME_BYTES, "{}", name.len());
        assert!(name.starts_with("segment-segment-"), "{name}");
        // Deterministic, and a cwd differing only past the cap
        // (same readable prefix) gets a different directory.
        assert_eq!(name, project_dir_name_from_cwd(&deep));
        let other = format!("{}other", &deep[..deep.len() - 1]);
        assert_ne!(name, project_dir_name_from_cwd(&other));
        // Exactly at the cap stays plain; one byte over is hashed.
        let at_cap = format!("/{}", "a".repeat(MAX_PROJECT_DIR_NAME_BYTES));
        assert_eq!(
            project_dir_name_from_cwd(&at_cap).len(),
            MAX_PROJECT_DIR_NAME_BYTES
        );
        let over_cap = format!("/{}", "a".repeat(MAX_PROJECT_DIR_NAME_BYTES + 1));
        let hashed = project_dir_name_from_cwd(&over_cap);
        assert!(hashed.len() <= MAX_PROJECT_DIR_NAME_BYTES, "{hashed}");
        assert_ne!(hashed, over_cap[1..]);
    }

    #[test]
    fn long_multibyte_names_truncate_on_char_boundary() {
        // 3-byte chars: byte truncation must not split one, and
        // the byte cap (not char count) is what filesystems limit.
        let cwd = format!("/{}", "あ".repeat(200));
        let name = project_dir_name_from_cwd(&cwd);
        assert!(name.len() <= MAX_PROJECT_DIR_NAME_BYTES, "{}", name.len());
        assert!(name.starts_with('あ'), "{name}");
    }
}
