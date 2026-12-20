//! Loop 59 unit 9 drift guards: source scans that keep the
//! hardening invariants from silently regressing.
//!
//! - Every `COMPAT(name):` shim tag in `crates/*/src` must carry
//!   `remove after ...` in its comment block (AGENTS.md: "Every
//!   shim is tagged ... `rg COMPAT\(` is the cleanup backlog").
//! - `agents-core` must not grow definition-only `pub` items
//!   (a `pub` whose name occurs nowhere else in the workspace):
//!   dead surface is removed, or allowlisted here with a reason.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("workspace root above crates/agents-core")
        .to_path_buf()
}

fn rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            rs_files(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

fn crate_src_files(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let crates = root.join("crates");
    if let Ok(entries) = std::fs::read_dir(&crates) {
        for entry in entries.flatten() {
            let src = entry.path().join("src");
            if src.is_dir() {
                rs_files(&src, &mut out);
            }
        }
    }
    out.sort();
    out
}

/// The comment block around `lines[idx]`: consecutive lines that
/// are comments (after trimming leading whitespace), joined so a
/// `remove` / `after` split across lines still matches.
fn comment_block(lines: &[&str], idx: usize) -> String {
    let is_comment = |l: &str| {
        let t = l.trim_start();
        t.starts_with("//") || t.starts_with("///") || t.starts_with("//!")
    };
    let mut start = idx;
    while start > 0 && is_comment(lines[start - 1]) {
        start -= 1;
    }
    let mut end = idx;
    while end + 1 < lines.len() && is_comment(lines[end + 1]) {
        end += 1;
    }
    lines[start..=end]
        .iter()
        .map(|l| l.trim_start().trim_start_matches('/').trim())
        .collect::<Vec<_>>()
        .join(" ")
}

/// `COMPAT(name):` — a shim-defining tag (references like
/// `(COMPAT(bearerAuth) in server.rs)` carry no colon and are
/// not defining sites).
fn compat_tag_name(line: &str) -> Option<String> {
    let at = line.find("COMPAT(")?;
    let rest = &line[at + "COMPAT(".len()..];
    let close = rest.find(')')?;
    let name = &rest[..close];
    if name.is_empty()
        || !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return None;
    }
    if rest[close..].starts_with("):") {
        Some(name.to_string())
    } else {
        None
    }
}

#[test]
fn compat_shims_carry_remove_after() {
    let root = workspace_root();
    let mut missing: Vec<String> = Vec::new();
    for file in crate_src_files(&root) {
        let Ok(text) = std::fs::read_to_string(&file) else {
            continue;
        };
        let lines: Vec<&str> = text.lines().collect();
        for (idx, line) in lines.iter().enumerate() {
            if let Some(name) = compat_tag_name(line) {
                let block = comment_block(&lines, idx);
                if !block.contains("remove after") {
                    missing.push(format!(
                        "{}:{} COMPAT({name}) lacks `remove after`",
                        file.strip_prefix(&root).unwrap_or(&file).display(),
                        idx + 1
                    ));
                }
            }
        }
    }
    assert!(
        missing.is_empty(),
        "COMPAT shims without a removal marker:\n{}",
        missing.join("\n")
    );
}

/// `pub` items in agents-core allowed to be definition-only.
/// Each entry needs a reason: intentional embedder surface that
/// no in-repo caller uses yet.
const DEAD_PUB_ALLOWLIST: &[(&str, &str)] = &[];

fn is_word_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

fn word_counts(text: &str, counts: &mut BTreeMap<String, usize>) {
    let mut cur = String::new();
    for c in text.chars() {
        if is_word_char(c) {
            cur.push(c);
        } else if !cur.is_empty() {
            *counts.entry(std::mem::take(&mut cur)).or_insert(0) += 1;
        }
    }
    if !cur.is_empty() {
        *counts.entry(cur).or_insert(0) += 1;
    }
}

/// A `pub` item definition at line start (after indentation):
/// `pub fn|struct|enum|trait|const|static|type|union NAME`.
/// `pub(crate)` and `pub use` are not definitions.
fn pub_definition_name(line: &str) -> Option<String> {
    let t = line.trim_start();
    let rest = t.strip_prefix("pub ")?;
    let rest = rest.strip_prefix("async ").unwrap_or(rest);
    let rest = rest.strip_prefix("unsafe ").unwrap_or(rest);
    for kw in ["fn ", "struct ", "enum ", "trait ", "const ", "static ", "type ", "union "] {
        if let Some(after) = rest.strip_prefix(kw) {
            let name: String = after
                .chars()
                .take_while(|c| is_word_char(*c))
                .collect();
            if !name.is_empty()
                && name.chars().next().is_some_and(|c| !c.is_ascii_digit())
            {
                return Some(name);
            }
        }
    }
    None
}

#[test]
fn agents_core_has_no_definition_only_pubs() {
    let root = workspace_root();
    // Word counts across every .rs in the workspace (src+tests).
    let mut all_files = Vec::new();
    rs_files(&root.join("crates"), &mut all_files);
    let mut counts: BTreeMap<String, usize> = BTreeMap::new();
    for file in &all_files {
        if let Ok(text) = std::fs::read_to_string(file) {
            word_counts(&text, &mut counts);
        }
    }
    let allow: BTreeSet<&str> = DEAD_PUB_ALLOWLIST.iter().map(|(n, _)| *n).collect();
    let mut dead: Vec<String> = Vec::new();
    let core_src = root.join("crates/agents-core/src");
    let mut core_files = Vec::new();
    rs_files(&core_src, &mut core_files);
    core_files.sort();
    for file in core_files {
        let Ok(text) = std::fs::read_to_string(&file) else {
            continue;
        };
        for (idx, line) in text.lines().enumerate() {
            if let Some(name) = pub_definition_name(line) {
                if counts.get(&name).copied().unwrap_or(0) <= 1 && !allow.contains(name.as_str())
                {
                    dead.push(format!(
                        "{}:{} pub {name} is definition-only",
                        file.strip_prefix(&root).unwrap_or(&file).display(),
                        idx + 1
                    ));
                }
            }
        }
    }
    assert!(
        dead.is_empty(),
        "definition-only pub items in agents-core (remove them or allowlist with a reason):\n{}",
        dead.join("\n")
    );
}
