//! Loop 59 unit 9 drift guards: source scans that keep the
//! hardening invariants from silently regressing.
//!
//! - Every `COMPAT(name):` shim tag in `crates/*/src` must carry
//!   `remove after ...` in its comment block (AGENTS.md: "Every
//!   shim is tagged ... `rg COMPAT\(` is the cleanup backlog").
//! - `agents-core` must not grow definition-only `pub` items:
//!   dead surface is removed, or allowlisted here with a reason.
//!   Types and constants must occur in production code beyond
//!   their definition — mentions in tests, doc comments, strings
//!   and `pub use` re-exports do not count (that masking hid the
//!   dead legacy plugin boundary types until loop 63). `pub fn`
//!   items are the embedder API surface and are often exercised
//!   only by tests, so they keep the weaker rule: the name must
//!   occur somewhere else in the workspace.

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
        .map(|l| l.trim_start().trim_start_matches(['/', '!', ' ']).trim())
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

/// Blank `bytes[start..end]` to spaces, preserving newlines so
/// line numbers stay aligned with the original file.
fn blank_range(bytes: &mut [u8], start: usize, end: usize) {
    for byte in &mut bytes[start..end] {
        if *byte != b'\n' {
            *byte = b' ';
        }
    }
}

/// The text with comments, string literals and char literals
/// blanked out. A name mentioned only there is not usage.
/// Lifetimes (`'a`) are left alone; only real char literals
/// (`'x'`, `'\n'`, `'\u{1f600}'`) are blanked, so brace
/// matching later never sees a `'{'`.
fn blank_comments_and_strings(text: &str) -> String {
    let src = text.as_bytes();
    let mut out = src.to_vec();
    let mut i = 0;
    while i < src.len() {
        let rest = &text[i..];
        if rest.starts_with("//") {
            let end = rest.find('\n').map_or(src.len(), |at| i + at);
            blank_range(&mut out, i, end);
            i = end;
        } else if rest.starts_with("/*") {
            // Block comments nest.
            let mut depth = 1usize;
            let mut j = i + 2;
            while j < src.len() && depth > 0 {
                if text[j..].starts_with("/*") {
                    depth += 1;
                    j += 2;
                } else if text[j..].starts_with("*/") {
                    depth -= 1;
                    j += 2;
                } else {
                    j += 1;
                }
            }
            blank_range(&mut out, i, j.min(src.len()));
            i = j;
        } else if let Some(end) = raw_string_end(text, i) {
            blank_range(&mut out, i, end);
            i = end;
        } else if src[i] == b'"' {
            let mut j = i + 1;
            while j < src.len() {
                match src[j] {
                    b'\\' => j += 2,
                    b'"' => {
                        j += 1;
                        break;
                    }
                    _ => j += 1,
                }
            }
            blank_range(&mut out, i, j.min(src.len()));
            i = j;
        } else if src[i] == b'\'' {
            match char_literal_end(text, i) {
                Some(end) => {
                    blank_range(&mut out, i, end);
                    i = end;
                }
                None => i += 1,
            }
        } else {
            i += 1;
        }
    }
    String::from_utf8(out).expect("blanking keeps UTF-8 boundaries")
}

/// End index (exclusive) of a raw string starting at `i`
/// (`r"..."`, `r#"..."#`, `br#"..."#`), or `None`.
fn raw_string_end(text: &str, i: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    // The prefix must not be the tail of an identifier.
    if i > 0 && (bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_') {
        return None;
    }
    let mut j = i;
    if bytes.get(j) == Some(&b'b') {
        j += 1;
    }
    if bytes.get(j) != Some(&b'r') {
        return None;
    }
    j += 1;
    let hashes = bytes[j..].iter().take_while(|b| **b == b'#').count();
    j += hashes;
    if bytes.get(j) != Some(&b'"') {
        return None;
    }
    let close = format!("\"{}", "#".repeat(hashes));
    let at = text[j + 1..].find(&close)?;
    Some(j + 1 + at + close.len())
}

/// End index (exclusive) of a char literal starting at `i`, or
/// `None` for a lifetime.
fn char_literal_end(text: &str, i: usize) -> Option<usize> {
    let rest = &text[i + 1..];
    let mut chars = rest.char_indices();
    let (_, first) = chars.next()?;
    if first == '\\' {
        // Escape: scan to the closing quote (`\u{...}` included).
        let mut j = i + 2;
        while j < text.len() {
            match text.as_bytes()[j] {
                b'\\' => j += 2,
                b'\'' => return Some(j + 1),
                b'\n' => return None,
                _ => j += 1,
            }
        }
        None
    } else if first == '\'' {
        None
    } else {
        let (at, second) = chars.next()?;
        if second == '\'' {
            Some(i + 1 + at + 1)
        } else {
            None
        }
    }
}

/// True when the item after any `pub`/`async`/`unsafe`/`extern`
/// qualifiers starts with an item keyword. `#[cfg(test)]` on a
/// struct field, match arm or statement is not an item: only
/// the attribute is blanked there, so the production code
/// around it still counts.
fn starts_item(text: &str) -> bool {
    let mut rest = text.trim_start();
    loop {
        let word_end = rest.find(|c: char| !is_word_char(c)).unwrap_or(rest.len());
        let word = &rest[..word_end];
        match word {
            "pub" => {
                rest = rest[word_end..].trim_start();
                if let Some(after) = rest.strip_prefix('(') {
                    match after.find(')') {
                        Some(at) => rest = after[at + 1..].trim_start(),
                        None => return false,
                    }
                }
            }
            "async" | "unsafe" | "extern" => {
                rest = rest[word_end..].trim_start();
            }
            "mod" | "fn" | "struct" | "enum" | "trait" | "impl" | "const" | "static" | "type"
            | "union" | "use" => return true,
            _ => return false,
        }
    }
}

/// Blank every `#[cfg(test)]` item (test modules, helpers,
/// impls): test mentions are not production usage.
fn blank_cfg_test_items(text: &str) -> String {
    let mut out = text.as_bytes().to_vec();
    let mut search_from = 0;
    while let Some(at) = text[search_from..].find("#[cfg(test)]") {
        let start = search_from + at;
        let mut item = start + "#[cfg(test)]".len();
        // Skip any further attributes on the same item.
        loop {
            let rest = text[item..].trim_start();
            if !rest.starts_with("#[") {
                item = text.len() - rest.len();
                break;
            }
            let attr_start = text.len() - rest.len();
            let mut depth = 0usize;
            let mut j = attr_start;
            while j < text.len() {
                match text.as_bytes()[j] {
                    b'[' => depth += 1,
                    b']' => {
                        depth -= 1;
                        if depth == 0 {
                            j += 1;
                            break;
                        }
                    }
                    _ => {}
                }
                j += 1;
            }
            item = j;
        }
        if !starts_item(&text[item..]) {
            blank_range(&mut out, start, start + "#[cfg(test)]".len());
            search_from = start + "#[cfg(test)]".len();
            continue;
        }
        // The item ends at its first `;` (use/type/trait fn) or
        // at the close of its first brace block (mod/fn/impl/
        // struct/enum/const block). A `use` group brace closes
        // before the `;`, which still blanks every name in it.
        let brace = text[item..].find('{').map(|at| item + at);
        let semi = text[item..].find(';').map(|at| item + at);
        let end = match (brace, semi) {
            (Some(brace), Some(semi)) if semi < brace => semi + 1,
            (Some(brace), _) => {
                let mut depth = 0usize;
                let mut j = brace;
                while j < text.len() {
                    match text.as_bytes()[j] {
                        b'{' => depth += 1,
                        b'}' => {
                            depth -= 1;
                            if depth == 0 {
                                j += 1;
                                break;
                            }
                        }
                        _ => {}
                    }
                    j += 1;
                }
                j
            }
            (None, Some(semi)) => semi + 1,
            (None, None) => text.len(),
        };
        blank_range(&mut out, start, end);
        search_from = end;
    }
    String::from_utf8(out).expect("blanking keeps UTF-8 boundaries")
}

/// Blank `pub use ...;` re-exports: re-exporting a name is not
/// using it. Plain `use` imports stay (an unused one warns).
fn blank_pub_use(text: &str) -> String {
    let mut out = text.as_bytes().to_vec();
    let mut search_from = 0;
    while let Some(at) = text[search_from..].find("pub use") {
        let start = search_from + at;
        let before_ok = start == 0 || !is_word_char(text[..start].chars().last().unwrap());
        let after = start + "pub use".len();
        let after_ok = text[after..]
            .chars()
            .next()
            .is_none_or(|c| !is_word_char(c));
        if before_ok && after_ok {
            let end = text[after..]
                .find(';')
                .map_or(text.len(), |semi| after + semi + 1);
            blank_range(&mut out, start, end);
            search_from = end;
        } else {
            search_from = after;
        }
    }
    String::from_utf8(out).expect("blanking keeps UTF-8 boundaries")
}

/// Production code only: comments, strings, `#[cfg(test)]`
/// items and `pub use` re-exports blanked.
fn prod_text(text: &str) -> String {
    blank_pub_use(&blank_cfg_test_items(&blank_comments_and_strings(text)))
}

/// A `pub` item definition at line start (after indentation):
/// `pub fn|struct|enum|trait|const|static|type|union NAME`.
/// `pub(crate)` and `pub use` are not definitions. Returns the
/// kind keyword and the name.
fn pub_definition(line: &str) -> Option<(&str, String)> {
    let t = line.trim_start();
    let rest = t.strip_prefix("pub ")?;
    let rest = rest.strip_prefix("async ").unwrap_or(rest);
    let rest = rest.strip_prefix("unsafe ").unwrap_or(rest);
    for kw in [
        "fn", "struct", "enum", "trait", "const", "static", "type", "union",
    ] {
        if let Some(after) = rest.strip_prefix(kw).and_then(|r| r.strip_prefix(' ')) {
            let name: String = after.chars().take_while(|c| is_word_char(*c)).collect();
            if !name.is_empty() && name.chars().next().is_some_and(|c| !c.is_ascii_digit()) {
                return Some((kw, name));
            }
        }
    }
    None
}

#[test]
fn agents_core_has_no_definition_only_pubs() {
    let root = workspace_root();
    // Raw word counts across every .rs in the workspace
    // (src+tests): the weaker rule for `pub fn` embedder API.
    let mut all_files = Vec::new();
    rs_files(&root.join("crates"), &mut all_files);
    let mut raw_counts: BTreeMap<String, usize> = BTreeMap::new();
    for file in &all_files {
        if let Ok(text) = std::fs::read_to_string(file) {
            word_counts(&text, &mut raw_counts);
        }
    }
    // Production word counts across every crate's `src/`:
    // types and constants must be used there, beyond their
    // definition. A type no production signature or body
    // mentions is dead surface even when tests exercise it.
    let mut prod_counts: BTreeMap<String, usize> = BTreeMap::new();
    for file in crate_src_files(&root) {
        if let Ok(text) = std::fs::read_to_string(&file) {
            word_counts(&prod_text(&text), &mut prod_counts);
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
        // Scan the production text so definitions inside
        // comments, strings or `#[cfg(test)]` items (a
        // test-only helper type) are not flagged; blanking
        // preserves line numbers.
        for (idx, line) in prod_text(&text).lines().enumerate() {
            if let Some((kind, name)) = pub_definition(line) {
                if allow.contains(name.as_str()) {
                    continue;
                }
                let counts = if kind == "fn" {
                    &raw_counts
                } else {
                    &prod_counts
                };
                if counts.get(&name).copied().unwrap_or(0) <= 1 {
                    dead.push(format!(
                        "{}:{} pub {kind} {name} is definition-only",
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

#[test]
fn prod_text_ignores_test_comment_string_and_reexport_mentions() {
    // The masking shape that hid the dead legacy plugin types:
    // a definition mentioned only by its doc comment, a string,
    // a `pub use` re-export and its own tests counts once.
    let sample = "\
/// FakeDeadType docs mention FakeDeadType.
pub enum FakeDeadType { A }
pub use crate::FakeDeadType;
fn label() -> &'static str { \"FakeDeadType\" }
#[cfg(test)]
mod tests {
    fn check() { let _ = FakeDeadType::A; }
}
";
    let mut counts = BTreeMap::new();
    word_counts(&prod_text(sample), &mut counts);
    assert_eq!(counts.get("FakeDeadType"), Some(&1));

    // A production use counts, and a `#[cfg(test)]` struct
    // field does not swallow the production code after it.
    let sample = "\
pub const FAKE_CAP: usize = 3;
struct Gate {
    #[cfg(test)]
    test_gate: std::sync::Mutex<()>,
    cap: usize,
}
fn build() -> Gate {
    Gate { cap: FAKE_CAP }
}
";
    let mut counts = BTreeMap::new();
    word_counts(&prod_text(sample), &mut counts);
    assert_eq!(counts.get("FAKE_CAP"), Some(&2));
    assert_eq!(counts.get("Gate"), Some(&3));
}

#[test]
fn porting_crate_arithmetic_matches_crates_dir() {
    // Drift guard (loop 64): PORTING.md once read as
    // 8 runtime + "the other 27" = 35 of 36 crates, silently
    // dropping the `agents-protocol` shim from the sum. The
    // stated arithmetic must match the directories on disk.
    let root = workspace_root();
    let runtime = [
        "agents-core",
        "agents-providers",
        "agents-cli",
        "agents-store",
        "agents-daemon",
        "agents-mcp",
        "agents-host-link",
        "agents-plugins",
    ];
    let mut total = 0usize;
    for entry in std::fs::read_dir(root.join("crates")).expect("crates dir") {
        if entry.expect("crate entry").path().is_dir() {
            total += 1;
        }
    }
    for name in runtime.iter().chain(["agents-protocol"].iter()) {
        assert!(root.join("crates").join(name).is_dir(), "missing {name}");
    }
    let leaves = total - runtime.len() - 1; // minus the protocol shim
    let porting = std::fs::read_to_string(root.join("PORTING.md")).expect("PORTING.md");
    let arithmetic = format!(
        "({total} crates: {} runtime +\n  {leaves} domain leaves + the `agents-protocol` shim)",
        runtime.len()
    );
    assert!(
        porting.contains(&arithmetic),
        "PORTING.md crate arithmetic drifted; expected {arithmetic:?}"
    );
}
