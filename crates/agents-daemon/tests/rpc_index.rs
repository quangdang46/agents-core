//! Drift test for `docs/rpc-index.md` (std-only, no daemon boot).
//!
//! The index table between the `rpc-index:begin` / `rpc-index:end`
//! markers must list exactly the `.request` dispatch literals in
//! `src/rpc.rs`, alphabetically, and its forwardable marks (with
//! the canonical grant) must match the allowlist in
//! `agents-host-link`'s `forwarded_rpc_permission`. The permission
//! column is hand-maintained against the `require_any` /
//! `require_all` gates; this test only checks it is present, and
//! that each row's detail-doc link target exists. The server-events
//! list between the `server-events:begin` / `server-events:end`
//! markers must name exactly the fan-out frame types constructed
//! in `src/server.rs`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

fn repo_path(relative: &str) -> PathBuf {
    // CARGO_MANIFEST_DIR is crates/agents-daemon.
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(relative)
}

fn read(relative: &str) -> String {
    let path = repo_path(relative);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display()))
}

/// Every `"..."` string literal whose contents look like a dotted
/// RPC name (`[a-z0-9_.]+`), in source order.
fn dotted_literals(source: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut rest = source;
    while let Some(start) = rest.find('"') {
        rest = &rest[start + 1..];
        let Some(end) = rest.find('"') else { break };
        let literal = &rest[..end];
        if !literal.is_empty()
            && literal
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'.' || b == b'_')
        {
            out.push(literal.to_string());
        }
        rest = &rest[end + 1..];
    }
    out
}

/// The `.request` methods dispatch accepts: the string literals in
/// `rpc.rs` ending in `.request` (match arms, plus the handful of
/// comparison sites that repeat an arm name).
fn dispatch_methods() -> BTreeSet<String> {
    dotted_literals(&read("crates/agents-daemon/src/rpc.rs"))
        .into_iter()
        // A real method has a domain segment before the suffix;
        // this also excludes the bare ".request" trim literal.
        .filter(|name| {
            name.strip_suffix(".request")
                .is_some_and(|prefix| prefix.contains('.'))
        })
        .collect()
}

/// Forwardable method -> canonical grant, parsed from the
/// `forwarded_rpc_permission` match in host-link: each arm is a
/// `|`-list of bare names (no `.request` suffix) mapping to
/// `Some("<permission>")`.
fn forwardable_methods() -> BTreeMap<String, String> {
    let source = read("crates/agents-host-link/src/lib.rs");
    let start = source
        .find("pub fn forwarded_rpc_permission")
        .expect("forwarded_rpc_permission not found in host-link");
    let body = &source[start..];
    let end = body.find("\n}\n").expect("forwarded_rpc_permission body");
    let body = &body[..end];

    let mut out = BTreeMap::new();
    let parts: Vec<&str> = body.split("=>").collect();
    for window in parts.windows(2) {
        // The names for this arm sit after the previous arm's
        // `Some("...")` (if any) in the left-hand chunk.
        let left = match window[0].rfind("Some(\"") {
            Some(pos) => {
                let tail = &window[0][pos..];
                let close = tail.find("\")").expect("Some(\"...\") close");
                &tail[close + 2..]
            }
            None => window[0],
        };
        let right = window[1].trim_start().trim_start_matches('{').trim_start();
        let Some(perm) = right
            .strip_prefix("Some(\"")
            .and_then(|rest| rest.split('"').next())
        else {
            continue; // the `_ => None` arm
        };
        for name in dotted_literals(left) {
            let method = format!("{name}.request");
            assert!(
                out.insert(method.clone(), perm.to_string()).is_none(),
                "duplicate forwardable entry for {method}"
            );
        }
    }
    out
}

struct Row {
    method: String,
    permission: String,
    forwardable: String,
    detail: String,
}

fn index_rows(doc: &str) -> Vec<Row> {
    let begin = doc
        .find("<!-- rpc-index:begin -->")
        .expect("rpc-index:begin marker missing from docs/rpc-index.md");
    let end = doc
        .find("<!-- rpc-index:end -->")
        .expect("rpc-index:end marker missing from docs/rpc-index.md");
    assert!(begin < end, "rpc-index markers out of order");
    doc[begin..end]
        .lines()
        .filter(|line| line.starts_with("| `"))
        .map(|line| {
            let cells: Vec<&str> = line.split('|').map(str::trim).collect();
            assert_eq!(cells.len(), 6, "malformed index row: {line}");
            Row {
                method: cells[1].trim_matches('`').to_string(),
                permission: cells[2].to_string(),
                forwardable: cells[3].to_string(),
                detail: cells[4].to_string(),
            }
        })
        .collect()
}

#[test]
fn rpc_index_matches_dispatch_and_forwardable_allowlist() {
    let doc = read("docs/rpc-index.md");
    let rows = index_rows(&doc);
    let dispatch = dispatch_methods();
    let forwardable = forwardable_methods();

    // The heading count must track the dispatch set size.
    let heading = format!("## Methods ({})", dispatch.len());
    assert!(
        doc.contains(&heading),
        "docs/rpc-index.md heading must read `{heading}`"
    );

    // Alphabetical, no duplicates, exactly the dispatch set.
    let listed: Vec<&str> = rows.iter().map(|row| row.method.as_str()).collect();
    let mut sorted = listed.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(listed, sorted, "index rows must be alphabetical, unique");
    let listed_set: BTreeSet<String> = listed.iter().map(|name| name.to_string()).collect();
    assert_eq!(
        listed_set,
        dispatch,
        "index/dispatch drift: only in index {:?}, only in dispatch {:?}",
        listed_set.difference(&dispatch).collect::<Vec<_>>(),
        dispatch.difference(&listed_set).collect::<Vec<_>>()
    );

    for row in &rows {
        assert!(
            !row.permission.is_empty(),
            "{}: permission cell is empty",
            row.method
        );
        // Forwardable mark and grant must match host-link exactly.
        match forwardable.get(&row.method) {
            Some(grant) => assert_eq!(
                row.forwardable,
                format!("yes — needs `{grant}`"),
                "{}: forwardable cell drift",
                row.method
            ),
            None => assert_eq!(
                row.forwardable, "no",
                "{}: marked forwardable but not in the host-link allowlist",
                row.method
            ),
        }
        // Detail cell is a Markdown link to a doc that exists.
        let target = row
            .detail
            .split("](")
            .nth(1)
            .and_then(|rest| rest.strip_suffix(')'))
            .unwrap_or_else(|| panic!("{}: detail cell is not a link: {}", row.method, row.detail));
        assert!(
            repo_path(&format!("docs/{target}")).is_file(),
            "{}: detail doc docs/{target} does not exist",
            row.method
        );
    }
}

/// Server-event frame types the daemon constructs: every
/// `"type": "<dotted>"` literal in `server.rs` (fan-out loop plus
/// the plugin-notification dispatcher; admission/response frames
/// live in other modules).
fn server_event_types() -> BTreeSet<String> {
    let source = read("crates/agents-daemon/src/server.rs");
    let mut out = BTreeSet::new();
    let mut rest = source.as_str();
    while let Some(start) = rest.find("\"type\": \"") {
        rest = &rest[start + "\"type\": \"".len()..];
        let Some(end) = rest.find('"') else { break };
        let name = &rest[..end];
        if name.contains('.')
            && name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'.' || b == b'_')
        {
            out.insert(name.to_string());
        }
        rest = &rest[end + 1..];
    }
    out
}

#[test]
fn rpc_index_server_events_match_fanout_frames() {
    let doc = read("docs/rpc-index.md");
    let begin = doc
        .find("<!-- server-events:begin -->")
        .expect("server-events:begin marker missing from docs/rpc-index.md");
    let end = doc
        .find("<!-- server-events:end -->")
        .expect("server-events:end marker missing from docs/rpc-index.md");
    assert!(begin < end, "server-events markers out of order");
    // Event names are the backticked dotted names at the start of
    // each bullet, before the " — " description (which may name
    // permissions like `daemon.read`).
    let mut listed: Vec<String> = Vec::new();
    for line in doc[begin..end]
        .lines()
        .filter(|line| line.starts_with("- `"))
    {
        let head = line.split(" — ").next().unwrap_or(line);
        for token in head.split('`') {
            if token.contains('.')
                && token
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'.' || b == b'_')
            {
                listed.push(token.to_string());
            }
        }
    }
    let listed_set: BTreeSet<String> = listed.iter().cloned().collect();
    assert_eq!(
        listed.len(),
        listed_set.len(),
        "duplicate server events in docs/rpc-index.md: {listed:?}"
    );
    let constructed = server_event_types();
    assert_eq!(
        listed_set,
        constructed,
        "server-events drift: only in doc {:?}, only in server.rs {:?}",
        listed_set.difference(&constructed).collect::<Vec<_>>(),
        constructed.difference(&listed_set).collect::<Vec<_>>()
    );
    // The notification gate is daemon.read on the receiving
    // session, not the plugin's declared permissions.
    assert!(
        doc[begin..end].contains("`plugin.notification`")
            && doc[begin..end].contains("`daemon.read`"),
        "plugin.notification row must name the daemon.read gate"
    );
}
