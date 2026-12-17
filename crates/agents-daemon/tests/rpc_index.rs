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

fn snake_to_camel(name: &str) -> String {
    let mut out = String::new();
    for (i, part) in name.split('_').enumerate() {
        if i == 0 {
            out.push_str(part);
        } else {
            let mut chars = part.chars();
            if let Some(first) = chars.next() {
                out.extend(first.to_uppercase());
                out.push_str(chars.as_str());
            }
        }
    }
    out
}

#[test]
fn server_features_table_matches_protocol_struct() {
    let proto = read("crates/agents-daemon/src/protocol.rs");
    let struct_start = proto.find("pub struct ServerFeatures").unwrap();
    let struct_end = proto[struct_start..]
        .find("impl Default for ServerFeatures")
        .unwrap()
        + struct_start;
    let fields: Vec<String> = proto[struct_start..struct_end]
        .lines()
        .filter_map(|line| {
            line.trim()
                .strip_prefix("pub ")
                .and_then(|rest| rest.strip_suffix(": bool,"))
                .map(|name| snake_to_camel(name.trim()))
        })
        .collect();
    assert!(!fields.is_empty());
    let default_start = struct_end;
    let default_end = proto[default_start..].find("\n}\n").unwrap() + default_start;
    let defaults: BTreeMap<String, String> = proto[default_start..default_end]
        .lines()
        .filter_map(|line| {
            let (name, value) = line.trim().trim_end_matches(',').split_once(": ")?;
            (value == "true" || value == "false")
                .then(|| (snake_to_camel(name.trim()), value.to_string()))
        })
        .collect();

    let doc = read("docs/protocol-compatibility.md");
    let begin = doc.find("<!-- server-features:begin -->").unwrap();
    let end = doc.find("<!-- server-features:end -->").unwrap();
    let rows: Vec<(String, String)> = doc[begin..end]
        .lines()
        .filter(|line| line.starts_with("| `"))
        .map(|line| {
            let cells: Vec<&str> = line.split('|').map(str::trim).collect();
            (
                cells[1].trim_matches('`').to_string(),
                cells[2].trim_matches('`').to_string(),
            )
        })
        .collect();
    let expected: Vec<(String, String)> = fields
        .iter()
        .map(|field| {
            (
                field.clone(),
                defaults
                    .get(field)
                    .unwrap_or_else(|| panic!("no Default value for {field}"))
                    .clone(),
            )
        })
        .collect();
    assert_eq!(rows, expected, "ServerFeatures table drift");
}

#[test]
fn rpc_index_names_every_error_code() {
    let doc = read("docs/rpc-index.md");
    let mut codes: BTreeSet<String> = BTreeSet::new();
    // Dispatch/auth error-code literals.
    for source in [
        read("crates/agents-daemon/src/rpc.rs"),
        read("crates/agents-daemon/src/server.rs"),
        read("crates/agents-daemon/src/auth.rs"),
    ] {
        for literal in dotted_literals(&source) {
            let _ = literal;
        }
        for token in source.split('"') {
            let code = token;
            if !code.is_empty()
                && code
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
                && (code.ends_with("_error")
                    || code.ends_with("_failed")
                    || code.ends_with("_not_found")
                    || code.starts_with("invalid_")
                    || code.starts_with("unknown_")
                    || code.starts_with("too_many_")
                    // *_required codes, minus the auth_required
                    // config field name (not an emitted code).
                    || (code.ends_with("_required") && code != "auth_required")
                    || matches!(
                        code,
                        "permission_denied"
                            | "resource_limit"
                            | "channel_limit"
                            | "throttled"
                            | "unauthorized"
                            | "incorrect_password"
                            | "attachments_unsupported"
                            | "invitation_expired"
                            | "invitation_used"
                            | "managed_by_env"
                            | "message_id_conflict"
                            | "agent_request_outcome_unknown"
                            | "rewind_unsupported"
                            | "fork_unsupported"
                            | "rate_limited"
                            | "turn_failed"
                            | "not_found"
                            | "password_changed"
                    ))
            {
                codes.insert(code.to_string());
            }
        }
    }
    // AuthError::code() match arms: every snake literal there
    // is an emitted code (bare `not_found` slipped the suffix
    // heuristic before).
    let auth_rs = read("crates/agents-daemon/src/auth.rs");
    let code_start = auth_rs.find("pub fn code(&self)").unwrap();
    let code_end = auth_rs[code_start..].find("\n    }").unwrap() + code_start;
    for token in auth_rs[code_start..code_end].split('"') {
        if !token.is_empty()
            && token
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        {
            codes.insert(token.to_string());
        }
    }
    // Typed core wire codes.
    let error_rs = read("crates/agents-core/src/error.rs");
    let wire_start = error_rs.find("pub fn wire_code(&self)").unwrap();
    let wire_end = error_rs[wire_start..].find("pub fn wire_code_or").unwrap() + wire_start;
    for token in error_rs[wire_start..wire_end].split('"') {
        if !token.is_empty()
            && token
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        {
            codes.insert(token.to_string());
        }
    }
    assert!(codes.len() > 40, "error-code extraction broke: {codes:?}");
    for code in &codes {
        // Per-operation *_failed codes are covered by the
        // documented `*_failed` family, not enumerated.
        if code.ends_with("_failed") {
            continue;
        }
        assert!(
            doc.contains(&format!("`{code}`")),
            "docs/rpc-index.md Errors section must name `{code}`"
        );
    }
}

#[test]
fn rpc_index_permission_cells_name_known_permissions() {
    let doc = read("docs/rpc-index.md");
    let auth = read("crates/agents-daemon/src/auth.rs");
    let known: BTreeSet<String> = auth
        .lines()
        .filter(|line| line.contains("pub const PERM_"))
        .filter_map(|line| line.split('"').nth(1).map(str::to_string))
        .collect();
    assert!(known.len() >= 8, "permission extraction broke: {known:?}");
    for row in index_rows(&doc) {
        // Every backticked dotted token in the permission cell
        // must be a real daemon permission (catches renamed /
        // typo'd grants in the hand-maintained column).
        for token in row.permission.split('`') {
            if token.contains('.') && token.bytes().all(|b| b.is_ascii_lowercase() || b == b'.') {
                assert!(
                    known.contains(token),
                    "{}: permission cell names unknown permission `{token}`",
                    row.method
                );
            }
        }
    }
}
