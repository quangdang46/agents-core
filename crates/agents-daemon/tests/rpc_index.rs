//! Drift test for `docs/rpc-index.md` (std-only, no daemon boot).
//!
//! The index table between the `rpc-index:begin` / `rpc-index:end`
//! markers must list exactly the `.request` dispatch literals in
//! `src/rpc.rs`, alphabetically, and its forwardable marks (with
//! the canonical grant) must match the allowlist in
//! `agents-host-link`'s `forwarded_rpc_permission`. The permission
//! column is checked against the `require_any` / `require_all` /
//! `capture_epoch_snapshot` / `capture_caller_snapshot` gate parsed from each dispatch arm
//! (combined arms, auth helper arms, and the variable-`allowed`
//! workspace arm are allowlisted with reasons in the test), and
//! each row's detail-doc link target must exist. The server-events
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

/// Whether a dotted literal is a dispatch method name rather
/// than a suffix fragment used in a comparison (for example
/// `msg_type.ends_with(".checkout.request")` in the forge
/// checkout gate). A real method has a domain segment before
/// the `.request` suffix and no empty segment: a leading dot,
/// a doubled dot, or a dot directly before the suffix all
/// mark a fragment, not a method. This also excludes the
/// bare ".request" trim literal.
fn is_dispatch_method(name: &str) -> bool {
    name.strip_suffix(".request").is_some_and(|prefix| {
        prefix.contains('.') && prefix.split('.').all(|segment| !segment.is_empty())
    })
}

/// The `.request` methods in `source`: the string literals
/// ending in `.request` that name a method (match arms, plus
/// the handful of comparison sites that repeat an arm name).
fn dispatch_methods_from(source: &str) -> BTreeSet<String> {
    dotted_literals(source)
        .into_iter()
        .filter(|name| is_dispatch_method(name))
        .collect()
}

/// The `.request` methods dispatch accepts, from `rpc.rs`.
fn dispatch_methods() -> BTreeSet<String> {
    dispatch_methods_from(&read("crates/agents-daemon/src/rpc.rs"))
}

#[test]
fn dispatch_methods_exclude_suffix_fragments() {
    // Suffix fragments from `ends_with` / trim comparisons and
    // other malformed names must not be counted as methods;
    // counting ".checkout.request" once inflated the dispatch
    // set to 103 against the index's 102.
    let source = r#"
        ".checkout.request"
        ".request"
        "forge..checkout.request"
        "forge.github..request"
        ".forge.github.pull_request.checkout.request"
        "checkout.request"
        "forge.github.pull_request.checkout.request"
        "agent.create.request"
    "#;
    let expected: BTreeSet<String> = [
        "agent.create.request".to_string(),
        "forge.github.pull_request.checkout.request".to_string(),
    ]
    .into_iter()
    .collect();
    assert_eq!(dispatch_methods_from(source), expected);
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
    // Settled turn-error codes live in core/providers, not the
    // daemon dispatch, so the extraction above misses all but
    // `turn_failed`. Pin the literals: each must still be
    // emitted by its owning source and named in both
    // docs/rpc-index.md (Errors) and docs/cli.md (exit matrix).
    let turn_code_sources = [
        read("crates/agents-core/src/orchestrator.rs"),
        read("crates/agents-providers/src/claude.rs"),
        read("crates/agents-providers/src/cli.rs"),
    ];
    let cli_doc = read("docs/cli.md");
    for code in [
        "turn_failed",
        "permission_blocked",
        "turn_aborted",
        "turn_event_budget_exceeded",
    ] {
        assert!(
            turn_code_sources
                .iter()
                .any(|source| source.contains(&format!("\"{code}\""))),
            "settled turn code `{code}` no longer emitted by core/providers"
        );
        assert!(
            cli_doc.contains(&format!("`{code}`")),
            "docs/cli.md exit matrix must name settled turn code `{code}`"
        );
        codes.insert(code.to_string());
    }
    assert!(codes.len() > 40, "error-code extraction broke: {codes:?}");
    for code in &codes {
        // Per-operation *_failed codes are covered by the
        // documented `*_failed` family, not enumerated;
        // `turn_failed` is a settled turn code and is named.
        if code.ends_with("_failed") && code != "turn_failed" {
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

/// `PERM_*` constant name -> permission value, from auth.rs.
fn perm_consts() -> BTreeMap<String, String> {
    let auth = read("crates/agents-daemon/src/auth.rs");
    auth.lines()
        .filter(|line| line.contains("pub const PERM_"))
        .filter_map(|line| {
            let name = line
                .split("pub const ")
                .nth(1)?
                .split(':')
                .next()?
                .trim()
                .to_string();
            let value = line.split('"').nth(1)?.to_string();
            Some((name, value))
        })
        .collect()
}

/// One parsed gate: `(all_of, permissions)`. A gate whose
/// argument is a variable (`allowed`) parses to an empty set;
/// the caller allowlists those arms explicitly.
/// `capture_epoch_snapshot` / `capture_caller_snapshot`
/// are any-of gates (they refuse unless the session holds
/// one of their permissions, then snapshot the authority
/// epoch), so they parse like
/// `require_any`; arms may carry both (a conditional
/// `require_any` beside the capture), and the caller unions
/// every parsed gate.
fn gates_in(body: &str, consts: &BTreeMap<String, String>) -> Vec<(bool, BTreeSet<String>)> {
    let mut gates = Vec::new();
    for (needle, all_of) in [
        ("require_any(", false),
        ("require_all(", true),
        ("capture_epoch_snapshot(", false),
        ("capture_caller_snapshot(", false),
    ] {
        let mut rest = body;
        while let Some(start) = rest.find(needle) {
            let segment = &rest[start..];
            let end = segment.find(".await").unwrap_or(segment.len());
            let segment = &segment[..end];
            let perms = segment
                .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                .filter(|token| token.starts_with("PERM_"))
                .map(|token| {
                    consts
                        .get(token)
                        .unwrap_or_else(|| panic!("unknown permission constant {token}"))
                        .clone()
                })
                .collect();
            gates.push((all_of, perms));
            rest = &rest[start + needle.len()..];
        }
    }
    gates
}

/// Dispatch arms of `dispatch_admitted_inner`: each arm's
/// `.request` methods (combined arms list several) and body.
fn dispatch_arms(source: &str) -> Vec<(Vec<String>, String)> {
    let lines: Vec<&str> = source.lines().collect();
    let fn_start = lines
        .iter()
        .position(|line| line.starts_with("async fn dispatch_admitted_inner"))
        .expect("dispatch_admitted_inner not found");
    let match_start = lines[fn_start..]
        .iter()
        .position(|line| line.trim() == "match msg_type {")
        .map(|offset| fn_start + offset)
        .expect("dispatch match not found");
    let mut arms: Vec<(Vec<String>, usize)> = Vec::new();
    let mut end = lines.len();
    let mut i = match_start + 1;
    while i < lines.len() {
        let line = lines[i];
        // The wildcard arm binds `other`; without stopping
        // there the last arm's body swallows the rest of the
        // file, test module included, and its gate calls
        // pollute that arm's parsed permissions.
        if line.starts_with("        _ =>") || line.starts_with("        other =>") {
            end = i;
            break;
        }
        if line.starts_with("        \"") {
            // Arm header, possibly combined across lines:
            // `"a" | "b" => {` or one method per line.
            let mut header = String::new();
            let mut j = i;
            loop {
                header.push_str(lines[j]);
                header.push('\n');
                if lines[j].contains("=>") || j - i > 6 {
                    break;
                }
                j += 1;
            }
            if header.contains("=>") {
                let methods: Vec<String> = dotted_literals(&header)
                    .into_iter()
                    .filter(|name| is_dispatch_method(name))
                    .collect();
                if !methods.is_empty() {
                    arms.push((methods, i));
                }
                i = j;
            }
        }
        i += 1;
    }
    arms.iter()
        .enumerate()
        .map(|(index, (methods, start))| {
            let stop = arms.get(index + 1).map(|(_, start)| *start).unwrap_or(end);
            (methods.clone(), lines[*start..stop].join("\n"))
        })
        .collect()
}

/// Body of a top-level helper fn in rpc.rs (auth handlers).
fn helper_body<'a>(source: &'a str, name: &str) -> &'a str {
    let start = source
        .find(&format!("async fn {name}("))
        .unwrap_or_else(|| panic!("helper {name} not found in rpc.rs"));
    let rest = &source[start + 1..];
    let stop = ["\nasync fn ", "\nfn "]
        .iter()
        .filter_map(|needle| rest.find(needle))
        .min()
        .map(|offset| start + 1 + offset)
        .unwrap_or(source.len());
    &source[start..stop]
}

#[test]
fn rpc_index_permission_column_matches_dispatch_gates() {
    // Combined arms: several methods share one arm and gate.
    // Each group must still be one arm; splitting it means
    // updating this list (and re-checking each gate).
    const COMBINED: &[(&[&str], &str)] = &[
        (
            &[
                "agent.detach.request",
                "agent.attention.acknowledge.request",
                "agent.mode.set.request",
                "agent.model.set.request",
            ],
            "one arm dispatching on msg_type after a shared gate",
        ),
        (
            &[
                "workspace.archive.request",
                "workspace.unarchive.request",
                "workspace.recovery.restore.request",
                "workspace.recovery.inspect.request",
            ],
            "one arm; inspect widens the allowed set (variable gate below)",
        ),
        (
            &[
                "schedule.pause.request",
                "schedule.resume.request",
                "schedule.delete.request",
            ],
            "one arm dispatching on the trimmed method name",
        ),
        (
            &[
                "plugin.provider.status.request",
                "plugin.provider.catalog.request",
            ],
            "one arm; is_status picks the response shape",
        ),
    ];
    // Helper arms: the arm only calls an auth handler; the
    // gate lives in that helper.
    const HELPER: &[(&str, &str, &str)] = &[
        (
            "daemon.auth.pairing.create.request",
            "handle_pairing_create",
            "gate inside the pairing handler",
        ),
        (
            "daemon.auth.credential.revoke.request",
            "handle_credential_revoke",
            "gate inside the handler; self-revoke excepted there",
        ),
        (
            "daemon.auth.principal.list.request",
            "handle_principal_list",
            "gate inside the handler",
        ),
        (
            "daemon.auth.principal.revoke.request",
            "handle_principal_revoke",
            "gate inside the handler",
        ),
        (
            "daemon.auth.password.set.request",
            "handle_password_set",
            "all-of gate inside the handler",
        ),
    ];
    // Variable gate: `allowed` is chosen by the inspect flag,
    // so the parsed gate has no PERM_* constants. Expected
    // sets per method; the arm body must still contain both
    // slice literals verbatim.
    const VARIABLE: &[(&str, &[&str])] = &[
        (
            "workspace.archive.request",
            &["workspace.manage", "hub.execute"],
        ),
        (
            "workspace.unarchive.request",
            &["workspace.manage", "hub.execute"],
        ),
        (
            "workspace.recovery.restore.request",
            &["workspace.manage", "hub.execute"],
        ),
        (
            "workspace.recovery.inspect.request",
            &["workspace.read", "workspace.manage", "hub.execute"],
        ),
    ];
    // No gate at all, by design.
    const NO_GATE: &[(&str, &str)] = &[
        (
            "agent.unsubscribe.request",
            "admission only; dropping own subscription needs no grant",
        ),
        (
            "daemon.auth.pairing.redeem.request",
            "pre-admission; the pairing code is the secret, arm is in dispatch, not dispatch_admitted_inner",
        ),
    ];

    let doc = read("docs/rpc-index.md");
    let rows = index_rows(&doc);
    let source = read("crates/agents-daemon/src/rpc.rs");
    let consts = perm_consts();
    let known: BTreeSet<String> = consts.values().cloned().collect();
    let arms = dispatch_arms(&source);

    // Every doc row is covered exactly once by an arm, plus
    // the pre-admission redeem arm outside the admitted match.
    let mut covered: BTreeMap<String, usize> = BTreeMap::new();
    for (methods, _) in &arms {
        for method in methods {
            *covered.entry(method.clone()).or_default() += 1;
        }
    }
    for row in &rows {
        if row.method == "daemon.auth.pairing.redeem.request" {
            assert!(
                !covered.contains_key(&row.method),
                "redeem moved into the admitted match; update NO_GATE"
            );
            continue;
        }
        assert_eq!(
            covered.get(&row.method),
            Some(&1),
            "{}: covered {:?} times by dispatch arms",
            row.method,
            covered.get(&row.method)
        );
    }
    assert_eq!(
        covered.len() + 1,
        rows.len(),
        "dispatch arms and index rows diverge"
    );

    // Combined groups are still single arms.
    for (group, reason) in COMBINED {
        let arm = arms
            .iter()
            .find(|(methods, _)| methods.contains(&group[0].to_string()))
            .unwrap_or_else(|| panic!("{}: no arm ({reason})", group[0]));
        let arm_set: BTreeSet<&str> = arm.0.iter().map(String::as_str).collect();
        let group_set: BTreeSet<&str> = group.iter().copied().collect();
        assert_eq!(arm_set, group_set, "combined arm drift ({reason})");
    }

    for row in &rows {
        let cell_perms: BTreeSet<String> = row
            .permission
            .split('`')
            .filter(|token| known.contains(*token))
            .map(str::to_string)
            .collect();
        if let Some((_, reason)) = NO_GATE.iter().find(|(method, _)| *method == row.method) {
            assert!(
                cell_perms.is_empty() && row.permission.contains("none"),
                "{}: no-gate row must say none ({reason}): {}",
                row.method,
                row.permission
            );
            if let Some((_, body)) = arms
                .iter()
                .find(|(methods, _)| methods.contains(&row.method))
            {
                assert!(
                    gates_in(body, &consts).is_empty(),
                    "{}: gained a gate; update NO_GATE ({reason})",
                    row.method
                );
            }
            continue;
        }
        let (methods, body) = arms
            .iter()
            .find(|(methods, _)| methods.contains(&row.method))
            .unwrap_or_else(|| panic!("{}: no dispatch arm", row.method));
        let _ = methods;
        let gates = if let Some((_, helper, reason)) =
            HELPER.iter().find(|(method, _, _)| *method == row.method)
        {
            assert!(
                body.contains(&format!("{helper}(")),
                "{}: arm no longer calls {helper} ({reason})",
                row.method
            );
            gates_in(helper_body(&source, helper), &consts)
        } else if let Some((_, expected)) =
            VARIABLE.iter().find(|(method, _)| *method == row.method)
        {
            // The variable gate's two slice literals, verbatim.
            for slice in [
                "&[PERM_WORKSPACE_READ, PERM_WORKSPACE_MANAGE, PERM_HUB_EXECUTE]",
                "&[PERM_WORKSPACE_MANAGE, PERM_HUB_EXECUTE]",
            ] {
                assert!(
                    body.contains(slice),
                    "{}: variable-allowed slice {slice} changed; update VARIABLE",
                    row.method
                );
            }
            // The slices must still be gated on, not just
            // present: every parsed gate in the arm takes the
            // variable (empty permission set), and at least
            // one such gate remains.
            let variable_gates = gates_in(body, &consts);
            assert!(
                !variable_gates.is_empty()
                    && variable_gates.iter().all(|(_, perms)| perms.is_empty()),
                "{}: variable-allowed arm gates changed: {variable_gates:?}; update VARIABLE",
                row.method
            );
            vec![(
                false,
                expected.iter().map(|perm| perm.to_string()).collect(),
            )]
        } else {
            gates_in(body, &consts)
        };
        assert!(
            !gates.is_empty(),
            "{}: no require_any/require_all/capture_epoch_snapshot/capture_caller_snapshot gate parsed from its arm",
            row.method
        );
        let gate_perms: BTreeSet<String> = gates
            .iter()
            .flat_map(|(_, perms)| perms.iter().cloned())
            .collect();
        assert_eq!(
            cell_perms, gate_perms,
            "{}: permission cell `{}` drifted from dispatch gate(s) {gates:?}",
            row.method, row.permission
        );
        // Any-of vs all-of must be visible in the cell.
        let all_of = gates.iter().any(|(all_of, _)| *all_of);
        assert_eq!(
            all_of,
            row.permission.contains("(all-of)"),
            "{}: all-of gate vs cell `{}`",
            row.method,
            row.permission
        );
    }
}
