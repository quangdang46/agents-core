use paseo_core_protocol::tool_call_parsers::{
    extract_todos, extract_todos_json, strip_cwd_prefix, strip_shell_wrapper_prefix,
};
use serde_json::json;

#[test]
fn strips_wrapper_and_cd_prefix() {
    assert_eq!(
        strip_shell_wrapper_prefix("/bin/zsh -lc \"cd /tmp/repo && npm test\""),
        "npm test"
    );
}

#[test]
fn strips_wrapper_without_cd() {
    assert_eq!(strip_shell_wrapper_prefix("/bin/bash ls -la"), "ls -la");
    assert_eq!(
        strip_shell_wrapper_prefix("/bin/sh -c 'echo hi'"),
        "echo hi"
    );
    assert_eq!(
        strip_shell_wrapper_prefix("/bin/zsh   npm  test"),
        "npm  test"
    );
}

#[test]
fn no_wrapper_match_returns_unchanged() {
    assert_eq!(strip_shell_wrapper_prefix("ls -la"), "ls -la");
    assert_eq!(strip_shell_wrapper_prefix("/bin/fish ls"), "/bin/fish ls");
    assert_eq!(strip_shell_wrapper_prefix("/bin/zsh"), "/bin/zsh");
    assert_eq!(strip_shell_wrapper_prefix(""), "");
    // cd-strip only applies after a wrapper match.
    assert_eq!(
        strip_shell_wrapper_prefix("cd /tmp && npm test"),
        "cd /tmp && npm test"
    );
}

#[test]
fn cd_prefix_variants() {
    // bare operand
    assert_eq!(
        strip_shell_wrapper_prefix("/bin/zsh -lc 'cd /tmp/repo && npm test'"),
        "npm test"
    );
    // quoted operands (the wrapper's outer quotes are peeled first)
    assert_eq!(
        strip_shell_wrapper_prefix("/bin/zsh -lc 'cd \"/tmp/my repo\" && npm test'"),
        "npm test"
    );
    assert_eq!(
        strip_shell_wrapper_prefix("/bin/bash -c \"cd '/tmp/my repo' && make\""),
        "make"
    );
    // no && -> kept
    assert_eq!(
        strip_shell_wrapper_prefix("/bin/zsh -lc \"cd /tmp/repo; npm test\""),
        "cd /tmp/repo; npm test"
    );
    // && without trailing space -> kept (pattern needs \s+ after &&)
    assert_eq!(
        strip_shell_wrapper_prefix("/bin/zsh -lc \"cd /tmp/repo &&npm test\""),
        "cd /tmp/repo &&npm test"
    );
    // cd with no whitespace after -> kept
    assert_eq!(
        strip_shell_wrapper_prefix("/bin/zsh -lc \"cd/tmp && npm test\""),
        "cd/tmp && npm test"
    );
    // empty quoted operand "" fails "[^"]+" but regex alternation backtracks
    // to \S+, which matches `""` itself, so the prefix still strips
    assert_eq!(
        strip_shell_wrapper_prefix("/bin/zsh -lc 'cd \"\" && npm test'"),
        "npm test"
    );
}

#[test]
fn wrapper_quote_and_whitespace_edges() {
    // mismatched outer quotes are not peeled
    assert_eq!(
        strip_shell_wrapper_prefix("/bin/zsh -lc \"npm test'"),
        "\"npm test'"
    );
    // single-char rest is not peeled
    assert_eq!(strip_shell_wrapper_prefix("/bin/sh -c x"), "x");
    // flag group is optional and only one group is consumed
    assert_eq!(strip_shell_wrapper_prefix("/bin/bash -lc -x ls"), "-x ls");
    // non-alpha flag char breaks the optional group (regex backtracks)
    assert_eq!(strip_shell_wrapper_prefix("/bin/bash -1 ls"), "-1 ls");
    // trailing whitespace inside quotes is preserved by trim-then-unquote:
    // trim happens before unquoting, so inner trailing space survives
    assert_eq!(strip_shell_wrapper_prefix("/bin/sh -c \"ls \""), "ls ");
}

#[test]
fn strips_cwd_prefixes() {
    assert_eq!(
        strip_cwd_prefix("/tmp/repo/src/index.ts", Some("/tmp/repo")),
        "src/index.ts"
    );
    assert_eq!(strip_cwd_prefix("/tmp/repo", Some("/tmp/repo")), ".");
    // trailing slashes on cwd are normalized away
    assert_eq!(strip_cwd_prefix("/tmp/repo/src", Some("/tmp/repo/")), "src");
    // no match -> original path returned untouched
    assert_eq!(
        strip_cwd_prefix("/other/file.ts", Some("/tmp/repo")),
        "/other/file.ts"
    );
    // backslashes are normalized for the comparison
    assert_eq!(
        strip_cwd_prefix("C:\\repo\\src\\a.ts", Some("C:\\repo")),
        "src/a.ts"
    );
    // absent/empty cwd or empty path -> unchanged
    assert_eq!(strip_cwd_prefix("/tmp/repo/src", None), "/tmp/repo/src");
    assert_eq!(strip_cwd_prefix("/tmp/repo/src", Some("")), "/tmp/repo/src");
    assert_eq!(strip_cwd_prefix("", Some("/tmp/repo")), "");
    // prefix must end at a slash boundary
    assert_eq!(
        strip_cwd_prefix("/tmp/repository/x", Some("/tmp/repo")),
        "/tmp/repository/x"
    );
}

#[test]
fn extracts_valid_todos() {
    let value = json!({
        "todos": [
            { "content": "Task 1", "status": "pending" },
            { "content": "Task 2", "status": "completed", "activeForm": "Doing task 2" }
        ]
    });
    let todos = extract_todos(&value);
    assert_eq!(todos.len(), 2);
    assert_eq!(todos[0].status, "pending");
    assert_eq!(todos[0].active_form, None);
    assert_eq!(todos[1].active_form.as_deref(), Some("Doing task 2"));
    assert_eq!(
        extract_todos_json(&value),
        json!([
            { "content": "Task 1", "status": "pending" },
            { "content": "Task 2", "status": "completed", "activeForm": "Doing task 2" }
        ])
    );
}

#[test]
fn extract_todos_rejects_invalid_shapes() {
    assert_eq!(extract_todos_json(&json!({ "plan": [] })), json!([]));
    assert_eq!(extract_todos_json(&json!(null)), json!([]));
    assert_eq!(extract_todos_json(&json!([1, 2])), json!([]));
    assert_eq!(extract_todos_json(&json!({ "todos": "nope" })), json!([]));
    // bad status anywhere empties the whole result (safeParse all-or-nothing)
    assert_eq!(
        extract_todos_json(&json!({
            "todos": [
                { "content": "ok", "status": "pending" },
                { "content": "bad", "status": "done" }
            ]
        })),
        json!([])
    );
    // missing content
    assert_eq!(
        extract_todos_json(&json!({ "todos": [{ "status": "pending" }] })),
        json!([])
    );
    // non-string content
    assert_eq!(
        extract_todos_json(&json!({
            "todos": [{ "content": 42, "status": "pending" }]
        })),
        json!([])
    );
    // non-string activeForm
    assert_eq!(
        extract_todos_json(&json!({
            "todos": [{ "content": "x", "status": "pending", "activeForm": 7 }]
        })),
        json!([])
    );
}

#[test]
fn extract_todos_strips_unknown_keys_and_allows_empty() {
    assert_eq!(
        extract_todos_json(&json!({
            "todos": [{ "content": "x", "status": "in_progress", "extra": true }],
            "other": 1
        })),
        json!([{ "content": "x", "status": "in_progress" }])
    );
    assert_eq!(extract_todos_json(&json!({ "todos": [] })), json!([]));
}
