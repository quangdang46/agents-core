//! Startup identity validation: `--provider` must name a known
//! provider (registry or `agents.providers` config key) and
//! `--caller-agent` must be non-blank and name an existing
//! agent. Both refuse with exit 2 before serving, instead of
//! silently dropping to the global tool policy / unscoped
//! caller identity.

use std::io::Write;
use std::process::{Command, Output, Stdio};

fn run_mcp(home: &std::path::Path, args: &[&str], stdin: &str) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_agents-mcp"))
        .arg("--home")
        .arg(home)
        .args(args)
        .env_remove("AGENTS_CORE_HOME")
        .env_remove("PASEO_HOME")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn agents-mcp");
    child
        .stdin
        .take()
        .unwrap()
        .write_all(stdin.as_bytes())
        .unwrap();
    child.wait_with_output().expect("wait agents-mcp")
}

#[test]
fn unknown_or_blank_provider_and_caller_are_exit_2() {
    let home = tempfile::tempdir().unwrap();
    for (args, needle) in [
        (vec!["--provider", "no-such-provider"], "--provider"),
        (vec!["--provider", "   "], "--provider"),
        (vec!["--provider", " mock "], "--provider"),
        (vec!["--caller-agent", "   "], "--caller-agent"),
        (vec!["--caller-agent", "no-such-agent"], "--caller-agent"),
    ] {
        let out = run_mcp(home.path(), &args, "");
        assert_eq!(
            out.status.code(),
            Some(2),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            String::from_utf8_lossy(&out.stderr).contains(needle),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        // Refused before serving: no JSON-RPC on stdout.
        assert!(out.stdout.is_empty(), "{args:?}");
    }
    // A registered provider serves (EOF exits 0).
    let out = run_mcp(home.path(), &["--provider", "mock"], "");
    assert!(
        out.status.success(),
        "mock: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    // A config-only provider key is known even though it is not
    // a builtin id.
    std::fs::write(
        home.path().join("config.json"),
        r#"{"version":1,"agents":{"providers":{"my-custom":{"extends":"mock"}}}}"#,
    )
    .unwrap();
    let out = run_mcp(home.path(), &["--provider", "my-custom"], "");
    assert!(
        out.status.success(),
        "my-custom: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn existing_caller_agent_serves() {
    let home = tempfile::tempdir().unwrap();
    // Create a real agent through the MCP tool surface, then
    // restart stamped with that caller (the daemon injection
    // shape).
    let request = serde_json::json!({
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": { "name": "create_agent", "arguments": {
            "provider": "mock", "cwd": home.path().to_string_lossy(),
        }},
    })
    .to_string();
    let out = run_mcp(home.path(), &[], &format!("{request}\n"));
    assert!(
        out.status.success(),
        "create: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let line = String::from_utf8_lossy(&out.stdout);
    let doc: serde_json::Value =
        serde_json::from_str(line.lines().next().expect("one response line")).unwrap();
    let structured = &doc["result"]["structuredContent"];
    let agent_id = structured["agent"]["id"]
        .as_str()
        .or_else(|| structured["agentId"].as_str())
        .or_else(|| structured["id"].as_str())
        .unwrap_or_else(|| panic!("no agent id in {doc}"))
        .to_string();
    let out = run_mcp(
        home.path(),
        &["--provider", "mock", "--caller-agent", &agent_id],
        "",
    );
    assert!(
        out.status.success(),
        "existing caller: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

/// Config-load failure exits by the typed taxonomy
/// (`cli_exit_code`, docs/cli.md), not a blanket 2: corrupt
/// JSON is a serialization error, exit 1 — the same exit the
/// CLI gives it. (An `InvalidConfig` load error stays 2.)
#[test]
fn corrupt_config_load_is_exit_1_not_blanket_2() {
    let home = tempfile::tempdir().unwrap();
    std::fs::write(home.path().join("config.json"), "{not json").unwrap();
    let out = run_mcp(home.path(), &[], "");
    assert_eq!(
        out.status.code(),
        Some(1),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("config load failed"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(out.stdout.is_empty());
}

/// Core-start failure exits by the typed taxonomy
/// (`cli_exit_code`), not a blanket 1: a layout path that is
/// a file is an IO start failure, exit 1, named as a core
/// start failure (not a config-load or identity refusal),
/// with nothing served on stdout.
#[test]
fn core_start_failure_refuses_before_serving() {
    let home = tempfile::tempdir().unwrap();
    std::fs::write(home.path().join("schedules"), "not a directory").unwrap();
    let out = run_mcp(home.path(), &[], "");
    assert_eq!(
        out.status.code(),
        Some(1),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("core start failed"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(out.stdout.is_empty());
}
