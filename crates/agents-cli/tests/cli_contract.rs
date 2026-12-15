//! CLI contract: bare commands print help (exit 0), typos in
//! enumerated flags are usage errors (exit 2) with no side
//! effects, and a corrupt config fails instead of silently
//! falling back to defaults.

use std::process::{Command, Output};

struct TempHome(std::path::PathBuf);
impl TempHome {
    fn new() -> Self {
        use std::sync::atomic::{AtomicU64, Ordering};
        static N: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "agents-cli-contract-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
    fn path(&self) -> &std::path::Path {
        &self.0
    }
}
impl Drop for TempHome {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn agents(home: &std::path::Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_agents"))
        .arg("--home")
        .arg(home)
        .args(args)
        .output()
        .unwrap()
}

#[test]
fn bare_and_group_commands_print_help() {
    let home = TempHome::new();
    for args in Vec::<Vec<&str>>::from([
        vec![],
        vec!["daemon"],
        vec!["plugin", "settings"],
        vec!["workspace", "labels"],
    ]) {
        let out = agents(home.path(), &args);
        assert!(
            out.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            String::from_utf8_lossy(&out.stdout).contains("Usage:"),
            "{args:?} should print help"
        );
    }
}

#[test]
fn enumerated_flag_typos_are_usage_errors_without_side_effects() {
    let home = TempHome::new();
    let scratch = home.path().join("ws");
    std::fs::create_dir_all(&scratch).unwrap();
    for args in Vec::<Vec<&str>>::from([
        vec![
            "workspace",
            "create",
            scratch.to_str().unwrap(),
            "--kind",
            "worktre",
        ],
        vec![
            "forge", "github", "pr", "merge", "--repo", "o/r", "--number", "1", "--method", "sqash",
        ],
        vec![
            "forge", "githb", "pr", "view", "--repo", "o/r", "--number", "1",
        ],
        vec!["run", "hi", "--agent-id", "x", "--provider", "claude"],
        vec!["daemon", "pair", "--kind", "devce"],
        vec!["daemon", "pair", "--ttl-secs", "99999"],
        vec!["daemon", "revoke"],
        vec!["skills", "select"],
        vec!["schedule", "create", "--prompt", "hi"],
        vec!["workspace", "labels", "create", "bug", "--color", "gren"],
    ]) {
        let out = agents(home.path(), &args);
        assert_eq!(
            out.status.code(),
            Some(2),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    // The workspace typo must not have created a workspace.
    let out = agents(home.path(), &["--json", "workspace", "ls"]);
    assert!(out.status.success());
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "[]");
}

#[test]
fn corrupt_config_fails_instead_of_defaulting() {
    let home = TempHome::new();
    std::fs::write(home.path().join("config.json"), "{not json").unwrap();
    let out = agents(home.path(), &["ls"]);
    assert!(!out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("serialization"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn daemon_held_home_routes_or_fails_closed_never_secondary() {
    // Hold the daemon home flock ourselves: CLI create must try
    // the daemon (unreachable here) and fail closed, not create
    // a secondary agent the daemon cannot see.
    let home = TempHome::new();
    let _lock = agents_fs::file_lock::FileLock::try_acquire(&home.path().join("paseo.pid"))
        .unwrap()
        .expect("lock free");
    let out = Command::new(env!("CARGO_BIN_EXE_agents"))
        .arg("--home")
        .arg(home.path())
        .arg("--daemon-url")
        .arg("ws://127.0.0.1:9")
        .args(["create", "--provider", "mock"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("refusing secondary fallback"), "{stderr}");
    assert!(
        !home.path().join("agents").exists()
            || std::fs::read_dir(home.path().join("agents"))
                .unwrap()
                .next()
                .is_none()
    );
}

#[test]
fn exit_codes_and_json_error_surface() {
    let home = TempHome::new();
    // wait/stop on unknown agent: exit 3, one JSON doc with code.
    for args in [
        vec!["--json", "wait", "nope", "--timeout-secs", "0"],
        vec!["--json", "stop", "nope"],
    ] {
        let out = agents(home.path(), &args);
        assert_eq!(out.status.code(), Some(3), "{args:?}");
        let doc: serde_json::Value = serde_json::from_slice(&out.stdout).expect("one JSON doc");
        assert_eq!(doc["code"], "agent_not_found", "{args:?}: {doc}");
    }
    // host remove missing: exit 3 with removed:false.
    let out = agents(home.path(), &["--json", "host", "remove", "nope"]);
    assert_eq!(out.status.code(), Some(3));
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc["removed"], false);
    // Known idle agent: stop idempotent 0, wait 0.
    let out = agents(home.path(), &["--json", "run", "--provider", "mock", "hi"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let id = doc["agentId"].as_str().unwrap().to_string();
    let out = agents(home.path(), &["--json", "stop", &id]);
    assert_eq!(out.status.code(), Some(0));
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc["interrupted"], false);
    let out = agents(home.path(), &["--json", "wait", &id, "--timeout-secs", "5"]);
    assert_eq!(out.status.code(), Some(0));
}

#[test]
fn create_rejects_missing_cwd_and_unknown_mode() {
    let home = TempHome::new();
    let out = agents(
        home.path(),
        &[
            "--json",
            "run",
            "--provider",
            "mock",
            "--cwd",
            "/definitely/not/here-xyz",
            "hi",
        ],
    );
    assert_eq!(
        out.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(
        doc["error"].as_str().unwrap().contains("does not exist"),
        "{doc}"
    );
    let cwd = home.path().to_str().unwrap().to_string();
    let out = agents(
        home.path(),
        &[
            "--json",
            "create",
            "--provider",
            "mock",
            "--cwd",
            &cwd,
            "--mode",
            "nope-mode",
        ],
    );
    // Mock declares no modes in some builds: either rejected as
    // unknown mode, or created. When rejected it must be exit 2
    // naming the mode, never a silent success with a bad mode
    // recorded for a provider that declares modes.
    if !out.status.success() {
        assert_eq!(out.status.code(), Some(2));
        let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert!(
            doc["error"].as_str().unwrap().contains("nope-mode"),
            "{doc}"
        );
    }
}

/// Regression (real dogfood 2026-12-15): a turn that settles in
/// error — Claude permission-blocked, Codex bad model — made
/// `agents run` exit 0 on both the secondary and daemon-routed
/// paths, so scripts read failure as success. Both paths must
/// exit nonzero and carry `error` + machine `code` in `--json`.
#[test]
fn run_turn_error_exits_nonzero_secondary_and_routed() {
    let home = TempHome::new();
    let script = home.path().join("fake-claude.sh");
    std::fs::write(
        &script,
        "#!/bin/sh\nwhile IFS= read -r line; do\n  echo '{\"type\":\"result\",\"subtype\":\"success\",\"is_error\":false,\"result\":\"blocked\",\"session_id\":\"sess-1\",\"permission_denials\":[{\"tool_name\":\"Bash\",\"tool_use_id\":\"t1\"}]}'\ndone\n",
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    std::fs::write(
        home.path().join("config.json"),
        serde_json::json!({"agents": {"providers": {"fakeclaude": {
            "extends": "claude",
            "command": [script.to_str().unwrap()],
            "models": ["xxx"],
        }}}})
        .to_string(),
    )
    .unwrap();
    let cwd = home.path().to_str().unwrap().to_string();

    // Secondary (no daemon): --json and human forms.
    let out = agents(
        home.path(),
        &[
            "--json",
            "run",
            "write a file",
            "--provider",
            "fakeclaude",
            "--cwd",
            &cwd,
        ],
    );
    assert_eq!(
        out.status.code(),
        Some(1),
        "stdout: {} stderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).expect("one JSON doc");
    assert_eq!(doc["code"], "permission_blocked", "{doc}");
    assert!(
        doc["error"]
            .as_str()
            .unwrap()
            .contains("permission blocked"),
        "{doc}"
    );
    assert!(doc["agentId"].as_str().is_some(), "{doc}");
    let out = agents(
        home.path(),
        &[
            "run",
            "write a file",
            "--provider",
            "fakeclaude",
            "--cwd",
            &cwd,
        ],
    );
    assert_eq!(out.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("permission blocked"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );

    // Routed (daemon holds the home): same contract.
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let mut daemon = Command::new(env!("CARGO_BIN_EXE_agents"))
        .arg("--home")
        .arg(home.path())
        .args(["daemon", "start", "--port", &port.to_string()])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let url = format!("ws://127.0.0.1:{port}");
    let mut routed = None;
    for _ in 0..50 {
        std::thread::sleep(std::time::Duration::from_millis(200));
        // Only once the daemon accepts connections (and holds
        // the home flock) is `run` the routed path under test.
        if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
            std::thread::sleep(std::time::Duration::from_millis(300));
            routed = Some(
                Command::new(env!("CARGO_BIN_EXE_agents"))
                    .arg("--home")
                    .arg(home.path())
                    .arg("--daemon-url")
                    .arg(&url)
                    .args([
                        "--json",
                        "run",
                        "write a file",
                        "--provider",
                        "fakeclaude",
                        "--cwd",
                        &cwd,
                    ])
                    .output()
                    .unwrap(),
            );
            break;
        }
    }
    let _ = daemon.kill();
    let _ = daemon.wait();
    let out = routed.expect("daemon came up");
    assert_eq!(
        out.status.code(),
        Some(1),
        "stdout: {} stderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).expect("one JSON doc");
    assert_eq!(doc["code"], "permission_blocked", "{doc}");
    assert!(
        doc["error"]
            .as_str()
            .unwrap()
            .contains("permission blocked"),
        "{doc}"
    );
}

/// Loop-27 matrix: schedule pause/resume/delete honor --json,
/// doctor single-bad is one document + exit 1, revoke not-found
/// is exit 3, and CLI validation failures are exit 2.
#[test]
fn json_exit_matrix_schedule_doctor_revoke_validation() {
    let home = TempHome::new();
    let cwd = home.path().to_str().unwrap().to_string();
    let out = agents(
        home.path(),
        &[
            "--json",
            "schedule",
            "create",
            "--prompt",
            "hi",
            "--every-ms",
            "60000",
            "--provider",
            "mock",
            "--cwd",
            &cwd,
        ],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let id = doc["id"].as_str().unwrap().to_string();
    for (verb, status) in [("pause", "paused"), ("resume", "active")] {
        let out = agents(home.path(), &["--json", "schedule", verb, &id]);
        assert_eq!(out.status.code(), Some(0), "{verb}");
        let doc: serde_json::Value = serde_json::from_slice(&out.stdout).expect("one JSON doc");
        assert_eq!(doc["id"], id, "{verb}: {doc}");
        assert_eq!(doc["status"], status, "{verb}: {doc}");
    }
    let out = agents(home.path(), &["--json", "schedule", "delete", &id]);
    assert_eq!(out.status.code(), Some(0));
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc["scheduleId"], id);
    assert_eq!(doc["deleted"], true);
    // Deleting again is not-found exit 3 with a machine code.
    let out = agents(home.path(), &["--json", "schedule", "delete", &id]);
    assert_eq!(out.status.code(), Some(3));
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc["code"], "schedule_not_found", "{doc}");

    // Doctor: one bad provider = one JSON doc, exit 1; mock ok.
    let out = agents(home.path(), &["--json", "provider", "doctor", "nope-xyz"]);
    assert_eq!(out.status.code(), Some(1));
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).expect("exactly one JSON doc");
    assert_eq!(doc[0]["provider"], "nope-xyz", "{doc}");
    assert_eq!(doc[0]["status"], "unknown-binary", "{doc}");
    let out = agents(home.path(), &["--json", "provider", "doctor", "mock"]);
    assert_eq!(out.status.code(), Some(0));
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc[0]["status"], "ok", "{doc}");

    // Revoke unknown principal/credential: exit 3, one doc.
    for flag in ["--principal-id", "--credential-id"] {
        let out = agents(home.path(), &["--json", "daemon", "revoke", flag, "nope"]);
        assert_eq!(out.status.code(), Some(3), "{flag}");
        let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(doc["revoked"], false, "{flag}: {doc}");
    }

    // CLI validation is exit 2 (invalid_config), not generic 1:
    // empty switch prompt, plugin JSON args, pair validation,
    // host credential-env unset.
    for args in [
        vec!["--json", "switch", "some-agent", "mock", "--prompt", "  "],
        vec!["--json", "plugin", "call", "p", "echo", "{not json"],
        vec!["--json", "plugin", "settings", "set", "p", "{not json"],
        vec![
            "--json",
            "plugin",
            "provider",
            "session-run",
            "p",
            "prov",
            "{not json",
        ],
        vec!["--json", "plugin", "worktree", "create", "p", "{not json"],
        vec!["--json", "daemon", "pair", "--permissions", ""],
        vec!["--json", "daemon", "pair", "--permissions", "bogus.perm"],
        vec![
            "--json",
            "host",
            "add",
            "src",
            "ws://127.0.0.1:6767",
            "--credential-env",
            "AGENTS_CLI_CONTRACT_UNSET_VAR_XYZ",
        ],
    ] {
        let out = agents(home.path(), &args);
        assert_eq!(
            out.status.code(),
            Some(2),
            "{args:?}: {} {}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let doc: serde_json::Value = serde_json::from_slice(&out.stdout).expect("one JSON doc");
        assert_eq!(doc["code"], "invalid_config", "{args:?}: {doc}");
    }
}

/// Label/rewind not-found are exit 3 with machine codes, local.
#[test]
fn label_and_rewind_not_found_exit_3() {
    let home = TempHome::new();
    let out = agents(
        home.path(),
        &["--json", "workspace", "labels", "delete", "nope"],
    );
    assert_eq!(out.status.code(), Some(3));
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc["code"], "workspace_label_not_found", "{doc}");

    let out = agents(home.path(), &["--json", "run", "--provider", "mock", "hi"]);
    assert!(out.status.success());
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let id = doc["agentId"].as_str().unwrap().to_string();
    let out = agents(home.path(), &["--json", "rewind", &id, "no-such-message"]);
    assert_eq!(
        out.status.code(),
        Some(3),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc["code"], "message_not_found", "{doc}");
}

/// Plugin usage/provider/worktree with a daemon holding the home
/// route to it or fail closed — never a duplicate local manager
/// (which here would answer empty reports / spawn plugins).
/// Routed plugin JSON parse errors are still exit 2.
#[test]
fn plugin_usage_provider_worktree_fail_closed_when_daemon_holds_home() {
    let home = TempHome::new();
    let _lock = agents_fs::file_lock::FileLock::try_acquire(&home.path().join("paseo.pid"))
        .unwrap()
        .expect("lock free");
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_agents"))
            .arg("--home")
            .arg(home.path())
            .arg("--daemon-url")
            .arg("ws://127.0.0.1:9")
            .args(args)
            .output()
            .unwrap()
    };
    for args in [
        vec!["--json", "plugin", "usage", "reports"],
        vec!["--json", "plugin", "usage", "check", "p", "src"],
        vec!["--json", "plugin", "provider", "status", "p", "prov"],
        vec!["--json", "plugin", "provider", "catalog", "p", "prov"],
        vec!["--json", "plugin", "worktree", "create", "p", "{}"],
    ] {
        let out = run(&args);
        assert_ne!(out.status.code(), Some(0), "{args:?} must fail closed");
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            !stdout.contains("\"reports\""),
            "{args:?} answered locally: {stdout}"
        );
        assert!(
            stdout.contains("daemon") || String::from_utf8_lossy(&out.stderr).contains("daemon"),
            "{args:?}: {stdout} {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    // Routed call/settings JSON parse: exit 2 before any daemon call.
    for args in [
        vec!["--json", "plugin", "call", "p", "echo", "{not json"],
        vec!["--json", "plugin", "settings", "set", "p", "{not json"],
    ] {
        let out = run(&args);
        assert_eq!(out.status.code(), Some(2), "{args:?}");
        let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(doc["code"], "invalid_config", "{args:?}: {doc}");
    }
}

/// Settled-error switch (local + routed), wait error/code, and
/// routed queue-promote not-found taxonomy, against a fake
/// Claude that permission-blocks every turn.
#[test]
fn switch_settled_error_and_wait_error_code() {
    let home = TempHome::new();
    let script = home.path().join("fake-claude.sh");
    std::fs::write(
        &script,
        "#!/bin/sh\nwhile IFS= read -r line; do\n  echo '{\"type\":\"result\",\"subtype\":\"success\",\"is_error\":false,\"result\":\"blocked\",\"session_id\":\"sess-1\",\"permission_denials\":[{\"tool_name\":\"Bash\",\"tool_use_id\":\"t1\"}]}'\ndone\n",
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    std::fs::write(
        home.path().join("config.json"),
        serde_json::json!({"agents": {"providers": {"fakeclaude": {
            "extends": "claude",
            "command": [script.to_str().unwrap()],
            "models": ["xxx"],
        }}}})
        .to_string(),
    )
    .unwrap();
    let cwd = home.path().to_str().unwrap().to_string();
    let out = agents(
        home.path(),
        &["--json", "create", "--provider", "mock", "--cwd", &cwd],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let id = doc["id"].as_str().unwrap().to_string();

    // Local switch settling in error: exit 1, error+code in JSON.
    let out = agents(
        home.path(),
        &[
            "--json",
            "switch",
            &id,
            "fakeclaude",
            "--prompt",
            "write a file",
        ],
    );
    assert_eq!(
        out.status.code(),
        Some(1),
        "{} {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).expect("one JSON doc");
    assert_eq!(doc["code"], "permission_blocked", "{doc}");
    assert!(
        doc["error"]
            .as_str()
            .unwrap()
            .contains("permission blocked"),
        "{doc}"
    );
    assert_eq!(doc["canceled"], false, "{doc}");
    assert_eq!(doc["queued"], false, "{doc}");

    // Wait on the error-settled agent: exit 1, error+code.
    let out = agents(home.path(), &["--json", "wait", &id, "--timeout-secs", "5"]);
    assert_eq!(out.status.code(), Some(1));
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc["status"], "error", "{doc}");
    assert_eq!(doc["code"], "permission_blocked", "{doc}");
    assert!(
        doc["error"]
            .as_str()
            .unwrap()
            .contains("permission blocked"),
        "{doc}"
    );

    // Routed switch (daemon holds home): same contract, plus
    // queue-promote of an unknown message is exit 3.
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let mut daemon = Command::new(env!("CARGO_BIN_EXE_agents"))
        .arg("--home")
        .arg(home.path())
        .args(["daemon", "start", "--port", &port.to_string()])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let url = format!("ws://127.0.0.1:{port}");
    let mut results = None;
    for _ in 0..50 {
        std::thread::sleep(std::time::Duration::from_millis(200));
        if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
            std::thread::sleep(std::time::Duration::from_millis(300));
            let run_routed = |args: &[&str]| {
                Command::new(env!("CARGO_BIN_EXE_agents"))
                    .arg("--home")
                    .arg(home.path())
                    .arg("--daemon-url")
                    .arg(&url)
                    .args(args)
                    .output()
                    .unwrap()
            };
            // Switch back to mock first (settles ok), then to
            // fakeclaude (settles in error) so the routed switch
            // is a real cross-provider dispatch.
            let back = run_routed(&["--json", "switch", &id, "mock", "--prompt", "hi"]);
            let routed = run_routed(&[
                "--json",
                "switch",
                &id,
                "fakeclaude",
                "--prompt",
                "write a file",
            ]);
            let promote = run_routed(&["--json", "queue", "promote", &id, "no-such-message"]);
            results = Some((back, routed, promote));
            break;
        }
    }
    let _ = daemon.kill();
    let _ = daemon.wait();
    let (back, routed, promote) = results.expect("daemon came up");
    assert_eq!(
        back.status.code(),
        Some(0),
        "switch back: {} {}",
        String::from_utf8_lossy(&back.stdout),
        String::from_utf8_lossy(&back.stderr)
    );
    assert_eq!(
        routed.status.code(),
        Some(1),
        "routed switch: {} {}",
        String::from_utf8_lossy(&routed.stdout),
        String::from_utf8_lossy(&routed.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&routed.stdout).expect("one JSON doc");
    assert_eq!(doc["code"], "permission_blocked", "{doc}");
    assert!(
        doc["error"]
            .as_str()
            .unwrap()
            .contains("permission blocked"),
        "{doc}"
    );
    assert_eq!(
        promote.status.code(),
        Some(3),
        "promote: {}",
        String::from_utf8_lossy(&promote.stdout)
    );
    let doc: serde_json::Value = serde_json::from_slice(&promote.stdout).unwrap();
    assert_eq!(doc["code"], "queue_message_not_found", "{doc}");
}

#[test]
fn empty_home_and_daemon_url_are_usage_errors() {
    // `--home ""` (or an empty AGENTS_CORE_HOME from a script)
    // must not scatter state into the cwd; same for an empty
    // daemon URL. Both are exit 2 naming the flag.
    for args in [
        vec!["--home", "", "ls"],
        vec!["--home", "   ", "ls"],
        vec!["--home", "~/agents", "ls"],
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_agents"))
            .args(&args)
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(2), "{args:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("--home"),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    let home = TempHome::new();
    let out = Command::new(env!("CARGO_BIN_EXE_agents"))
        .arg("--home")
        .arg(home.path())
        .args(["--daemon-url", "", "ls"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("--daemon-url"));
    // Empty env spelling takes the same path.
    let out = Command::new(env!("CARGO_BIN_EXE_agents"))
        .env("AGENTS_CORE_HOME", "")
        .arg("ls")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
}
