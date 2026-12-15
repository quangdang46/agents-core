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
