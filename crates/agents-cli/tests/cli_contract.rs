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
        vec!["daemon", "config"],
        vec!["attention"],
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
fn help_text_matches_home_daemon_stop_logs_and_schedule_semantics() {
    let home = TempHome::new();
    let help = |args: &[&str]| -> String {
        let out = agents(home.path(), args);
        assert!(
            out.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        // Clap wraps help; compare on normalized whitespace.
        String::from_utf8_lossy(&out.stdout)
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
    };

    // --home names the SQLite store, not the legacy timeline dir
    // as if it were the timeline; --daemon-url covers the
    // daemon-backed plugin reload/stop commands too.
    let root = help(&["--help"]);
    assert!(
        root.contains("agents-core.db SQLite timeline/queue"),
        "{root}"
    );
    assert!(
        root.contains("timeline/ is the legacy JSONL fallback"),
        "{root}"
    );
    assert!(
        root.contains("plugin logs/restart/reload/stop/tunnel"),
        "{root}"
    );

    // stop routes to the daemon first when it holds the home.
    let stop = help(&["stop", "--help"]);
    assert!(stop.contains("routed to the daemon first"), "{stop}");

    // logs shows the most recent rows; --limit 0 is a usage
    // error at parse time, not an empty page.
    let logs = help(&["logs", "--help"]);
    assert!(logs.contains("most recent timeline rows"), "{logs}");
    assert!(logs.contains("Most-recent rows to show"), "{logs}");
    // agent.logs parity flags are in the help surface.
    for flag in [
        "--whole-turns",
        "--cursor",
        "--epoch",
        "--retirement-count",
        "--direction",
    ] {
        assert!(logs.contains(flag), "{flag}: {logs}");
    }
    let out = agents(home.path(), &["logs", "some-agent", "--limit", "0"]);
    assert_eq!(
        out.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("--limit"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    // Over the stated max (1000, same as agent.logs RPC) is
    // also a usage error, never a silently clamped page; the
    // help states the bound.
    assert!(logs.contains("1..=1000"), "{logs}");
    let out = agents(home.path(), &["logs", "some-agent", "--limit", "1001"]);
    assert_eq!(
        out.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    // The cap itself parses (unknown agent is then exit 3).
    let out = agents(home.path(), &["logs", "some-agent", "--limit", "1000"]);
    assert_eq!(out.status.code(), Some(3));

    // Schedule create: one cadence (--cron or --every-ms), cron
    // is UTC-only and a non-UTC timezone is rejected, not stored.
    let create = help(&["schedule", "create", "--help"]);
    assert!(create.contains("--cron or --every-ms"), "{create}");
    assert!(create.contains("evaluated in UTC only"), "{create}");
    assert!(
        create.contains("non-UTC --timezone is rejected"),
        "{create}"
    );
    let out = agents(
        home.path(),
        &[
            "schedule",
            "create",
            "--prompt",
            "hi",
            "--cron",
            "0 9 * * *",
            "--timezone",
            "Europe/Berlin",
            "--provider",
            "mock",
            "--cwd",
            home.path().to_str().unwrap(),
        ],
    );
    assert_eq!(
        out.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("cron schedules run in UTC"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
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

/// Loop 55 CLI parity: `--kind localCheckout` (RPC/MCP
/// spelling) creates a workspace, `host ls --json` carries
/// the additive daemon-parity `selfServerId` (stable, the
/// persisted identity; human output unchanged; a corrupt
/// server-id then fails closed exit 2), and `skills --help`
/// states the flock serialization instead of the stale
/// do-not-run-concurrently warning.
#[test]
fn workspace_kind_alias_host_ls_self_id_and_skills_help() {
    let home = TempHome::new();
    let work = home.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    let out = agents(
        home.path(),
        &[
            "--json",
            "workspace",
            "create",
            work.to_str().unwrap(),
            "--kind",
            "localCheckout",
        ],
    );
    assert!(
        out.status.success(),
        "{} {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let ws: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(ws["workspaceId"].is_string(), "{ws}");

    // Env override removed: the persisted identity is what
    // must be reported, whatever the test runner exports.
    let host_ls = || {
        let out = Command::new(env!("CARGO_BIN_EXE_agents"))
            .arg("--home")
            .arg(home.path())
            .args(["--json", "host", "ls"])
            .env_remove("AGENTS_CORE_SERVER_ID")
            .env_remove("PASEO_SERVER_ID")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{} {}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        serde_json::from_slice::<serde_json::Value>(&out.stdout).unwrap()
    };
    let doc = host_ls();
    assert_eq!(doc["hosts"], serde_json::json!([]), "{doc}");
    let self_id = doc["selfServerId"].as_str().unwrap().to_string();
    assert!(!self_id.is_empty(), "{doc}");
    assert_eq!(host_ls()["selfServerId"], self_id.as_str());
    let persisted = std::fs::read_to_string(home.path().join("server-id")).unwrap();
    assert_eq!(persisted.trim(), self_id);
    // Human output carries no selfServerId row.
    let out = agents(home.path(), &["host", "ls"]);
    assert!(out.status.success());
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        "no hosts registered"
    );

    let out = agents(home.path(), &["skills", "--help"]);
    assert!(out.status.success());
    let help = String::from_utf8_lossy(&out.stdout)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    assert!(help.contains("AGENTS_SKILLS_SOURCE"), "{help}");
    assert!(help.contains("`skills.lock` flock serializes"), "{help}");
    assert!(!help.contains("do not run concurrently"), "{help}");

    // Corrupt identity: `host ls --json` fails closed (exit
    // 2), never prints a fabricated selfServerId.
    std::fs::write(home.path().join("server-id"), "bad id with spaces\n").unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_agents"))
        .arg("--home")
        .arg(home.path())
        .args(["--json", "host", "ls"])
        .env_remove("AGENTS_CORE_SERVER_ID")
        .env_remove("PASEO_SERVER_ID")
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(2),
        "{} {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(!String::from_utf8_lossy(&out.stdout).contains("selfServerId"));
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
    // One stop --json shape on every path (docs/cli.md):
    // {agentId, interrupted, stalePidFile, pid}.
    let keys: Vec<&str> = doc
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(
        keys,
        ["agentId", "interrupted", "stalePidFile", "pid"],
        "{doc}"
    );
    assert_eq!(doc["stalePidFile"], false);
    assert_eq!(doc["pid"], serde_json::Value::Null);
    // Stale pid file for a known agent: same shape,
    // stalePidFile true, file reclaimed, exit 0.
    let workers = home.path().join("workers");
    std::fs::create_dir_all(&workers).unwrap();
    let stale = workers.join(format!("{id}.pid"));
    std::fs::write(&stale, "not-a-pid").unwrap();
    let out = agents(home.path(), &["--json", "stop", &id]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc["interrupted"], false, "{doc}");
    assert_eq!(doc["stalePidFile"], true, "{doc}");
    assert_eq!(doc["pid"], serde_json::Value::Null, "{doc}");
    assert!(!stale.exists(), "stale pid file reclaimed");
    // Stale pid file for an unknown agent is not a success:
    // exit 3 agent_not_found, file still reclaimed.
    let stale_unknown = workers.join("nope.pid");
    std::fs::write(&stale_unknown, "not-a-pid").unwrap();
    let out = agents(home.path(), &["--json", "stop", "nope"]);
    assert_eq!(out.status.code(), Some(3));
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc["code"], "agent_not_found", "{doc}");
    assert!(!stale_unknown.exists(), "stale pid file reclaimed");
    let out = agents(home.path(), &["--json", "wait", &id, "--timeout-secs", "5"]);
    assert_eq!(out.status.code(), Some(0));
}

/// A huge `--timeout-secs` used to overflow the deadline
/// arithmetic and panic; over the 366-day cap it is a usage
/// error (exit 2, one JSON doc) before any core is built, and
/// the cap itself is accepted (unknown agent still exits 3).
#[test]
fn wait_timeout_over_cap_is_usage_error_not_overflow() {
    let home = TempHome::new();
    for value in ["31622401", "18446744073709551615"] {
        let out = agents(
            home.path(),
            &["--json", "wait", "nope", "--timeout-secs", value],
        );
        assert_eq!(out.status.code(), Some(2), "{value}");
        let doc: serde_json::Value = serde_json::from_slice(&out.stdout).expect("one JSON doc");
        assert_eq!(doc["code"], "usage", "{value}: {doc}");
    }
    let out = agents(
        home.path(),
        &["--json", "wait", "nope", "--timeout-secs", "31622400"],
    );
    assert_eq!(out.status.code(), Some(3));
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).expect("one JSON doc");
    assert_eq!(doc["code"], "agent_not_found", "{doc}");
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

/// Local `run --detach` on an unknown/archived agent must not
/// report detached success for a worker that dies unseen (its
/// stdio is discarded and it claimed the pid file before
/// `run_agent` refused): unknown is exit 3 `agent_not_found`,
/// archived keeps the foreground taxonomy (exit 1
/// `agent_archived`), and neither leaves a pid file. Blank
/// `--model`/`--thinking` on create/run/switch are exit 2
/// `invalid_config` with no agent created, matching MCP.
#[test]
fn detach_unknown_or_archived_and_blank_model_or_thinking_rejected() {
    let home = TempHome::new();
    let cwd = home.path().to_str().unwrap().to_string();
    for args in [
        vec![
            "--json",
            "create",
            "--provider",
            "mock",
            "--cwd",
            &cwd,
            "--model",
            "",
        ],
        vec![
            "--json",
            "create",
            "--provider",
            "mock",
            "--cwd",
            &cwd,
            "--thinking",
            " ",
        ],
        vec![
            "--json",
            "run",
            "hi",
            "--provider",
            "mock",
            "--cwd",
            &cwd,
            "--model",
            "  ",
        ],
        vec![
            "--json",
            "run",
            "hi",
            "--provider",
            "mock",
            "--cwd",
            &cwd,
            "--thinking",
            "",
        ],
    ] {
        let out = agents(home.path(), &args);
        assert_eq!(
            out.status.code(),
            Some(2),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stdout)
        );
        let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(doc["code"], "invalid_config", "{args:?}: {doc}");
    }
    let out = agents(home.path(), &["--json", "ls", "--all"]);
    assert!(out.status.success());
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        "[]",
        "blank create/run left an agent behind"
    );

    // Unknown detach: exit 3, no pid file, no detached claim.
    let out = agents(
        home.path(),
        &[
            "--json",
            "run",
            "hi",
            "--agent-id",
            "nope-detach",
            "--detach",
        ],
    );
    assert_eq!(
        out.status.code(),
        Some(3),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc["code"], "agent_not_found", "{doc}");
    assert!(doc.get("detached").is_none(), "{doc}");
    assert!(
        !home.path().join("workers/nope-detach.pid").exists(),
        "unknown detach left a pid file"
    );

    // A real agent detaches and runs; blank switch settings on
    // it are exit 2 before any switch is queued.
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
    for flag in ["--model", "--thinking"] {
        let out = agents(
            home.path(),
            &["--json", "switch", &id, "mock", "--prompt", "go", flag, " "],
        );
        assert_eq!(
            out.status.code(),
            Some(2),
            "{flag}: {}",
            String::from_utf8_lossy(&out.stdout)
        );
        let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(doc["code"], "invalid_config", "{flag}: {doc}");
    }
    let out = agents(
        home.path(),
        &["--json", "run", "hi", "--agent-id", &id, "--detach"],
    );
    assert!(
        out.status.success(),
        "{} {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc["detached"], true, "{doc}");
    let out = agents(
        home.path(),
        &["--json", "wait", &id, "--timeout-secs", "10"],
    );
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
    let pid_file = home.path().join(format!("workers/{id}.pid"));
    for _ in 0..100 {
        if !pid_file.exists() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert!(!pid_file.exists(), "worker pid file released");

    // Archived detach: refused before spawn, no pid file.
    let out = agents(home.path(), &["--json", "archive", &id]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let out = agents(
        home.path(),
        &["--json", "run", "hi", "--agent-id", &id, "--detach"],
    );
    assert_eq!(
        out.status.code(),
        Some(1),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc["code"], "agent_archived", "{doc}");
    assert!(doc.get("detached").is_none(), "{doc}");
    assert!(!pid_file.exists(), "archived detach left a pid file");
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

/// Daemon-routed `run --detach` relays the `agent.prompt`
/// admission receipt, guidance included (agent-lifecycle.md).
#[test]
fn daemon_detach_relays_admission_guidance() {
    let home = TempHome::new();
    let cwd = home.path().to_str().unwrap().to_string();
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
                        "hi",
                        "--provider",
                        "mock",
                        "--cwd",
                        &cwd,
                        "--detach",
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
        Some(0),
        "stdout: {} stderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).expect("one JSON doc");
    assert_eq!(doc["detached"], true, "{doc}");
    assert_eq!(doc["status"], "dispatched", "{doc}");
    assert!(
        doc["guidance"]
            .as_str()
            .is_some_and(|g| g.contains("starts a turn now")),
        "{doc}"
    );
}

/// Regression (dogfood loop 33): a bad-model/bad-provider run
/// whose session never opens left the agent `initializing`
/// forever, and the routed `--json` error flattened to
/// `code: "error"` instead of the local settled `turn_failed`.
/// Local and routed must both settle in `error`, exit 1, and
/// carry `agentId` + `code: "turn_failed"`; a good mock routed
/// run still passes.
#[test]
fn run_session_open_failure_settles_turn_failed_local_and_routed() {
    let home = TempHome::new();
    std::fs::write(
        home.path().join("config.json"),
        serde_json::json!({"agents": {"providers": {"badcmd": {
            "extends": "claude",
            "command": ["/nonexistent/claude-xyz"],
            "models": ["xxx"],
        }}}})
        .to_string(),
    )
    .unwrap();
    let cwd = home.path().to_str().unwrap().to_string();
    let bad_args = [
        "--json",
        "run",
        "hi",
        "--provider",
        "badcmd",
        "--model",
        "bogus-model",
        "--cwd",
        &cwd,
    ];

    // Local (no daemon).
    let out = agents(home.path(), &bad_args);
    assert_eq!(
        out.status.code(),
        Some(1),
        "stdout: {} stderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).expect("one JSON doc");
    assert_eq!(doc["code"], "turn_failed", "{doc}");
    assert!(doc["agentId"].as_str().is_some(), "{doc}");
    assert!(
        doc["error"].as_str().unwrap().contains("not found"),
        "{doc}"
    );
    let local_id = doc["agentId"].as_str().unwrap().to_string();
    // Settled, not stuck initializing: wait returns the failure.
    let out = agents(
        home.path(),
        &["--json", "wait", &local_id, "--timeout-secs", "5"],
    );
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).expect("one JSON doc");
    assert_eq!(doc["status"], "error", "{doc}");
    assert_eq!(doc["code"], "turn_failed", "{doc}");

    // Routed (daemon holds the home).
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
    let routed = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_agents"))
            .arg("--home")
            .arg(home.path())
            .arg("--daemon-url")
            .arg(&url)
            .args(args)
            .output()
            .unwrap()
    };
    let mut bad = None;
    let mut good = None;
    for _ in 0..50 {
        std::thread::sleep(std::time::Duration::from_millis(200));
        if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
            std::thread::sleep(std::time::Duration::from_millis(300));
            bad = Some(routed(&bad_args));
            good = Some(routed(&[
                "--json",
                "run",
                "hi",
                "--provider",
                "mock",
                "--cwd",
                &cwd,
            ]));
            break;
        }
    }
    let out = bad.expect("daemon came up");
    // The routed agent settled in error too (wait reads the
    // record the daemon persisted). Collect before killing the
    // daemon so a failed assert cannot leak it.
    let routed_id = serde_json::from_slice::<serde_json::Value>(&out.stdout)
        .ok()
        .and_then(|doc| doc["agentId"].as_str().map(str::to_string))
        .unwrap_or_default();
    let wait_out = routed(&["--json", "wait", &routed_id, "--timeout-secs", "5"]);
    let _ = daemon.kill();
    let _ = daemon.wait();
    assert_eq!(
        out.status.code(),
        Some(1),
        "stdout: {} stderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).expect("one JSON doc");
    assert_eq!(doc["code"], "turn_failed", "{doc}");
    assert!(doc["agentId"].as_str().is_some(), "{doc}");
    assert!(
        doc["error"].as_str().unwrap().contains("not found"),
        "{doc}"
    );
    let out = wait_out;
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).expect("one JSON doc");
    assert_eq!(doc["status"], "error", "{doc}");
    assert_eq!(doc["code"], "turn_failed", "{doc}");
    // Good mock routed run still passes.
    let out = good.expect("daemon came up");
    assert_eq!(
        out.status.code(),
        Some(0),
        "stdout: {} stderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).expect("one JSON doc");
    assert_eq!(doc["error"], serde_json::Value::Null, "{doc}");
    assert!(
        doc["finalText"].as_str().unwrap().contains("Mock reply"),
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
    assert_eq!(doc[0]["status"], "not-registered", "{doc}");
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

/// Local daemon-auth failures keep their machine code in
/// `--json` at the routed exit, never flattened to
/// `invalid_config`/`error`: pair `invalid_*` shape refusals
/// and password shape exit 2 with their code, a corrupt auth
/// store is `auth_store_error`/1 on every local auth command,
/// and the env-managed password refusal keeps the documented
/// local exception (`invalid_config`/2; routed it is
/// `managed_by_env`/2).
#[test]
fn local_daemon_auth_errors_keep_machine_codes() {
    let home = TempHome::new();
    let long_label = "x".repeat(257);
    for (args, code) in [
        (
            vec!["--json", "daemon", "pair", "--permissions", "bogus.perm"],
            "invalid_permission",
        ),
        (
            vec![
                "--json",
                "daemon",
                "pair",
                "--permissions",
                "viewer",
                "--label",
                long_label.as_str(),
            ],
            "invalid_label",
        ),
        (
            vec![
                "--json",
                "daemon",
                "pair",
                "--permissions",
                "viewer",
                "--kind",
                "service",
                "--external-subject",
                long_label.as_str(),
            ],
            "invalid_external_subject",
        ),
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
        assert_eq!(doc["code"], code, "{args:?}: {doc}");
    }
    // Password shape: `invalid_password`/2, like routed.
    let out = Command::new(env!("CARGO_BIN_EXE_agents"))
        .arg("--home")
        .arg(home.path())
        .args([
            "--json",
            "daemon",
            "password",
            "set",
            "--password-env",
            "AGENTS_CLI_CONTRACT_LONG_PW",
        ])
        .env("AGENTS_CLI_CONTRACT_LONG_PW", "x".repeat(73))
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).expect("one JSON doc");
    assert_eq!(doc["code"], "invalid_password", "{doc}");
    // Env-managed refusal: documented local exception.
    for args in [
        vec!["--json", "daemon", "password", "clear"],
        vec![
            "--json",
            "daemon",
            "password",
            "set",
            "--password-env",
            "AGENTS_CLI_CONTRACT_NEW_PW",
        ],
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_agents"))
            .arg("--home")
            .arg(home.path())
            .args(&args)
            .env("AGENTS_CORE_PASSWORD", "env-managed-secret")
            .env("AGENTS_CLI_CONTRACT_NEW_PW", "new-secret")
            .env_remove("PASEO_PASSWORD")
            .env_remove("AGENTS_DAEMON_PASSWORD")
            .output()
            .unwrap();
        assert_eq!(
            out.status.code(),
            Some(2),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stdout)
        );
        let doc: serde_json::Value = serde_json::from_slice(&out.stdout).expect("one JSON doc");
        assert_eq!(doc["code"], "invalid_config", "{args:?}: {doc}");
    }
    // Corrupt auth store: `auth_store_error`/1 on pair,
    // principals, revoke, and password clear alike.
    std::fs::write(home.path().join("daemon-auth.json"), "{not json").unwrap();
    for args in [
        vec!["--json", "daemon", "pair", "--permissions", "viewer"],
        vec!["--json", "daemon", "principals"],
        vec!["--json", "daemon", "revoke", "--principal-id", "nope"],
        vec!["--json", "daemon", "password", "clear"],
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_agents"))
            .arg("--home")
            .arg(home.path())
            .args(&args)
            .env_remove("AGENTS_CORE_PASSWORD")
            .env_remove("PASEO_PASSWORD")
            .env_remove("AGENTS_DAEMON_PASSWORD")
            .output()
            .unwrap();
        assert_eq!(
            out.status.code(),
            Some(1),
            "{args:?}: {} {}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let doc: serde_json::Value = serde_json::from_slice(&out.stdout).expect("one JSON doc");
        assert_eq!(doc["code"], "auth_store_error", "{args:?}: {doc}");
    }
}

/// Blank run prompt is exit 2 (invalid_config) and creates no
/// agent — validation happens before the create, local path.
#[test]
fn blank_run_prompt_rejected_without_creating_agent() {
    let home = TempHome::new();
    let out = agents(home.path(), &["--json", "run", "--provider", "mock", "   "]);
    assert_eq!(
        out.status.code(),
        Some(2),
        "{} {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).expect("one JSON doc");
    assert_eq!(doc["code"], "invalid_config", "{doc}");
    let out = agents(home.path(), &["--json", "ls"]);
    assert!(out.status.success());
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(
        doc,
        serde_json::json!([]),
        "blank run created an agent: {doc}"
    );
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
        serde_json::json!({"pluginsEnabled": true, "agents": {"providers": {"fakeclaude": {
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
            // Routed not-found parity: archive/delete/
            // workspace/host/plugin unknown ids are exit 3
            // with the entity code, same as local.
            let not_found: Vec<(&[&str], &str)> = vec![
                (&["--json", "archive", "nope"], "agent_not_found"),
                (&["--json", "delete", "nope"], "agent_not_found"),
                (
                    &["--json", "workspace", "archive", "nope"],
                    "workspace_not_found",
                ),
                (&["--json", "host", "probe", "nope"], "host_not_found"),
                (&["--json", "plugin", "logs", "nope"], "plugin_not_found"),
            ];
            let not_found: Vec<(Output, &str)> = not_found
                .into_iter()
                .map(|(args, code)| (run_routed(args), code))
                .collect();
            results = Some((back, routed, promote, not_found));
            break;
        }
    }
    let _ = daemon.kill();
    let _ = daemon.wait();
    let (back, routed, promote, not_found) = results.expect("daemon came up");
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
    for (out, code) in not_found {
        assert_eq!(
            out.status.code(),
            Some(3),
            "{code}: {} {}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(doc["code"], code, "{doc}");
    }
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
    // Empty env spelling takes the same path (no legacy home
    // to fall back to), and tilde env spellings error instead
    // of creating a literal `~` directory. Same resolution
    // in daemon/MCP (their binary tests cover those).
    for (primary, legacy, needle) in [
        ("", None, "AGENTS_CORE_HOME"),
        ("   ", None, "AGENTS_CORE_HOME"),
        ("~/agents", None, "AGENTS_CORE_HOME"),
        ("", Some("~/agents"), "PASEO_HOME"),
    ] {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_agents"));
        cmd.env("AGENTS_CORE_HOME", primary).arg("ls");
        match legacy {
            Some(legacy) => {
                cmd.env("PASEO_HOME", legacy);
            }
            None => {
                cmd.env_remove("PASEO_HOME");
            }
        }
        let out = cmd.output().unwrap();
        assert_eq!(
            out.status.code(),
            Some(2),
            "{primary:?} {legacy:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            String::from_utf8_lossy(&out.stderr).contains(needle),
            "{primary:?} {legacy:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    // Blank primary does not shadow a usable legacy home.
    let legacy_home = TempHome::new();
    let out = Command::new(env!("CARGO_BIN_EXE_agents"))
        .env("AGENTS_CORE_HOME", "")
        .env("PASEO_HOME", legacy_home.path())
        .args(["--json", "ls"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "empty primary + legacy home: {} {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

/// An explicit `--daemon-url` / `$AGENTS_DAEMON_URL` that can
/// never be used is `invalid_config` / exit 2 on every
/// command — local (`ls`), daemon-if-it-holds-home with no
/// daemon (`archive`), and daemon-required (`plugin logs`) —
/// never silently ignored locally and never a generic exit 1
/// only inside a daemon call. A valid loopback URL is
/// accepted everywhere: local/no-daemon commands run, and
/// the daemon-required one fails at runtime (exit 1).
#[test]
fn invalid_daemon_url_is_usage_error_on_every_command() {
    let home = TempHome::new();
    let run = |url: Option<&str>, env_url: Option<&str>, args: &[&str]| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_agents"));
        cmd.arg("--home")
            .arg(home.path())
            .env_remove("AGENTS_DAEMON_URL");
        if let Some(url) = url {
            cmd.arg("--daemon-url").arg(url);
        }
        if let Some(env_url) = env_url {
            cmd.env("AGENTS_DAEMON_URL", env_url);
        }
        cmd.args(args).output().unwrap()
    };
    let contexts: Vec<Vec<&str>> = vec![
        vec!["--json", "ls"],
        vec!["--json", "archive", "nope"],
        vec!["--json", "plugin", "logs", "nope"],
    ];
    for url in [
        "",
        "   ",
        "http://127.0.0.1:6767",
        "ws://192.168.1.5:6767",
        "ws://evil.example:6767",
        "ws://user:pass@127.0.0.1:6767",
        "ws://127.0.0.1:6767@evil.example",
        "ws://127.0.0.1:99999",
    ] {
        for args in &contexts {
            for out in [run(Some(url), None, args), run(None, Some(url), args)] {
                assert_eq!(
                    out.status.code(),
                    Some(2),
                    "{url:?} {args:?}: {} {}",
                    String::from_utf8_lossy(&out.stdout),
                    String::from_utf8_lossy(&out.stderr)
                );
                let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
                assert_eq!(doc["code"], "invalid_config", "{url:?} {args:?}: {doc}");
                assert!(
                    doc["error"].as_str().unwrap().contains("--daemon-url"),
                    "{url:?} {args:?}: {doc}"
                );
                assert!(
                    !doc["error"].as_str().unwrap().contains("pass"),
                    "typed URL must not echo: {doc}"
                );
            }
        }
    }
    // Valid loopback URL (nothing listening there): local and
    // no-daemon commands run as usual, daemon-required fails
    // at runtime with the generic code.
    let valid = "ws://127.0.0.1:9";
    let out = run(Some(valid), None, &["--json", "ls"]);
    assert_eq!(out.status.code(), Some(0), "valid ls: {out:?}");
    let out = run(None, Some(valid), &["--json", "ls"]);
    assert_eq!(out.status.code(), Some(0), "valid env ls: {out:?}");
    let out = run(Some(valid), None, &["--json", "archive", "nope"]);
    assert_eq!(out.status.code(), Some(3), "valid archive: {out:?}");
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc["code"], "agent_not_found", "{doc}");
    let out = run(Some(valid), None, &["--json", "plugin", "logs", "nope"]);
    assert_eq!(out.status.code(), Some(1), "valid plugin logs: {out:?}");
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc["code"], "error", "{doc}");
    // The flag wins over the env in both directions.
    let out = run(
        Some(valid),
        Some("http://127.0.0.1:6767"),
        &["--json", "ls"],
    );
    assert_eq!(out.status.code(), Some(0), "flag over env: {out:?}");
    let out = run(
        Some("http://127.0.0.1:6767"),
        Some(valid),
        &["--json", "ls"],
    );
    assert_eq!(out.status.code(), Some(2), "bad flag over env: {out:?}");
}

/// With a daemon actually holding the home, an invalid
/// explicit URL is still the exit-2 usage error (validated
/// before routing), and a valid one routes: unknown plugin
/// logs are `plugin_not_found` / exit 3.
#[test]
fn invalid_daemon_url_is_usage_error_with_daemon_holding_home() {
    let home = TempHome::new();
    // Plugins enabled so the valid-URL routed call reaches the
    // plugin_not_found path (disabled naming is plugins_disabled).
    std::fs::write(
        home.path().join("config.json"),
        r#"{"pluginsEnabled": true}"#,
    )
    .unwrap();
    let (mut daemon, url) = spawn_daemon(home.path());
    let routed = |daemon_url: &str| {
        Command::new(env!("CARGO_BIN_EXE_agents"))
            .arg("--home")
            .arg(home.path())
            .env_remove("AGENTS_DAEMON_URL")
            .arg("--daemon-url")
            .arg(daemon_url)
            .args(["--json", "plugin", "logs", "nope"])
            .output()
            .unwrap()
    };
    let invalid = routed("http://127.0.0.1:6767");
    let valid = routed(&url);
    let _ = daemon.kill();
    let _ = daemon.wait();
    assert_eq!(invalid.status.code(), Some(2), "{invalid:?}");
    let doc: serde_json::Value = serde_json::from_slice(&invalid.stdout).unwrap();
    assert_eq!(doc["code"], "invalid_config", "{doc}");
    assert_eq!(valid.status.code(), Some(3), "{valid:?}");
    let doc: serde_json::Value = serde_json::from_slice(&valid.stdout).unwrap();
    assert_eq!(doc["code"], "plugin_not_found", "{doc}");
}

/// Local not-found is exit 3 with the entity code for every
/// family (routed parity is covered by the daemon mapper
/// tests + taxonomy unit test); `--action` without
/// worktree+slug is exit 2; a corrupt server-id fails the
/// local host probe closed naming AGENTS_CORE_SERVER_ID.
#[test]
fn not_found_matrix_action_validation_and_corrupt_server_id() {
    let home = TempHome::new();
    std::fs::write(
        home.path().join("config.json"),
        r#"{"pluginsEnabled": true}"#,
    )
    .unwrap();
    for (args, code) in [
        (vec!["--json", "archive", "nope"], "agent_not_found"),
        (vec!["--json", "delete", "nope"], "agent_not_found"),
        (
            vec!["--json", "workspace", "archive", "nope"],
            "workspace_not_found",
        ),
        (vec!["--json", "host", "probe", "nope"], "host_not_found"),
        (
            vec!["--json", "plugin", "settings", "get", "nope"],
            "plugin_not_found",
        ),
        (
            vec!["--json", "schedule", "delete", "nope"],
            "schedule_not_found",
        ),
    ] {
        let out = agents(home.path(), &args);
        assert_eq!(
            out.status.code(),
            Some(3),
            "{args:?}: {} {}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(doc["code"], code, "{args:?}: {doc}");
    }
    // --action without worktree+slug: exit 2, no workspace.
    let scratch = home.path().join("ws");
    std::fs::create_dir_all(&scratch).unwrap();
    for args in [
        vec![
            "--json",
            "workspace",
            "create",
            scratch.to_str().unwrap(),
            "--action",
            "checkout",
        ],
        vec![
            "--json",
            "workspace",
            "create",
            scratch.to_str().unwrap(),
            "--kind",
            "worktree",
            "--action",
            "branch-off",
        ],
    ] {
        let out = agents(home.path(), &args);
        assert_eq!(
            out.status.code(),
            Some(2),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stdout)
        );
        let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(doc["code"], "invalid_config", "{args:?}: {doc}");
        assert!(doc["error"].as_str().unwrap().contains("--action"), "{doc}");
    }
    let out = agents(home.path(), &["--json", "workspace", "ls"]);
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "[]");
    // Corrupt server-id: probe fails closed (exit 2) naming
    // the env override, never probes with an empty identity.
    std::fs::write(home.path().join("server-id"), "bad id with spaces\n").unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_agents"))
        .arg("--home")
        .arg(home.path())
        .args(["--json", "host", "probe", "nope"])
        .env_remove("AGENTS_CORE_SERVER_ID")
        .env_remove("PASEO_SERVER_ID")
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(
        doc["error"]
            .as_str()
            .unwrap()
            .contains("AGENTS_CORE_SERVER_ID"),
        "{doc}"
    );
    // Invalid env override names itself the same way.
    let out = Command::new(env!("CARGO_BIN_EXE_agents"))
        .arg("--home")
        .arg(home.path())
        .args(["--json", "host", "probe", "nope"])
        .env("AGENTS_CORE_SERVER_ID", "bad id")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(
        doc["error"]
            .as_str()
            .unwrap()
            .contains("AGENTS_CORE_SERVER_ID"),
        "{doc}"
    );
}

/// A provider child that dies before reading its prompt is an
/// EPIPE error document (exit 1), never SIGPIPE death (141):
/// child-spawning commands re-ignore SIGPIPE.
#[cfg(unix)]
#[test]
fn dying_provider_is_epipe_json_error_not_sigpipe() {
    let home = TempHome::new();
    let script = home.path().join("dying-claude.sh");
    std::fs::write(&script, "#!/bin/sh\nexit 3\n").unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    std::fs::write(
        home.path().join("config.json"),
        serde_json::json!({"agents": {"providers": {"dying": {
            "extends": "claude",
            "command": [script.to_str().unwrap()],
            "models": ["xxx"],
        }}}})
        .to_string(),
    )
    .unwrap();
    // Prompt larger than the pipe buffer: the write cannot
    // complete into a dead child's stdin.
    let prompt = "x".repeat(100 * 1024);
    let cwd = home.path().to_str().unwrap().to_string();
    let out = agents(
        home.path(),
        &[
            "--json",
            "run",
            &prompt,
            "--provider",
            "dying",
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
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).expect("one JSON error doc");
    assert!(
        doc["error"].as_str().is_some_and(|e| !e.is_empty()),
        "{doc}"
    );
}

/// `--json` usage errors are one JSON document (code `usage`,
/// exit 2, empty stderr) wherever `--json` appears before
/// `--`; help/version/group help stay plain text exit 0, and a
/// `--json` after `--` is positional data, not the flag.
#[test]
fn json_usage_errors_one_document_help_version_exception() {
    let home = TempHome::new();
    for args in [
        vec!["--json", "bogus-command"],
        vec!["bogus-command", "--json"],
        vec!["--json", "schedule", "create", "--prompt", "hi"],
        vec!["--json=true", "ls"],
        vec!["--json", "ls", "--bogus-flag"],
    ] {
        let out = agents(home.path(), &args);
        assert_eq!(out.status.code(), Some(2), "{args:?}");
        assert!(
            out.stderr.is_empty(),
            "{args:?} stderr: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let doc: serde_json::Value = serde_json::from_slice(&out.stdout).expect("one JSON doc");
        assert_eq!(doc["code"], "usage", "{args:?}: {doc}");
        assert!(
            doc["error"].as_str().is_some_and(|e| !e.is_empty()),
            "{args:?}: {doc}"
        );
    }
    // Without --json the usage error stays clap text on stderr.
    let out = agents(home.path(), &["bogus-command"]);
    assert_eq!(out.status.code(), Some(2));
    assert!(out.stdout.is_empty());
    assert!(!out.stderr.is_empty());
    // Help/version/group help: documented plain-text exception.
    for args in [
        vec!["--json", "--help"],
        vec!["--json", "--version"],
        vec!["--json", "schedule"],
        vec!["--json", "schedule", "--help"],
    ] {
        let out = agents(home.path(), &args);
        assert_eq!(
            out.status.code(),
            Some(0),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            serde_json::from_str::<serde_json::Value>(&stdout).is_err(),
            "{args:?} must print text, not JSON: {stdout}"
        );
    }
    let out = agents(home.path(), &["--json", "--version"]);
    assert!(
        String::from_utf8_lossy(&out.stdout).contains("agents"),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
    // After `--`, `--json` is the prompt: the run succeeds and
    // a second positional is a plain-text usage error (the
    // pre-scan must not treat the prompt as the flag).
    let out = agents(home.path(), &["run", "--provider", "mock", "--", "--json"]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{} {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let out = agents(
        home.path(),
        &["run", "--provider", "mock", "--", "--json", "extra"],
    );
    assert_eq!(out.status.code(), Some(2));
    assert!(
        serde_json::from_slice::<serde_json::Value>(&out.stdout).is_err(),
        "prompt --json must not trigger JSON usage errors: {}",
        String::from_utf8_lossy(&out.stdout)
    );
}

/// `schedule list` aliases `ls`; `host update` on an unknown
/// registration is exit 3 / `host_not_found` on the secondary
/// path; local `delete --json` is exactly `{agentId}`.
#[test]
fn schedule_list_alias_host_update_not_found_delete_shape() {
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
    let created: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let schedule_id = created["id"].as_str().unwrap().to_string();
    let ls = agents(home.path(), &["--json", "schedule", "ls"]);
    let list = agents(home.path(), &["--json", "schedule", "list"]);
    assert_eq!(ls.status.code(), Some(0));
    assert_eq!(list.status.code(), Some(0));
    let ls_doc: serde_json::Value = serde_json::from_slice(&ls.stdout).unwrap();
    let list_doc: serde_json::Value = serde_json::from_slice(&list.stdout).unwrap();
    assert_eq!(ls_doc, list_doc, "list must alias ls exactly");
    assert!(list_doc.to_string().contains(&schedule_id), "{list_doc}");

    // Host update not-found (secondary, no daemon).
    let out = agents(
        home.path(),
        &["--json", "host", "update", "no-such-host", "--disable"],
    );
    assert_eq!(out.status.code(), Some(3));
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).expect("one JSON doc");
    assert_eq!(doc["code"], "host_not_found", "{doc}");
    // Host update success still works secondary.
    let out = agents(
        home.path(),
        &["--json", "host", "add", "src", "ws://127.0.0.1:6767"],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let host: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let registration_id = host["registrationId"].as_str().unwrap().to_string();
    let out = agents(
        home.path(),
        &[
            "--json",
            "host",
            "update",
            &registration_id,
            "--label",
            "Renamed",
            "--disable",
        ],
    );
    assert_eq!(
        out.status.code(),
        Some(0),
        "{} {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let host: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(host["label"], "Renamed", "{host}");
    assert_eq!(host["enabled"], false, "{host}");
    assert!(host.get("requestId").is_none(), "{host}");

    // Local delete shape is exactly {agentId}.
    let out = agents(
        home.path(),
        &["--json", "create", "--provider", "mock", "--cwd", &cwd],
    );
    assert!(out.status.success());
    let created: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let agent_id = created["id"].as_str().unwrap().to_string();
    let out = agents(home.path(), &["--json", "delete", &agent_id]);
    assert_eq!(out.status.code(), Some(0));
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc, serde_json::json!({ "agentId": agent_id }), "{doc}");
}

/// Provider doctor must not call a custom provider `ok` when
/// its declared `envPassThrough` variable will not reach the
/// child: status `missing-env`, `missingEnv` naming it, exit 1
/// for the single-provider report. Present, or an explicit
/// `env` entry winning, is `ok` again.
#[test]
fn provider_doctor_missing_env_pass_through_not_ok() {
    let home = TempHome::new();
    let script = home.path().join("fake-provider.sh");
    std::fs::write(&script, "#!/bin/sh\necho fake-provider 1.0\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let write_config = |extra: serde_json::Value| {
        let mut provider = serde_json::json!({
            "extends": "claude",
            "label": "Env Provider",
            "command": [script.to_str().unwrap()],
            "models": ["xxx"],
            "envPassThrough": ["AGENTS_DOCTOR_MISSING_XYZ"],
        });
        provider
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().cloned().unwrap_or_default());
        std::fs::write(
            home.path().join("config.json"),
            serde_json::json!({ "agents": { "providers": { "envprov": provider } } }).to_string(),
        )
        .unwrap();
    };
    let doctor = |value: Option<&str>| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_agents"));
        cmd.arg("--home")
            .arg(home.path())
            .args(["--json", "provider", "doctor", "envprov"]);
        match value {
            Some(value) => {
                cmd.env("AGENTS_DOCTOR_MISSING_XYZ", value);
            }
            None => {
                cmd.env_remove("AGENTS_DOCTOR_MISSING_XYZ");
            }
        }
        cmd.output().unwrap()
    };

    write_config(serde_json::json!({}));
    for (value, status, exit) in [
        (None, "missing-env", 1),
        (Some(""), "missing-env", 1),
        (Some("secret-value"), "ok", 0),
    ] {
        let out = doctor(value);
        assert_eq!(
            out.status.code(),
            Some(exit),
            "{value:?}: {} {}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let doc: serde_json::Value = serde_json::from_slice(&out.stdout).expect("one JSON doc");
        assert_eq!(doc[0]["provider"], "envprov", "{doc}");
        assert_eq!(doc[0]["status"], status, "{value:?}: {doc}");
        if status == "missing-env" {
            assert_eq!(
                doc[0]["missingEnv"],
                serde_json::json!(["AGENTS_DOCTOR_MISSING_XYZ"]),
                "{doc}"
            );
            assert!(
                doc[0]["error"]
                    .as_str()
                    .unwrap()
                    .contains("AGENTS_DOCTOR_MISSING_XYZ"),
                "{doc}"
            );
        } else {
            assert_eq!(doc[0]["missingEnv"], serde_json::json!([]), "{doc}");
            assert_eq!(doc[0]["error"], serde_json::Value::Null, "{doc}");
        }
    }
    // An explicit env entry wins over the missing pass-through.
    write_config(serde_json::json!({
        "env": { "AGENTS_DOCTOR_MISSING_XYZ": "explicit" }
    }));
    let out = doctor(None);
    assert_eq!(out.status.code(), Some(0));
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc[0]["status"], "ok", "{doc}");
    assert_eq!(doc[0]["missingEnv"], serde_json::json!([]), "{doc}");
}

/// Doctor must not mask a broken custom-mock/muse config
/// (diagnostic present, never registered) as ok/catalog-only,
/// and ls/catalog human output must not claim a missing
/// binary for a diagnostic entry or plain "available" for
/// catalog-only muse.
#[test]
fn provider_doctor_broken_custom_mock_not_ok() {
    let home = TempHome::new();
    std::fs::write(
        home.path().join("config.json"),
        serde_json::json!({ "agents": { "providers": {
            "mocky": { "extends": "mock", "envPassthrough": ["X"] },
            "musey": { "extends": "muse", "envPassthrough": ["X"] },
        } } })
        .to_string(),
    )
    .unwrap();
    for id in ["mocky", "musey"] {
        let out = agents(home.path(), &["--json", "provider", "doctor", id]);
        assert_eq!(
            out.status.code(),
            Some(1),
            "{id}: {} {}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(doc[0]["status"], "broken-config", "{id}: {doc}");
        assert!(doc[0]["error"].is_string(), "{id}: {doc}");
        // Catalog human output: unavailable, no binary claim.
        // Single-id catalog of a broken entry exits 1 like
        // doctor (one report, no second error document).
        let out = agents(home.path(), &["provider", "catalog", id]);
        assert_eq!(out.status.code(), Some(1), "{id} catalog");
        assert!(out.stderr.is_empty(), "{id} catalog stderr");
        let stdout = String::from_utf8_lossy(&out.stdout).to_string();
        assert!(
            !stdout.contains("binary not installed"),
            "{id} catalog: {stdout}"
        );
    }
    // A valid custom mock is still ok.
    std::fs::write(
        home.path().join("config.json"),
        serde_json::json!({ "agents": { "providers": {
            "mocky": { "extends": "mock" },
        } } })
        .to_string(),
    )
    .unwrap();
    let out = agents(home.path(), &["--json", "provider", "doctor", "mocky"]);
    assert_eq!(out.status.code(), Some(0));
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc[0]["status"], "ok", "{doc}");
    // Muse ls row is catalog-only, never plain available.
    let out = agents(home.path(), &["provider", "ls"]);
    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
    let muse_line = stdout
        .lines()
        .find(|line| line.starts_with("muse"))
        .unwrap_or("");
    assert!(muse_line.contains("catalog-only"), "ls: {stdout}");
}

/// A broken entry for a built-in id unregisters the built-in:
/// `ls --json` / `catalog --json` list it `available: false`,
/// `runnable: false` with its error (never available + error),
/// catalog exits 1 for the broken entry, and doctor reports
/// `broken-config`. Catalog-only muse and a
/// custom extending it list `runnable: false` in both JSON
/// shapes whatever the binary's presence makes `available`.
#[test]
fn provider_broken_builtin_and_muse_runnable_json() {
    let home = TempHome::new();
    std::fs::write(
        home.path().join("config.json"),
        serde_json::json!({ "agents": { "providers": {
            "claude": { "enable": false },
            "musey": { "extends": "muse", "label": "Musey" },
        } } })
        .to_string(),
    )
    .unwrap();
    let out = agents(home.path(), &["--json", "provider", "ls"]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let rows: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let row = |id: &str| {
        rows.as_array()
            .unwrap()
            .iter()
            .find(|row| row["provider"] == id)
            .unwrap_or_else(|| panic!("{id} missing from ls: {rows}"))
            .clone()
    };
    let claude = row("claude");
    assert_eq!(claude["available"], false, "{claude}");
    assert_eq!(claude["runnable"], false, "{claude}");
    assert!(
        claude["error"].as_str().unwrap().contains("'enable'"),
        "{claude}"
    );
    assert_eq!(claude["label"], "Claude Code", "{claude}");
    for id in ["muse", "musey"] {
        let entry = row(id);
        assert_eq!(entry["runnable"], false, "{id}: {entry}");
        assert_eq!(entry["error"], serde_json::Value::Null, "{id}: {entry}");
    }
    assert_eq!(row("mock")["runnable"], true);
    for id in ["claude", "muse", "musey"] {
        let out = agents(home.path(), &["--json", "provider", "catalog", id]);
        // Broken single-id catalog (claude, error set) exits 1
        // like `provider doctor claude`; catalog-only muse /
        // musey carry no error and stay exit 0. The report is
        // the one JSON document either way.
        assert_eq!(
            out.status.code(),
            Some(if id == "claude" { 1 } else { 0 }),
            "{id}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(out.stderr.is_empty(), "{id} catalog stderr");
        let entry: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(entry["provider"], id, "{entry}");
        assert_eq!(entry["runnable"], false, "{id}: {entry}");
        if id == "claude" {
            assert_eq!(entry["available"], false, "{entry}");
            assert!(entry["error"].as_str().unwrap().contains("'enable'"));
            // Diagnostic entry: no client, capabilities omitted.
            assert!(entry.get("capabilities").is_none(), "{entry}");
        } else {
            assert!(entry["capabilities"].is_object(), "{id}: {entry}");
            assert_eq!(entry["models"], serde_json::json!([]), "{id}: {entry}");
        }
    }
    // Doctor: broken built-in is broken-config, exit 1.
    let out = agents(home.path(), &["--json", "provider", "doctor", "claude"]);
    assert_eq!(out.status.code(), Some(1));
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc[0]["status"], "broken-config", "{doc}");
    assert!(doc[0]["error"].as_str().unwrap().contains("'enable'"));
}

fn spawn_daemon(home: &std::path::Path) -> (std::process::Child, String) {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let mut daemon = Command::new(env!("CARGO_BIN_EXE_agents"))
        .arg("--home")
        .arg(home)
        .args(["daemon", "start", "--port", &port.to_string()])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    for _ in 0..50 {
        std::thread::sleep(std::time::Duration::from_millis(200));
        if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
            // Let the daemon finish taking the home flock and
            // starting plugins before routed calls race it.
            std::thread::sleep(std::time::Duration::from_millis(500));
            return (daemon, format!("ws://127.0.0.1:{port}"));
        }
    }
    let _ = daemon.kill();
    let _ = daemon.wait();
    panic!("daemon did not come up on port {port}");
}

/// Routed `host add --update` / `host remove` against a real
/// daemon close its cached link to the destination (the peer
/// observes the socket close), preserving the local shapes:
/// add prints the host view (producer `local`, no credential),
/// remove prints `{registrationId, removed}`, and an unknown
/// remove is that report with `removed: false` at exit 3.
#[tokio::test(flavor = "multi_thread")]
async fn routed_host_add_remove_close_daemon_link() {
    use futures_util::{SinkExt, StreamExt};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio_tungstenite::tungstenite::Message;

    // Minimal destination host: hello -> server_info, then
    // report when the physical link closes.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fake_url = format!("ws://{}", listener.local_addr().unwrap());
    let connections = Arc::new(AtomicUsize::new(0));
    let (closed_tx, mut closed_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
    {
        let connections = connections.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                connections.fetch_add(1, Ordering::SeqCst);
                let closed = closed_tx.clone();
                tokio::spawn(async move {
                    let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
                        return;
                    };
                    let _ = ws.next().await; // hello
                    let info = serde_json::json!({
                        "type": "session",
                        "message": { "payload": {
                            "status": "server_info",
                            "serverId": "dest-server",
                            "features": { "dottedRpc": true, "hostMultiplexing": false },
                            "permissions": ["workspace.read"],
                        }}
                    });
                    if ws
                        .send(Message::Text(info.to_string().into()))
                        .await
                        .is_err()
                    {
                        return;
                    }
                    while let Some(Ok(frame)) = ws.next().await {
                        match frame {
                            Message::Ping(payload) => {
                                let _ = ws.send(Message::Pong(payload)).await;
                            }
                            Message::Close(_) => break,
                            _ => {}
                        }
                    }
                    let _ = closed.send(());
                });
            }
        });
    }

    let home = TempHome::new();
    let home_path = home.path().to_path_buf();
    let (mut daemon, url) = tokio::task::spawn_blocking(move || spawn_daemon(&home_path))
        .await
        .unwrap();
    async fn routed(home: std::path::PathBuf, url: String, args: Vec<String>) -> Output {
        tokio::task::spawn_blocking(move || {
            Command::new(env!("CARGO_BIN_EXE_agents"))
                .arg("--home")
                .arg(&home)
                .arg("--daemon-url")
                .arg(&url)
                .args(&args)
                .env("FAKE_HOST_CRED", "test-credential")
                .output()
                .unwrap()
        })
        .await
        .unwrap()
    }
    let args = |items: &[&str]| {
        items
            .iter()
            .map(|item| item.to_string())
            .collect::<Vec<_>>()
    };
    let add_args = |label: &str, update: bool| {
        let mut items = vec![
            "--json".to_string(),
            "host".to_string(),
            "add".to_string(),
            "dest".to_string(),
            fake_url.clone(),
            "--label".to_string(),
            label.to_string(),
            "--credential-env".to_string(),
            "FAKE_HOST_CRED".to_string(),
            "--auth-kind".to_string(),
            "credential".to_string(),
        ];
        if update {
            items.push("--update".to_string());
        }
        items
    };
    let added = routed(
        home.path().to_path_buf(),
        url.clone(),
        add_args("Desk", false),
    )
    .await;
    let added_doc: serde_json::Value =
        serde_json::from_slice(&added.stdout).unwrap_or(serde_json::Value::Null);
    let registration_id = added_doc["registrationId"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    let probed = routed(
        home.path().to_path_buf(),
        url.clone(),
        args(&["--json", "host", "probe", &registration_id]),
    )
    .await;
    // Retarget-by-label via routed add --update: the cached
    // link must close instead of riding on to the old socket.
    let updated = routed(
        home.path().to_path_buf(),
        url.clone(),
        add_args("Desk 2", true),
    )
    .await;
    let closed_after_update =
        tokio::time::timeout(std::time::Duration::from_secs(5), closed_rx.recv())
            .await
            .map(|event| event.is_some())
            .unwrap_or(false);
    let reprobed = routed(
        home.path().to_path_buf(),
        url.clone(),
        args(&["--json", "host", "probe", &registration_id]),
    )
    .await;
    let removed = routed(
        home.path().to_path_buf(),
        url.clone(),
        args(&["--json", "host", "remove", &registration_id]),
    )
    .await;
    let closed_after_remove =
        tokio::time::timeout(std::time::Duration::from_secs(5), closed_rx.recv())
            .await
            .map(|event| event.is_some())
            .unwrap_or(false);
    let removed_again = routed(
        home.path().to_path_buf(),
        url.clone(),
        args(&["--json", "host", "remove", &registration_id]),
    )
    .await;
    let connection_count = connections.load(Ordering::SeqCst);
    let _ = daemon.kill();
    let _ = daemon.wait();

    let doc = |out: &Output| -> serde_json::Value {
        serde_json::from_slice(&out.stdout).unwrap_or_else(|_| {
            panic!(
                "not one JSON doc: {} {}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            )
        })
    };
    assert_eq!(added.status.code(), Some(0), "{added_doc}");
    assert!(!registration_id.is_empty(), "{added_doc}");
    assert_eq!(added_doc["producer"], "local", "{added_doc}");
    assert_eq!(added_doc["sourceKey"], "dest", "{added_doc}");
    assert!(
        !added_doc.to_string().contains("test-credential"),
        "credential leaked: {added_doc}"
    );
    assert_eq!(probed.status.code(), Some(0), "{}", doc(&probed));
    assert_eq!(doc(&probed)["status"], "connected");
    assert_eq!(updated.status.code(), Some(0), "{}", doc(&updated));
    assert_eq!(doc(&updated)["label"], "Desk 2", "{}", doc(&updated));
    assert!(
        closed_after_update,
        "routed host add --update must close the daemon's cached link"
    );
    assert_eq!(reprobed.status.code(), Some(0), "{}", doc(&reprobed));
    assert_eq!(removed.status.code(), Some(0), "{}", doc(&removed));
    assert_eq!(
        doc(&removed),
        serde_json::json!({ "registrationId": registration_id, "removed": true })
    );
    assert!(
        closed_after_remove,
        "routed host remove must close the daemon's cached link"
    );
    assert_eq!(
        removed_again.status.code(),
        Some(3),
        "{}",
        doc(&removed_again)
    );
    assert_eq!(
        doc(&removed_again),
        serde_json::json!({ "registrationId": registration_id, "removed": false })
    );
    assert_eq!(connection_count, 2, "probe + reprobe after invalidation");
}

/// Routed parity against a real daemon: `host update`
/// not-found is exit 3 / `host_not_found`, `delete --json` is
/// exactly `{agentId}`, and plugin call/settings/tunnel/ls
/// unwrap to the local shapes with no `requestId` anywhere.
#[test]
fn routed_host_delete_plugin_shapes_match_local() {
    let home = TempHome::new();
    let cwd = home.path().to_str().unwrap().to_string();
    let echo_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../plugin-examples/echo-python")
        .canonicalize()
        .unwrap();
    let tunnel_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../plugin-examples/tunnel-ssh")
        .canonicalize()
        .unwrap();
    std::fs::write(
        home.path().join("config.json"),
        serde_json::json!({
            "version": 1,
            "pluginsEnabled": true,
            "plugins": {
                "echo-python": {
                    "source": "directory",
                    "path": echo_dir,
                    "enabled": true,
                    "permissions": ["workspace.read"]
                },
                "tunnel-ssh": {
                    "source": "directory",
                    "path": tunnel_dir,
                    "enabled": true,
                    "permissions": ["daemon.read", "daemon.manage"]
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    // Local shapes first (no daemon yet).
    let out = agents(
        home.path(),
        &[
            "plugin",
            "settings",
            "set",
            "echo-python",
            "{\"theme\":\"dark\"}",
        ],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let local_call = agents(
        home.path(),
        &[
            "--json",
            "plugin",
            "call",
            "echo-python",
            "echo",
            "{\"a\":1}",
        ],
    );
    assert!(
        local_call.status.success(),
        "{} {}",
        String::from_utf8_lossy(&local_call.stdout),
        String::from_utf8_lossy(&local_call.stderr)
    );
    let local_call_doc: serde_json::Value = serde_json::from_slice(&local_call.stdout).unwrap();
    assert_eq!(local_call_doc, serde_json::json!({ "echo": { "a": 1 } }));

    let (mut daemon, url) = spawn_daemon(home.path());
    let routed = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_agents"))
            .arg("--home")
            .arg(home.path())
            .arg("--daemon-url")
            .arg(&url)
            .args(args)
            .output()
            .unwrap()
    };
    // Host update not-found and plugin ls/call/settings/
    // tunnel, routed.
    let mut results = vec![
        (
            "host-update",
            routed(&["--json", "host", "update", "no-such-host", "--disable"]),
        ),
        ("plugin-ls", routed(&["--json", "plugin", "ls"])),
        (
            "plugin-call",
            routed(&[
                "--json",
                "plugin",
                "call",
                "echo-python",
                "echo",
                "{\"a\":1}",
            ]),
        ),
        (
            "settings-get",
            routed(&["--json", "plugin", "settings", "get", "echo-python"]),
        ),
        (
            "settings-set",
            routed(&[
                "--json",
                "plugin",
                "settings",
                "set",
                "echo-python",
                "{\"theme\":\"light\"}",
            ]),
        ),
        (
            "tunnel-status",
            routed(&["--json", "plugin", "tunnel", "status", "tunnel-ssh", "ssh"]),
        ),
    ];
    // Create + delete, routed.
    let created = routed(&["--json", "create", "--provider", "mock", "--cwd", &cwd]);
    let created_doc: serde_json::Value =
        serde_json::from_slice(&created.stdout).unwrap_or(serde_json::Value::Null);
    let agent_id = created_doc["id"].as_str().unwrap_or_default().to_string();
    results.push(("create", created));
    results.push(("delete", routed(&["--json", "delete", &agent_id])));
    let _ = daemon.kill();
    let _ = daemon.wait();
    let get = |name: &str| {
        results
            .iter()
            .find(|(n, _)| *n == name)
            .map(|(_, out)| out)
            .unwrap()
    };
    let doc = |name: &str| -> serde_json::Value {
        let out = get(name);
        serde_json::from_slice(&out.stdout).unwrap_or_else(|_| {
            panic!(
                "{name}: not one JSON doc: {}",
                String::from_utf8_lossy(&out.stdout)
            )
        })
    };

    let out = get("host-update");
    assert_eq!(out.status.code(), Some(3), "host update routed");
    assert_eq!(doc("host-update")["code"], "host_not_found");

    let ls = doc("plugin-ls");
    assert_eq!(get("plugin-ls").status.code(), Some(0), "{ls}");
    assert!(ls.get("requestId").is_none(), "{ls}");
    let plugin_ids: Vec<&str> = ls["plugins"]
        .as_array()
        .map(|plugins| plugins.iter().filter_map(|p| p["id"].as_str()).collect())
        .unwrap_or_default();
    assert!(plugin_ids.contains(&"echo-python"), "{ls}");
    assert!(plugin_ids.contains(&"tunnel-ssh"), "{ls}");

    assert_eq!(get("plugin-call").status.code(), Some(0));
    assert_eq!(
        doc("plugin-call"),
        local_call_doc,
        "routed call unwraps like local"
    );
    assert_eq!(doc("settings-get"), serde_json::json!({ "theme": "dark" }));
    assert_eq!(doc("settings-set"), serde_json::json!({ "theme": "light" }));

    let tunnel = doc("tunnel-status");
    assert_eq!(get("tunnel-status").status.code(), Some(0), "{tunnel}");
    assert!(tunnel.get("result").is_none(), "{tunnel}");
    assert!(tunnel.get("requestId").is_none(), "{tunnel}");
    // pluginId/providerId are stamped into the result by the
    // plugin manager itself, so they belong to the shape.
    assert_eq!(tunnel["pluginId"], "tunnel-ssh", "{tunnel}");
    assert_eq!(tunnel["providerId"], "ssh", "{tunnel}");
    assert!(tunnel["status"].is_string(), "{tunnel}");
    assert!(tunnel["exposures"].is_array(), "{tunnel}");

    assert_eq!(get("create").status.code(), Some(0), "{created_doc}");
    assert!(!agent_id.is_empty(), "{created_doc}");
    assert_eq!(get("delete").status.code(), Some(0));
    assert_eq!(
        doc("delete"),
        serde_json::json!({ "agentId": agent_id }),
        "routed delete shape"
    );
}

#[test]
fn json_output_never_prints_planted_secrets() {
    // Stored secrets (provider env/options, host credential,
    // agent providerOptions) must not appear in any `--json`
    // document; shape and non-secret fields stay visible.
    let home = TempHome::new();
    std::fs::write(
        home.path().join("config.json"),
        r#"{"agents":{"providers":{"custom":{"extends":"mock","env":{"CUSTOM_KEY":"PLANTED-PROVIDER-ENV"},"options":{"apiKey":"PLANTED-PROVIDER-OPTION"}}}}}"#,
    )
    .unwrap();
    let assert_clean = |args: &[&str]| -> String {
        let out = agents(home.path(), args);
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        assert!(
            out.status.success(),
            "{args:?}: {stdout} {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(!stdout.contains("PLANTED"), "{args:?} leaked: {stdout}");
        stdout
    };
    assert_clean(&["--json", "provider", "ls"]);
    // Doctor exits nonzero for an unhealthy provider but
    // still prints its JSON document.
    let out = agents(home.path(), &["--json", "provider", "doctor", "custom"]);
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    assert!(stdout.contains("\"custom\""), "{stdout}");
    assert!(!stdout.contains("PLANTED"), "doctor leaked: {stdout}");
    assert_clean(&["--json", "provider", "doctor"]);

    // Host credential planted via env, then listed.
    let out = Command::new(env!("CARGO_BIN_EXE_agents"))
        .arg("--home")
        .arg(home.path())
        .args([
            "--json",
            "host",
            "add",
            "peer",
            "ws://127.0.0.1:9999",
            "--credential-env",
            "PLANTED_HOST_CRED",
        ])
        .env("PLANTED_HOST_CRED", "PLANTED-HOST-CREDENTIAL")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        !String::from_utf8_lossy(&out.stdout).contains("PLANTED"),
        "host add leaked"
    );
    let hosts = assert_clean(&["--json", "host", "ls"]);
    assert!(hosts.contains("peer"), "{hosts}");

    // Agent record carries providerOptions; create + ls redact.
    // Claude is the consuming driver here (mock rejects
    // providerOptions it cannot deliver); the secret rides in
    // the known `settings` object.
    // Assembled fake secret (never a real credential shape).
    let agent_options = format!(
        r#"{{"settings":{{"apiKey":"{}-AGENT-OPTION","theme":"dark"}}}}"#,
        "PLANTED"
    );
    let created = assert_clean(&[
        "--json",
        "create",
        "--provider",
        "claude",
        "--cwd",
        home.path().to_str().unwrap(),
        "--provider-options",
        agent_options.as_str(),
    ]);
    assert!(created.contains("dark"), "{created}");
    assert_clean(&["--json", "ls"]);

    // Pairing code is the one deliberate one-time output;
    // principals afterwards carry no code/hash/token.
    let pair = agents(
        home.path(),
        &["--json", "daemon", "pair", "--permissions", "viewer"],
    );
    assert!(pair.status.success());
    let pair_doc: serde_json::Value = serde_json::from_slice(&pair.stdout).unwrap();
    let code = pair_doc["code"].as_str().unwrap().to_string();
    let principals = assert_clean(&["--json", "daemon", "principals"]);
    assert!(!principals.contains(&code), "{principals}");
}

/// `create`/`run` creation flags (workspace, background,
/// MCP servers, feature values folded under provider
/// options, run title) apply on the local path, and
/// background agents/workspaces stay out of default listings
/// until `--background`. Bad JSON / blank workspace id /
/// `--system-prompt` or non-null provider options on mock
/// (no prompt/options surface) is exit 2 with no agent
/// created; the folded-options create runs on Claude, the
/// consuming driver, and the mock `run` carries null-only
/// feature values (unset, always accepted).
#[test]
fn create_run_flags_and_background_ls_local() {
    let home = TempHome::new();
    let cwd = home.path().to_str().unwrap().to_string();
    let json = |args: &[&str]| -> (Output, serde_json::Value) {
        let out = agents(home.path(), args);
        let doc = serde_json::from_slice(&out.stdout).unwrap_or(serde_json::Value::Null);
        (out, doc)
    };

    let (out, ws) = json(&["--json", "workspace", "create", &cwd]);
    assert!(out.status.success(), "{ws}");
    let workspace_id = ws["workspaceId"].as_str().unwrap().to_string();

    let (out, created) = json(&[
        "--json",
        "create",
        "--provider",
        "claude",
        "--cwd",
        &cwd,
        "--title",
        "Bg agent",
        "--workspace-id",
        &workspace_id,
        "--background",
        "--feature-values",
        r#"{"effort":"low","maxTurns":3}"#,
        "--provider-options",
        r#"{"effort":"high"}"#,
        "--mcp-servers",
        r#"{"docs":{"type":"stdio","command":"docs-mcp"}}"#,
    ]);
    assert!(
        out.status.success(),
        "{created} {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let created_id = created["id"].as_str().unwrap().to_string();
    assert_eq!(created["workspaceId"], workspace_id, "{created}");
    assert_eq!(created["background"], true, "{created}");
    assert_eq!(created["title"], "Bg agent", "{created}");
    // Local create prints the daemon agent projection
    // (agent_wire_json), not the raw persisted record:
    // providerOptions carries the folded feature values and
    // there is no `config` object.
    assert!(created.get("config").is_none(), "{created}");
    assert_eq!(created["providerOptions"]["maxTurns"], 3, "{created}");
    assert_eq!(created["providerOptions"]["effort"], "high", "{created}");

    // Default ls and --all (archived only) hide it; --background shows it.
    for args in [vec!["--json", "ls"], vec!["--json", "ls", "--all"]] {
        let (out, rows) = json(&args);
        assert!(out.status.success(), "{args:?}");
        assert!(
            rows.as_array()
                .unwrap()
                .iter()
                .all(|row| row["id"] != created_id),
            "{args:?}: {rows}"
        );
    }
    let (out, rows) = json(&["--json", "ls", "--background"]);
    assert!(out.status.success());
    assert!(
        rows.as_array()
            .unwrap()
            .iter()
            .any(|row| row["id"] == created_id),
        "{rows}"
    );

    // `run` takes the same flags plus --title.
    let (out, ran) = json(&[
        "--json",
        "run",
        "--provider",
        "mock",
        "--cwd",
        &cwd,
        "--title",
        "Run title",
        "--workspace-id",
        &workspace_id,
        "--background",
        "--feature-values",
        r#"{"fast":null}"#,
        "--mcp-servers",
        r#"{"docs":{"type":"stdio","command":"docs-mcp"}}"#,
        "hi",
    ]);
    assert!(
        out.status.success(),
        "{ran} {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let run_id = ran["agentId"].as_str().unwrap().to_string();
    let (_out, rows) = json(&["--json", "ls", "--background"]);
    let run_row = rows
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == run_id)
        .unwrap_or_else(|| panic!("run agent missing from ls --background: {rows}"));
    assert_eq!(run_row["title"], "Run title", "{run_row}");
    assert_eq!(run_row["workspaceId"], workspace_id, "{run_row}");
    assert_eq!(run_row["background"], true, "{run_row}");
    assert!(run_row.get("config").is_none(), "{run_row}");
    assert!(run_row["providerOptions"]["fast"].is_null(), "{run_row}");

    // Invalid creation flags: exit 2, no agent created.
    let before = rows.as_array().unwrap().len();
    for args in [
        vec![
            "--json",
            "create",
            "--provider",
            "mock",
            "--cwd",
            &cwd,
            "--feature-values",
            "[1]",
        ],
        vec![
            "--json",
            "create",
            "--provider",
            "mock",
            "--cwd",
            &cwd,
            "--mcp-servers",
            r#"{"x":{"type":"stdio"}}"#,
        ],
        vec![
            "--json",
            "create",
            "--provider",
            "mock",
            "--cwd",
            &cwd,
            "--workspace-id",
            "  ",
        ],
        vec![
            "--json",
            "run",
            "--provider",
            "mock",
            "--cwd",
            &cwd,
            "--feature-values",
            "nope",
            "hi",
        ],
        vec!["--json", "run", "--workspace-id", "", "hi"],
        // Mock has no system prompt surface: explicit
        // rejection, not a silently dropped prompt.
        vec![
            "--json",
            "create",
            "--provider",
            "mock",
            "--cwd",
            &cwd,
            "--system-prompt",
            "be terse",
        ],
        vec![
            "--json",
            "run",
            "--provider",
            "mock",
            "--cwd",
            &cwd,
            "--system-prompt",
            "be terse",
            "hi",
        ],
        // Mock consumes no providerOptions: non-null values
        // (either flag) reject instead of being dropped.
        vec![
            "--json",
            "create",
            "--provider",
            "mock",
            "--cwd",
            &cwd,
            "--provider-options",
            r#"{"fast":true}"#,
        ],
        vec![
            "--json",
            "run",
            "--provider",
            "mock",
            "--cwd",
            &cwd,
            "--feature-values",
            r#"{"fast":true}"#,
            "hi",
        ],
    ] {
        let (out, doc) = json(&args);
        assert_eq!(out.status.code(), Some(2), "{args:?}: {doc}");
        assert_eq!(doc["code"], "invalid_config", "{args:?}: {doc}");
    }
    // New-agent flags conflict with --agent-id.
    for flag in ["--background", "--title", "--workspace-id"] {
        let mut args = vec!["run", "hi", "--agent-id", "x", flag];
        if flag != "--background" {
            args.push("y");
        }
        let out = agents(home.path(), &args);
        assert_eq!(out.status.code(), Some(2), "{args:?}");
    }
    let (_out, rows) = json(&["--json", "ls", "--background"]);
    assert_eq!(rows.as_array().unwrap().len(), before, "{rows}");

    // Background workspace: hidden from `workspace ls` until
    // `--background` (seeded directly; CLI workspace create
    // has no background flag).
    let workspaces_path = home.path().join("projects/workspaces.json");
    let mut workspaces: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&workspaces_path).unwrap()).unwrap();
    workspaces[0]["background"] = serde_json::json!(true);
    std::fs::write(&workspaces_path, workspaces.to_string()).unwrap();
    let (out, rows) = json(&["--json", "workspace", "ls"]);
    assert!(out.status.success());
    assert!(
        rows.as_array()
            .unwrap()
            .iter()
            .all(|row| row["workspaceId"] != workspace_id),
        "{rows}"
    );
    let (out, rows) = json(&["--json", "workspace", "ls", "--background"]);
    assert!(out.status.success());
    assert!(
        rows.as_array()
            .unwrap()
            .iter()
            .any(|row| row["workspaceId"] == workspace_id),
        "{rows}"
    );
}

/// The same creation flags routed through a daemon holding
/// the home: the daemon record carries workspace/background/
/// title/merged options and MCP servers land in the
/// persisted config, and invalid flags are exit 2 with no
/// agent created.
#[test]
fn routed_create_run_flags_match_local() {
    let home = TempHome::new();
    let cwd = home.path().to_str().unwrap().to_string();
    let out = agents(home.path(), &["--json", "workspace", "create", &cwd]);
    assert!(out.status.success());
    let ws: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let workspace_id = ws["workspaceId"].as_str().unwrap().to_string();

    let (mut daemon, url) = spawn_daemon(home.path());
    let routed = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_agents"))
            .arg("--home")
            .arg(home.path())
            .arg("--daemon-url")
            .arg(&url)
            .args(args)
            .output()
            .unwrap()
    };
    // Claude consumes the folded options (mock would reject
    // them); the routed run below stays on mock.
    let created = routed(&[
        "--json",
        "create",
        "--provider",
        "claude",
        "--cwd",
        &cwd,
        "--title",
        "Routed bg",
        "--workspace-id",
        &workspace_id,
        "--background",
        "--feature-values",
        r#"{"effort":"low","maxTurns":3}"#,
        "--provider-options",
        r#"{"effort":"high"}"#,
        "--mcp-servers",
        r#"{"docs":{"type":"stdio","command":"docs-mcp"}}"#,
    ]);
    let created_doc: serde_json::Value =
        serde_json::from_slice(&created.stdout).unwrap_or(serde_json::Value::Null);
    let ran = routed(&[
        "--json",
        "run",
        "--provider",
        "mock",
        "--cwd",
        &cwd,
        "--title",
        "Routed run",
        "--workspace-id",
        &workspace_id,
        "--background",
        "hi",
    ]);
    let ran_doc: serde_json::Value =
        serde_json::from_slice(&ran.stdout).unwrap_or(serde_json::Value::Null);
    // Invalid flags fail before routing, creating nothing.
    let bad_feature = routed(&[
        "--json",
        "create",
        "--provider",
        "mock",
        "--cwd",
        &cwd,
        "--feature-values",
        "nope",
    ]);
    let bad_workspace = routed(&["--json", "run", "--workspace-id", "  ", "hi"]);
    let _ = daemon.kill();
    let _ = daemon.wait();

    assert!(
        created.status.success(),
        "{created_doc} {}",
        String::from_utf8_lossy(&created.stderr)
    );
    assert_eq!(created_doc["workspaceId"], workspace_id, "{created_doc}");
    assert_eq!(created_doc["background"], true, "{created_doc}");
    assert_eq!(created_doc["title"], "Routed bg", "{created_doc}");
    assert_eq!(
        created_doc["providerOptions"]["maxTurns"], 3,
        "{created_doc}"
    );
    assert_eq!(
        created_doc["providerOptions"]["effort"], "high",
        "{created_doc}"
    );
    assert!(
        ran.status.success(),
        "{ran_doc} {}",
        String::from_utf8_lossy(&ran.stderr)
    );
    for out in [&bad_feature, &bad_workspace] {
        assert_eq!(out.status.code(), Some(2));
        let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(doc["code"], "invalid_config", "{doc}");
    }

    // Local ls prints the same agent projection as routed
    // create; exactly the two valid agents exist.
    let out = agents(home.path(), &["--json", "ls", "--background"]);
    assert!(out.status.success());
    let rows: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let rows = rows.as_array().unwrap();
    assert_eq!(rows.len(), 2, "{rows:?}");
    let created_row = rows
        .iter()
        .find(|row| row["id"] == created_doc["id"])
        .unwrap();
    assert_eq!(
        created_row["providerOptions"]["maxTurns"], 3,
        "{created_row}"
    );
    assert!(created_row.get("config").is_none(), "{created_row}");
    let run_row = rows
        .iter()
        .find(|row| row["id"] == ran_doc["agentId"])
        .unwrap();
    assert_eq!(run_row["title"], "Routed run", "{run_row}");
    assert_eq!(run_row["background"], true, "{run_row}");
    assert!(run_row.get("config").is_none(), "{run_row}");
}

#[test]
fn workspace_status_cli_json_human_and_not_found() {
    let home = TempHome::new();
    let cwd = home.path().to_str().unwrap().to_string();
    let out = agents(home.path(), &["--json", "workspace", "create", &cwd]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let ws: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let workspace_id = ws["workspaceId"].as_str().unwrap().to_string();

    let out = agents(
        home.path(),
        &["--json", "workspace", "status", &workspace_id],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let status: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(status["workspaceId"], workspace_id, "{status}");
    assert_eq!(status["isGitRepository"], false, "{status}");
    assert_eq!(status["clean"], true, "{status}");

    let out = agents(home.path(), &["workspace", "status", &workspace_id]);
    assert!(out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stdout).contains("not a git repository"),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );

    let out = agents(
        home.path(),
        &["--json", "workspace", "status", "no-such-workspace"],
    );
    assert_eq!(
        out.status.code(),
        Some(3),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
}

#[test]
fn workspace_run_script_cli_json_human_failure_and_not_found() {
    let home = TempHome::new();
    let ws_dir = TempHome::new();
    std::fs::write(
        ws_dir.path().join("package.json"),
        r#"{"scripts":{"hello":"echo hello-from-script","fail":"echo oops >&2; exit 3"}}"#,
    )
    .unwrap();
    let cwd = ws_dir.path().to_str().unwrap().to_string();
    let out = agents(home.path(), &["--json", "workspace", "create", &cwd]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let ws: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let workspace_id = ws["workspaceId"].as_str().unwrap().to_string();

    // --json prints the RPC payload shape, exit 0 on success.
    let out = agents(
        home.path(),
        &["--json", "workspace", "run-script", &workspace_id, "hello"],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let result: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(result["workspaceId"], workspace_id, "{result}");
    assert_eq!(result["script"], "hello");
    assert_eq!(result["success"], true);
    assert_eq!(result["exitCode"], 0);
    assert!(
        result["stdout"]
            .as_str()
            .unwrap()
            .contains("hello-from-script"),
        "{result}"
    );

    // Human mode prints script stdout.
    let out = agents(
        home.path(),
        &["workspace", "run-script", &workspace_id, "hello"],
    );
    assert!(out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stdout).contains("hello-from-script"),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );

    // Non-zero script exit: output still printed, CLI exit 1
    // (the script's own code stays in --json exitCode).
    let out = agents(
        home.path(),
        &["--json", "workspace", "run-script", &workspace_id, "fail"],
    );
    assert_eq!(out.status.code(), Some(1));
    let result: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(result["success"], false, "{result}");
    assert_eq!(result["exitCode"], 3);
    let out = agents(
        home.path(),
        &["workspace", "run-script", &workspace_id, "fail"],
    );
    assert_eq!(out.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("oops"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );

    // Unknown workspace is exit 3; unknown script and blank
    // script are usage errors (exit 2), nothing executes.
    let out = agents(
        home.path(),
        &[
            "--json",
            "workspace",
            "run-script",
            "no-such-workspace",
            "hello",
        ],
    );
    assert_eq!(out.status.code(), Some(3));
    let out = agents(
        home.path(),
        &["--json", "workspace", "run-script", &workspace_id, "nope"],
    );
    assert_eq!(
        out.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
    let out = agents(
        home.path(),
        &["workspace", "run-script", &workspace_id, "  "],
    );
    assert_eq!(out.status.code(), Some(2));
}

/// A missing envPassThrough variable must not warn on every
/// CLI invocation: registry construction is silent, doctor is
/// the surface that reports it.
#[test]
fn missing_env_pass_through_silent_on_unrelated_commands() {
    let home = TempHome::new();
    std::fs::write(
        home.path().join("config.json"),
        serde_json::json!({
            "agents": { "providers": { "envprov": {
                "extends": "claude",
                "models": ["xxx"],
                "envPassThrough": ["AGENTS_DOCTOR_MISSING_XYZ"],
            } } }
        })
        .to_string(),
    )
    .unwrap();
    for args in [
        vec!["--json", "provider", "ls"],
        vec!["--json", "workspace", "ls"],
    ] {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_agents"));
        cmd.arg("--home").arg(home.path()).args(&args);
        cmd.env_remove("AGENTS_DOCTOR_MISSING_XYZ");
        let out = cmd.output().unwrap();
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            !stderr.contains("envPassThrough"),
            "{args:?} warned on stderr: {stderr}"
        );
    }
}

#[test]
fn relative_cwd_absolutized_and_schedule_timezone_unknown_id_exit3() {
    let home = TempHome::new();
    let work = home.path().join("work");
    std::fs::create_dir_all(work.join("sub")).unwrap();
    // create --cwd sub from caller cwd `work`: stored cwd is
    // the caller's sub, never "." or a daemon-relative path.
    let out = Command::new(env!("CARGO_BIN_EXE_agents"))
        .arg("--home")
        .arg(home.path())
        .args(["--json", "create", "--provider", "mock", "--cwd", "sub"])
        .current_dir(&work)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let agent: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(
        agent["cwd"].as_str().unwrap(),
        std::fs::canonicalize(work.join("sub"))
            .unwrap()
            .to_str()
            .unwrap()
    );
    // schedule create target cwd likewise.
    let out = Command::new(env!("CARGO_BIN_EXE_agents"))
        .arg("--home")
        .arg(home.path())
        .args([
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
            "sub",
        ])
        .current_dir(&work)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let schedule: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let cwd = schedule["target"]["config"]["cwd"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    assert!(
        cwd.ends_with("/work/sub") && cwd.starts_with('/'),
        "schedule target cwd absolutized: {schedule}"
    );
    // schedule update --timezone on unknown id: exit 3
    // schedule_not_found, not generic error.
    let out = agents(
        home.path(),
        &[
            "--json",
            "schedule",
            "update",
            "no-such-id",
            "--timezone",
            "UTC",
        ],
    );
    assert_eq!(
        out.status.code(),
        Some(3),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&out.stdout).contains("schedule_not_found"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn schedule_blank_optional_strings_refused_create_and_update() {
    // MCP parity: a present-but-blank optional schedule string
    // is invalid_config (exit 2) on create and update, never
    // stored to fail every run. Clearing the name stays
    // --clear-name, not a blank --name.
    let home = TempHome::new();
    let cwd = home.path().to_str().unwrap().to_string();
    let base: Vec<&str> = vec![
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
    ];
    for flag in [
        "--name",
        "--model",
        "--mode",
        "--thinking",
        "--title",
        "--system-prompt",
    ] {
        let mut args = base.clone();
        args.extend([flag, "  "]);
        let out = agents(home.path(), &args);
        assert_eq!(
            out.status.code(),
            Some(2),
            "{flag}: {} {}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(doc["code"], "invalid_config", "{flag}: {doc}");
    }
    // Blank required/conditional strings refuse the same way,
    // including --cwd (absolutizing " " would hide the blank).
    for args in [
        vec![
            "--json",
            "schedule",
            "create",
            "--prompt",
            " ",
            "--every-ms",
            "60000",
            "--provider",
            "mock",
            "--cwd",
            &cwd,
        ],
        vec![
            "--json",
            "schedule",
            "create",
            "--prompt",
            "hi",
            "--every-ms",
            "60000",
            "--provider",
            " ",
            "--cwd",
            &cwd,
        ],
        vec![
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
            " ",
        ],
        vec![
            "--json",
            "schedule",
            "create",
            "--prompt",
            "hi",
            "--every-ms",
            "60000",
            "--agent-id",
            " ",
        ],
        vec![
            "--json",
            "schedule",
            "create",
            "--prompt",
            "hi",
            "--cron",
            " ",
            "--provider",
            "mock",
            "--cwd",
            &cwd,
        ],
        vec![
            "--json",
            "schedule",
            "create",
            "--prompt",
            "hi",
            "--cron",
            "0 9 * * *",
            "--timezone",
            " ",
            "--provider",
            "mock",
            "--cwd",
            &cwd,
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
        let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(doc["code"], "invalid_config", "{args:?}: {doc}");
    }
    let ls = agents(home.path(), &["--json", "schedule", "ls"]);
    let doc: serde_json::Value = serde_json::from_slice(&ls.stdout).unwrap();
    assert_eq!(doc, serde_json::json!([]), "blank creates persisted: {doc}");

    // A valid schedule, then blank updates refuse without
    // mutating it; --clear-name still clears.
    let mut args = base.clone();
    args.extend(["--name", "nightly"]);
    let out = agents(home.path(), &args);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let created: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let id = created["id"].as_str().unwrap().to_string();
    for extra in [
        vec!["--name", "  "],
        vec!["--prompt", ""],
        vec!["--cron", " "],
        vec!["--cron", "0 9 * * *", "--timezone", " "],
        vec!["--timezone", " "],
    ] {
        let mut args = vec!["--json", "schedule", "update", &id];
        args.extend(extra.iter().copied());
        let out = agents(home.path(), &args);
        assert_eq!(
            out.status.code(),
            Some(2),
            "{extra:?}: {} {}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(doc["code"], "invalid_config", "{extra:?}: {doc}");
    }
    let ls = agents(home.path(), &["--json", "schedule", "ls"]);
    let doc: serde_json::Value = serde_json::from_slice(&ls.stdout).unwrap();
    assert_eq!(doc[0]["name"], "nightly", "blank update mutated: {doc}");
    assert_eq!(doc[0]["prompt"], "hi", "{doc}");
    let out = agents(
        home.path(),
        &["--json", "schedule", "update", &id, "--clear-name"],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(doc["name"].is_null(), "{doc}");
}

#[test]
fn workspace_ls_all_create_background_project_and_logs_paging() {
    let home = TempHome::new();
    let work = home.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    // workspace create --background: hidden from default ls,
    // shown with --background; --project-id reuses project.
    let out = agents(
        home.path(),
        &[
            "--json",
            "workspace",
            "create",
            work.to_str().unwrap(),
            "--background",
        ],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let ws: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(ws["background"], true, "{ws}");
    let project_id = ws["projectId"].as_str().unwrap().to_string();
    let ws_id = ws["workspaceId"].as_str().unwrap().to_string();
    let out = agents(home.path(), &["--json", "workspace", "ls"]);
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "[]");
    let out = agents(home.path(), &["--json", "workspace", "ls", "--background"]);
    assert!(String::from_utf8_lossy(&out.stdout).contains(&ws_id));
    let work2 = home.path().join("work2");
    std::fs::create_dir_all(&work2).unwrap();
    let out = agents(
        home.path(),
        &[
            "--json",
            "workspace",
            "create",
            work2.to_str().unwrap(),
            "--project-id",
            &project_id,
        ],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let ws2: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(ws2["projectId"], project_id.as_str(), "{ws2}");
    // Archive ws2: hidden by default, shown with --all.
    let ws2_id = ws2["workspaceId"].as_str().unwrap().to_string();
    let out = agents(home.path(), &["workspace", "archive", &ws2_id]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let out = agents(home.path(), &["--json", "workspace", "ls"]);
    assert!(!String::from_utf8_lossy(&out.stdout).contains(&ws2_id));
    let out = agents(home.path(), &["--json", "workspace", "ls", "--all"]);
    assert!(String::from_utf8_lossy(&out.stdout).contains(&ws2_id));
    // logs paging: run mock agent, page after/before seq.
    let out = agents(
        home.path(),
        &[
            "--json",
            "run",
            "hello",
            "--provider",
            "mock",
            "--cwd",
            work.to_str().unwrap(),
        ],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let run: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let agent_id = run["agentId"].as_str().unwrap().to_string();
    // logs --json is the full agent.logs wire payload (object
    // envelope, not the old bare items array): epoch/window/
    // reset/gap/hasOlder/hasNewer/retirements ride along.
    let logs_json = |args: &[&str]| -> (Output, serde_json::Value) {
        let mut full = vec!["--json", "logs", agent_id.as_str()];
        full.extend_from_slice(args);
        let out = agents(home.path(), &full);
        let doc: serde_json::Value =
            serde_json::from_slice(&out.stdout).unwrap_or(serde_json::Value::Null);
        (out, doc)
    };
    let (out, page) = logs_json(&[]);
    assert!(out.status.success(), "{page}");
    assert_eq!(page["agentId"], agent_id.as_str(), "{page}");
    assert_eq!(page["direction"], "tail", "{page}");
    assert_eq!(page["reset"], false, "{page}");
    assert_eq!(page["staleCursor"], false, "{page}");
    assert_eq!(page["gap"], false, "{page}");
    assert_eq!(page["hasOlder"], false, "{page}");
    assert_eq!(page["hasNewer"], false, "{page}");
    assert!(page["retirements"].is_array(), "{page}");
    assert!(page["rows"].is_array(), "{page}");
    let epoch = page["epoch"].as_str().expect("epoch").to_string();
    let retirement_count = page["retirementCount"].as_u64().expect("retirementCount");
    let seqs: Vec<u64> = page["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|r| r["seq"].as_u64())
        .collect();
    assert!(seqs.len() >= 2, "{page}");
    // endSeq/window.maxSeq are the page's seqEnd (a merged
    // row's items seq is its seqStart, so endSeq >= last seq).
    assert_eq!(page["window"]["maxSeq"], page["endSeq"], "{page}");
    assert!(
        page["endSeq"].as_u64().unwrap() >= *seqs.last().unwrap(),
        "{page}"
    );
    let end_seq = page["endSeq"].as_u64().unwrap();
    let first = seqs[0];
    let (out, after) = logs_json(&["--after-seq", &first.to_string()]);
    assert!(out.status.success(), "{after}");
    assert_eq!(after["direction"], "after", "{after}");
    assert!(
        after["items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["seq"].as_u64().unwrap() > first),
        "{after}"
    );
    let last = *seqs.last().unwrap();
    let (out, before) = logs_json(&["--before-seq", &last.to_string(), "--limit", "1"]);
    assert!(out.status.success(), "{before}");
    assert_eq!(before["direction"], "before", "{before}");
    assert_eq!(before["items"].as_array().unwrap().len(), 1, "{before}");
    assert!(
        before["items"][0]["seq"].as_u64().unwrap() < last,
        "{before}"
    );
    assert_eq!(before["hasNewer"], true, "{before}");
    // --cursor JSON with the page's epoch/retirementCount pages
    // after; --direction before flips it; the epoch flags
    // compose the same cursor onto a seq flag.
    let cursor =
        format!(r#"{{"seq":{first},"epoch":"{epoch}","retirementCount":{retirement_count}}}"#);
    let (out, via_cursor) = logs_json(&["--cursor", &cursor]);
    assert!(out.status.success(), "{via_cursor}");
    assert_eq!(via_cursor["direction"], "after", "{via_cursor}");
    assert_eq!(via_cursor["reset"], false, "{via_cursor}");
    assert!(
        via_cursor["items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["seq"].as_u64().unwrap() > first),
        "{via_cursor}"
    );
    let cursor = format!(r#"{{"seq":{last},"epoch":"{epoch}"}}"#);
    let (out, via_cursor) =
        logs_json(&["--direction", "before", "--cursor", &cursor, "--limit", "1"]);
    assert!(out.status.success(), "{via_cursor}");
    assert_eq!(via_cursor["direction"], "before", "{via_cursor}");
    assert_eq!(
        via_cursor["items"].as_array().unwrap().len(),
        1,
        "{via_cursor}"
    );
    let (out, via_flags) = logs_json(&[
        "--after-seq",
        &first.to_string(),
        "--epoch",
        &epoch,
        "--retirement-count",
        &retirement_count.to_string(),
    ]);
    assert!(out.status.success(), "{via_flags}");
    assert_eq!(via_flags["reset"], false, "{via_flags}");
    // A stale epoch (JSON or flag) and a stale retirement count
    // reset to the tail page with staleCursor, never old rows.
    for args in [
        vec![
            "--cursor".to_string(),
            format!(r#"{{"seq":{first},"epoch":"not-the-epoch"}}"#),
        ],
        vec![
            "--after-seq".to_string(),
            first.to_string(),
            "--epoch".to_string(),
            "not-the-epoch".to_string(),
        ],
        vec![
            "--after-seq".to_string(),
            first.to_string(),
            "--epoch".to_string(),
            epoch.clone(),
            "--retirement-count".to_string(),
            (retirement_count + 1).to_string(),
        ],
    ] {
        let refs: Vec<&str> = args.iter().map(String::as_str).collect();
        let (out, stale) = logs_json(&refs);
        assert!(out.status.success(), "{stale}");
        assert_eq!(stale["reset"], true, "{stale}");
        assert_eq!(stale["staleCursor"], true, "{stale}");
        assert_eq!(stale["epoch"], epoch.as_str(), "{stale}");
        assert_eq!(stale["endSeq"].as_u64().unwrap(), end_seq, "{stale}");
    }
    // Human output names the reset before the rows.
    let out = agents(
        home.path(),
        &[
            "logs",
            &agent_id,
            "--after-seq",
            &first.to_string(),
            "--epoch",
            "nope",
        ],
    );
    assert!(out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stdout).contains("(cursor reset: stale cursor;"),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
    // --whole-turns extends a 1-row tail to the whole turn.
    let (out, whole) = logs_json(&["--limit", "1", "--whole-turns"]);
    assert!(out.status.success(), "{whole}");
    assert!(
        whole["items"].as_array().unwrap().len() > 1,
        "whole turn extends: {whole}"
    );
    assert_eq!(whole["items"][0]["type"], "user_message", "{whole}");
    // Conflicting/malformed paging is a usage error (exit 2,
    // invalid_config under --json), never a reinterpreted page.
    let out = agents(
        home.path(),
        &["logs", &agent_id, "--after-seq", "1", "--before-seq", "2"],
    );
    assert_eq!(out.status.code(), Some(2));
    for args in [
        vec!["--cursor", "nope"],
        vec!["--cursor", r#"{"epoch":"e"}"#],
        vec!["--cursor", r#"{"seq":1,"bogus":2}"#],
        vec!["--direction", "tail", "--cursor", r#"{"seq":1}"#],
        vec!["--direction", "after"],
        vec!["--epoch", "e1"],
    ] {
        let (out, doc) = logs_json(&args);
        assert_eq!(out.status.code(), Some(2), "{args:?}: {doc}");
        assert_eq!(doc["code"], "invalid_config", "{args:?}: {doc}");
    }
    // Unknown agent stays agent_not_found / exit 3.
    let out = agents(home.path(), &["--json", "logs", "no-such-agent"]);
    assert_eq!(out.status.code(), Some(3));
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc["code"], "agent_not_found", "{doc}");
}

/// `logs` routed through a daemon holding the home answers
/// the same full `agent.logs` envelope as the local path
/// (epoch/reset/staleCursor/gap/window/hasOlder/hasNewer/
/// retirements), honors `--cursor`/`--whole-turns`, and keeps
/// the local error taxonomy: malformed cursor exit 2 before
/// routing, unknown agent `agent_not_found` exit 3.
#[test]
fn routed_logs_envelope_cursor_and_whole_turns_match_local() {
    let home = TempHome::new();
    let cwd = home.path().to_str().unwrap().to_string();
    let out = agents(
        home.path(),
        &[
            "--json",
            "run",
            "hello",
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
    let run: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let agent_id = run["agentId"].as_str().unwrap().to_string();
    let out = agents(home.path(), &["--json", "logs", &agent_id]);
    assert!(out.status.success());
    let local: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();

    let (mut daemon, url) = spawn_daemon(home.path());
    let routed = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_agents"))
            .arg("--home")
            .arg(home.path())
            .arg("--daemon-url")
            .arg(&url)
            .args(args)
            .output()
            .unwrap()
    };
    let tail = routed(&["--json", "logs", &agent_id]);
    let whole = routed(&["--json", "logs", &agent_id, "--limit", "1", "--whole-turns"]);
    let stale = routed(&[
        "--json",
        "logs",
        &agent_id,
        "--cursor",
        r#"{"seq":1,"epoch":"not-the-epoch","retirementCount":0}"#,
    ]);
    let bad_cursor = routed(&["--json", "logs", &agent_id, "--cursor", "nope"]);
    let unknown = routed(&["--json", "logs", "no-such-agent"]);
    let human = routed(&["logs", &agent_id]);
    let _ = daemon.kill();
    let _ = daemon.wait();

    assert!(
        tail.status.success(),
        "{}",
        String::from_utf8_lossy(&tail.stderr)
    );
    let tail: serde_json::Value = serde_json::from_slice(&tail.stdout).unwrap();
    // Same envelope as local (no requestId leak), same page.
    assert!(tail.get("requestId").is_none(), "{tail}");
    let mut local_keys: Vec<&str> = local
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    let mut routed_keys: Vec<&str> = tail
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    local_keys.sort_unstable();
    routed_keys.sort_unstable();
    assert_eq!(routed_keys, local_keys, "{tail} vs {local}");
    assert_eq!(tail["epoch"], local["epoch"], "{tail}");
    assert_eq!(tail["items"], local["items"], "{tail}");
    assert_eq!(tail["window"], local["window"], "{tail}");
    assert_eq!(tail["reset"], false, "{tail}");
    assert!(tail["retirements"].is_array(), "{tail}");

    assert!(whole.status.success());
    let whole: serde_json::Value = serde_json::from_slice(&whole.stdout).unwrap();
    assert!(
        whole["items"].as_array().unwrap().len() > 1,
        "whole turn extends routed: {whole}"
    );
    assert_eq!(whole["items"][0]["type"], "user_message", "{whole}");

    assert!(stale.status.success());
    let stale: serde_json::Value = serde_json::from_slice(&stale.stdout).unwrap();
    assert_eq!(stale["reset"], true, "{stale}");
    assert_eq!(stale["staleCursor"], true, "{stale}");
    assert_eq!(stale["epoch"], local["epoch"], "{stale}");

    assert_eq!(bad_cursor.status.code(), Some(2));
    let doc: serde_json::Value = serde_json::from_slice(&bad_cursor.stdout).unwrap();
    assert_eq!(doc["code"], "invalid_config", "{doc}");
    assert_eq!(unknown.status.code(), Some(3));
    let doc: serde_json::Value = serde_json::from_slice(&unknown.stdout).unwrap();
    assert_eq!(doc["code"], "agent_not_found", "{doc}");

    assert!(human.status.success());
    assert!(
        String::from_utf8_lossy(&human.stdout).contains("seq="),
        "{}",
        String::from_utf8_lossy(&human.stdout)
    );
}

/// Loop-51 parity bundle, local path: `pluginsEnabled: false`
/// lists empty (exit 0) and names `plugins_disabled` (exit 2);
/// schedule create/pause/resume human output prints the real
/// status (completed, never hardcoded active/paused); an empty
/// schedule update refuses; `--no-notify-on-finish` persists on
/// create/run and `--notify-on-finish` re-enables on
/// `run --agent-id`.
#[test]
fn loop51_cli_parity_bundle_local() {
    let home = TempHome::new();
    let cwd = home.path().to_str().unwrap().to_string();
    std::fs::write(
        home.path().join("config.json"),
        r#"{"version":1,"pluginsEnabled":false,"plugins":{"echo":{"source":"directory","path":"/nonexistent-echo","enabled":true}}}"#,
    )
    .unwrap();
    let doc = |out: &Output| -> serde_json::Value {
        serde_json::from_slice(&out.stdout).unwrap_or_else(|_| {
            panic!(
                "not one JSON doc: {} {}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            )
        })
    };

    // Plugin ls / usage reports: empty success, both shapes.
    let out = agents(home.path(), &["--json", "plugin", "ls"]);
    assert_eq!(out.status.code(), Some(0), "{}", doc(&out));
    assert_eq!(doc(&out), serde_json::json!({ "plugins": [] }));
    let out = agents(home.path(), &["plugin", "ls"]);
    assert_eq!(out.status.code(), Some(0));
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        "no plugins configured"
    );
    let out = agents(home.path(), &["--json", "plugin", "usage", "reports"]);
    assert_eq!(out.status.code(), Some(0), "{}", doc(&out));
    assert_eq!(doc(&out), serde_json::json!({ "reports": [] }));
    // Named plugin: plugins_disabled exit 2.
    for args in [
        vec!["--json", "plugin", "call", "echo", "echo", "{}"],
        vec!["--json", "plugin", "settings", "get", "echo"],
        vec!["--json", "plugin", "usage", "check", "echo", "src"],
    ] {
        let out = agents(home.path(), &args);
        assert_eq!(out.status.code(), Some(2), "{args:?}: {}", doc(&out));
        assert_eq!(doc(&out)["code"], "plugins_disabled", "{args:?}");
    }

    // Schedule created at its cap is completed in human output;
    // pause/resume of it stay completed.
    let out = agents(
        home.path(),
        &[
            "schedule",
            "create",
            "--prompt",
            "hi",
            "--every-ms",
            "60000",
            "--max-runs",
            "0",
            "--provider",
            "mock",
            "--cwd",
            &cwd,
        ],
    );
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let line = String::from_utf8_lossy(&out.stdout).into_owned();
    assert!(line.contains("  completed  "), "{line}");
    assert!(!line.contains("active"), "{line}");
    let id = line.split_whitespace().next().unwrap().to_string();
    for verb in ["pause", "resume"] {
        let out = agents(home.path(), &["schedule", verb, &id]);
        assert_eq!(out.status.code(), Some(0), "{verb}");
        let line = String::from_utf8_lossy(&out.stdout).into_owned();
        assert_eq!(line.trim(), format!("{id}  completed"), "{verb}");
    }
    // Empty update refuses; a real one still works.
    let out = agents(home.path(), &["--json", "schedule", "update", &id]);
    assert_eq!(out.status.code(), Some(2), "{}", doc(&out));
    assert_eq!(doc(&out)["code"], "invalid_config", "{}", doc(&out));
    let out = agents(
        home.path(),
        &["--json", "schedule", "update", &id, "--prompt", "bye"],
    );
    assert_eq!(out.status.code(), Some(0), "{}", doc(&out));
    assert_eq!(doc(&out)["prompt"], "bye");

    // Notify flags: create opt-out persists, run --agent-id
    // re-enables, run (new) opt-out persists, both flags conflict.
    let out = agents(
        home.path(),
        &[
            "--json",
            "create",
            "--provider",
            "mock",
            "--cwd",
            &cwd,
            "--no-notify-on-finish",
        ],
    );
    assert_eq!(out.status.code(), Some(0), "{}", doc(&out));
    let created = doc(&out);
    assert_eq!(
        created["labels"]["paseo.notify-on-finish"], "false",
        "{created}"
    );
    let agent_id = created["id"].as_str().unwrap().to_string();
    let out = agents(
        home.path(),
        &[
            "--json",
            "run",
            "hello",
            "--agent-id",
            &agent_id,
            "--notify-on-finish",
        ],
    );
    assert_eq!(out.status.code(), Some(0), "{}", doc(&out));
    let out = agents(home.path(), &["--json", "inspect", &agent_id]);
    assert_eq!(out.status.code(), Some(0), "{}", doc(&out));
    assert!(
        doc(&out)["labels"].get("paseo.notify-on-finish").is_none(),
        "{}",
        doc(&out)
    );
    let out = agents(
        home.path(),
        &[
            "--json",
            "run",
            "hello",
            "--provider",
            "mock",
            "--cwd",
            &cwd,
            "--no-notify-on-finish",
        ],
    );
    assert_eq!(out.status.code(), Some(0), "{}", doc(&out));
    let run_id = doc(&out)["agentId"].as_str().unwrap().to_string();
    let out = agents(home.path(), &["--json", "inspect", &run_id]);
    assert_eq!(
        doc(&out)["labels"]["paseo.notify-on-finish"],
        "false",
        "{}",
        doc(&out)
    );
    // Detached existing-agent run applies the flag before
    // spawning the worker.
    let out = agents(
        home.path(),
        &[
            "--json",
            "run",
            "hello again",
            "--agent-id",
            &agent_id,
            "--detach",
            "--no-notify-on-finish",
        ],
    );
    assert_eq!(out.status.code(), Some(0), "{}", doc(&out));
    let out = agents(home.path(), &["--json", "inspect", &agent_id]);
    assert_eq!(
        doc(&out)["labels"]["paseo.notify-on-finish"],
        "false",
        "{}",
        doc(&out)
    );
    let out = agents(home.path(), &["wait", &agent_id, "--timeout-secs", "30"]);
    assert_eq!(out.status.code(), Some(0), "detached worker settles");
    let out = agents(
        home.path(),
        &[
            "create",
            "--provider",
            "mock",
            "--cwd",
            &cwd,
            "--notify-on-finish",
            "--no-notify-on-finish",
        ],
    );
    assert_eq!(out.status.code(), Some(2), "conflicting notify flags");
}

/// Loop-51 parity bundle, daemon-routed path: the same
/// `pluginsEnabled: false` shapes as local (empty ls exit 0,
/// named `plugins_disabled` exit 2, reload included) and the
/// notify flags on routed create/run.
#[test]
fn loop51_cli_parity_bundle_routed() {
    let home = TempHome::new();
    let cwd = home.path().to_str().unwrap().to_string();
    std::fs::write(
        home.path().join("config.json"),
        r#"{"version":1,"pluginsEnabled":false,"plugins":{"echo":{"source":"directory","path":"/nonexistent-echo","enabled":true}}}"#,
    )
    .unwrap();
    let (mut daemon, url) = spawn_daemon(home.path());
    let routed = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_agents"))
            .arg("--home")
            .arg(home.path())
            .arg("--daemon-url")
            .arg(&url)
            .args(args)
            .output()
            .unwrap()
    };
    let mut results: Vec<(&str, Output)> = vec![
        ("plugin-ls", routed(&["--json", "plugin", "ls"])),
        (
            "plugin-call",
            routed(&["--json", "plugin", "call", "echo", "echo", "{}"]),
        ),
        (
            "plugin-reload",
            routed(&["--json", "plugin", "reload", "echo"]),
        ),
        (
            "plugin-reports",
            routed(&["--json", "plugin", "usage", "reports"]),
        ),
        (
            "create",
            routed(&[
                "--json",
                "create",
                "--provider",
                "mock",
                "--cwd",
                &cwd,
                "--no-notify-on-finish",
            ]),
        ),
    ];
    let created: serde_json::Value =
        serde_json::from_slice(&results[4].1.stdout).unwrap_or(serde_json::Value::Null);
    let agent_id = created["id"].as_str().unwrap_or_default().to_string();
    results.push((
        "run-existing",
        routed(&[
            "--json",
            "run",
            "hello",
            "--agent-id",
            &agent_id,
            "--notify-on-finish",
        ]),
    ));
    results.push((
        "run-new",
        routed(&[
            "--json",
            "run",
            "hello",
            "--provider",
            "mock",
            "--cwd",
            &cwd,
            "--no-notify-on-finish",
        ]),
    ));
    let run_new: serde_json::Value =
        serde_json::from_slice(&results[6].1.stdout).unwrap_or(serde_json::Value::Null);
    let run_new_id = run_new["agentId"].as_str().unwrap_or_default().to_string();
    results.push((
        "run-detach-existing",
        routed(&[
            "--json",
            "run",
            "hello again",
            "--agent-id",
            &agent_id,
            "--detach",
            "--no-notify-on-finish",
        ]),
    ));
    // Inspect is in-process read-only; it sees daemon-persisted labels.
    results.push((
        "inspect-existing",
        agents(home.path(), &["--json", "inspect", &agent_id]),
    ));
    results.push((
        "inspect-new",
        agents(home.path(), &["--json", "inspect", &run_new_id]),
    ));
    let _ = daemon.kill();
    let _ = daemon.wait();

    let get = |name: &str| {
        results
            .iter()
            .find(|(n, _)| *n == name)
            .map(|(_, out)| out)
            .unwrap()
    };
    let doc = |name: &str| -> serde_json::Value {
        let out = get(name);
        serde_json::from_slice(&out.stdout).unwrap_or_else(|_| {
            panic!(
                "{name}: not one JSON doc: {} {}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            )
        })
    };
    assert_eq!(
        get("plugin-ls").status.code(),
        Some(0),
        "{}",
        doc("plugin-ls")
    );
    assert_eq!(doc("plugin-ls"), serde_json::json!({ "plugins": [] }));
    assert_eq!(
        get("plugin-reports").status.code(),
        Some(0),
        "{}",
        doc("plugin-reports")
    );
    assert_eq!(doc("plugin-reports"), serde_json::json!({ "reports": [] }));
    for name in ["plugin-call", "plugin-reload"] {
        assert_eq!(get(name).status.code(), Some(2), "{name}: {}", doc(name));
        assert_eq!(doc(name)["code"], "plugins_disabled", "{name}");
    }
    assert_eq!(get("create").status.code(), Some(0), "{created}");
    assert_eq!(
        created["labels"]["paseo.notify-on-finish"], "false",
        "{created}"
    );
    assert_eq!(
        get("run-existing").status.code(),
        Some(0),
        "{}",
        doc("run-existing")
    );
    // Foreground run re-enabled, then detached run opted out
    // again via agent.prompt: final label is the opt-out.
    assert_eq!(
        get("run-detach-existing").status.code(),
        Some(0),
        "{}",
        doc("run-detach-existing")
    );
    assert_eq!(
        doc("inspect-existing")["labels"]["paseo.notify-on-finish"],
        "false",
        "{}",
        doc("inspect-existing")
    );
    assert_eq!(get("run-new").status.code(), Some(0), "{run_new}");
    assert_eq!(
        doc("inspect-new")["labels"]["paseo.notify-on-finish"],
        "false",
        "{}",
        doc("inspect-new")
    );
}

/// Loop-52 CLI parity bundle: local `plugin ls` status is
/// lowercase like the routed list; doctor empty `--version`
/// is `version: null` and a nonzero probe renders
/// `broken (exit N)` once; `logs --after-seq 0` is a usage
/// error; bare forge help precedes daemon-URL validation;
/// `status --json` home is a lossy string for a non-UTF-8
/// home instead of a panic.
#[test]
fn loop52_cli_parity_bundle() {
    // Local plugin ls human status casing.
    let home = TempHome::new();
    let plugin_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../plugin-examples/echo-python")
        .canonicalize()
        .unwrap();
    std::fs::write(
        home.path().join("config.json"),
        serde_json::json!({
            "version": 1,
            "pluginsEnabled": true,
            "plugins": {
                "echo-python": {
                    "source": "directory",
                    "path": plugin_dir,
                    "enabled": true,
                    "permissions": ["workspace.read"]
                }
            }
        })
        .to_string(),
    )
    .unwrap();
    let out = agents(home.path(), &["plugin", "ls"]);
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    assert_eq!(
        out.status.code(),
        Some(0),
        "{stdout} {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(stdout.contains("echo-python  running  "), "{stdout}");
    assert!(!stdout.contains("Running"), "{stdout}");

    // Doctor empty version -> null; broken exit rendered once.
    let home = TempHome::new();
    let write_script = |name: &str, body: &str| {
        let script = home.path().join(name);
        std::fs::write(&script, body).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        script
    };
    let empty = write_script("empty.sh", "#!/bin/sh\necho\n");
    let broken = write_script("broken.sh", "#!/bin/sh\nexit 3\n");
    std::fs::write(
        home.path().join("config.json"),
        serde_json::json!({
            "agents": { "providers": {
                "emptyprov": {
                    "extends": "claude", "label": "Empty",
                    "command": [empty.to_str().unwrap()], "models": ["xxx"]
                },
                "brokenprov": {
                    "extends": "claude", "label": "Broken",
                    "command": [broken.to_str().unwrap()], "models": ["xxx"]
                }
            } }
        })
        .to_string(),
    )
    .unwrap();
    let out = agents(home.path(), &["--json", "provider", "doctor", "emptyprov"]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc[0]["status"], "ok", "{doc}");
    assert_eq!(doc[0]["version"], serde_json::Value::Null, "{doc}");
    let out = agents(home.path(), &["--json", "provider", "doctor", "brokenprov"]);
    assert_eq!(out.status.code(), Some(1));
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc[0]["status"], "broken (exit 3)", "{doc}");
    assert_eq!(doc[0]["version"], serde_json::Value::Null, "{doc}");

    // logs --after-seq 0: usage error, JSON and plain.
    let out = agents(
        home.path(),
        &["--json", "logs", "some-agent", "--after-seq", "0"],
    );
    assert_eq!(out.status.code(), Some(2));
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc["code"], "usage", "{doc}");
    let out = agents(home.path(), &["logs", "some-agent", "--after-seq", "0"]);
    assert_eq!(out.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("--after-seq"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );

    // Bare forge help before daemon-URL validation; a real
    // command with the same bad URL still fails validation.
    for args in [vec!["forge"], vec!["forge", "github"]] {
        let out = Command::new(env!("CARGO_BIN_EXE_agents"))
            .arg("--home")
            .arg(home.path())
            .env("AGENTS_DAEMON_URL", "ws://example.com:6767")
            .args(&args)
            .output()
            .unwrap();
        assert_eq!(
            out.status.code(),
            Some(0),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            String::from_utf8_lossy(&out.stdout).contains("Usage:"),
            "{args:?}"
        );
    }
    let out = Command::new(env!("CARGO_BIN_EXE_agents"))
        .arg("--home")
        .arg(home.path())
        .env("AGENTS_DAEMON_URL", "ws://example.com:6767")
        .arg("status")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));

    // status --json with a non-UTF-8 home: lossy string.
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStringExt;
        let base = TempHome::new();
        let mut raw = base.path().as_os_str().as_encoded_bytes().to_vec();
        raw.extend_from_slice(b"/h\xff");
        let home = std::path::PathBuf::from(std::ffi::OsString::from_vec(raw));
        std::fs::create_dir_all(&home).unwrap();
        let out = Command::new(env!("CARGO_BIN_EXE_agents"))
            .arg("--home")
            .arg(&home)
            .args(["--json", "status"])
            .output()
            .unwrap();
        assert_eq!(
            out.status.code(),
            Some(0),
            "{} {}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        let shown = doc["home"].as_str().expect("home is a string");
        assert!(shown.contains('\u{fffd}'), "{shown}");
        assert!(shown.ends_with("/h\u{fffd}"), "{shown}");
    }
}

/// `daemon config get|update`, agent `mode|model|metadata|
/// detach|attention acknowledge`, and `workspace
/// title|metadata` (docs/cli.md): local `--json` shapes are
/// the daemon RPC payloads, clear/blank semantics refuse
/// before any write, metadata/config secrets stay redacted,
/// and unknown ids / invalid shapes keep the exit matrix.
#[test]
fn config_and_agent_workspace_settings_local() {
    let home = TempHome::new();
    let cwd = home.path().to_str().unwrap().to_string();
    let json = |args: &[&str]| -> (Output, serde_json::Value) {
        let out = agents(home.path(), args);
        let doc: serde_json::Value = serde_json::from_slice(&out.stdout)
            .unwrap_or_else(|_| panic!("{args:?}: {}", String::from_utf8_lossy(&out.stdout)));
        (out, doc)
    };

    // Config get on an empty home: the RPC shape, JSON with
    // or without --json.
    for args in [
        vec!["daemon", "config", "get"],
        vec!["--json", "daemon", "config", "get"],
    ] {
        let (out, doc) = json(&args);
        assert!(out.status.success(), "{args:?}: {doc}");
        let keys: Vec<&str> = doc
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            keys,
            ["config", "restartRequired", "storedNoConsumer"],
            "{doc}"
        );
        assert_eq!(doc["restartRequired"], serde_json::json!([]), "{doc}");
    }
    // A stored provider env secret is redacted in the view.
    std::fs::write(
        home.path().join("config.json"),
        r#"{"agents":{"providers":{"mine":{"extends":"mock","env":{"TOKEN":"sekret-value"}}}}}"#,
    )
    .unwrap();
    let (out, doc) = json(&["--json", "daemon", "config", "get"]);
    assert!(out.status.success(), "{doc}");
    assert_eq!(
        doc["config"]["agents"]["providers"]["mine"]["env"]["TOKEN"], "[redacted]",
        "{doc}"
    );
    assert!(!String::from_utf8_lossy(&out.stdout).contains("sekret-value"));

    // Sparse update: a live path applies, a startup-only path
    // is restart-required, the redacted env survives the
    // patch (omit-unchanged round trip).
    let (out, doc) = json(&[
        "--json",
        "daemon",
        "config",
        "update",
        r#"{"worktrees":{"root":"wt"},"daemon":{"listen":"127.0.0.1:6768"}}"#,
    ]);
    assert!(out.status.success(), "{doc}");
    let keys: Vec<&str> = doc
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(
        keys,
        ["config", "applied", "restartRequired", "storedNoConsumer"],
        "{doc}"
    );
    assert_eq!(
        doc["applied"],
        serde_json::json!(["worktrees.root"]),
        "{doc}"
    );
    assert_eq!(
        doc["restartRequired"],
        serde_json::json!(["daemon.listen"]),
        "{doc}"
    );
    let stored = std::fs::read_to_string(home.path().join("config.json")).unwrap();
    assert!(
        stored.contains("sekret-value"),
        "patch kept the secret: {stored}"
    );
    // Human update names the three classes; null removes.
    let out = agents(
        home.path(),
        &[
            "daemon",
            "config",
            "update",
            r#"{"daemon":{"listen":null}}"#,
        ],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8_lossy(&out.stdout).to_string();
    assert!(text.contains("config updated"), "{text}");
    assert!(text.contains("restart required: daemon.listen"), "{text}");
    // Invalid patch shapes/fields: exit 2 invalid_config, and
    // daemon.auth is not patchable.
    for patch in [
        "[]",
        "{not json",
        r#"{"daemon":{"listen":123}}"#,
        r#"{"daemon":{"auth":{"password":"x"}}}"#,
    ] {
        let (out, doc) = json(&["--json", "daemon", "config", "update", patch]);
        assert_eq!(out.status.code(), Some(2), "{patch}: {doc}");
        assert_eq!(doc["code"], "invalid_config", "{patch}: {doc}");
    }

    // A config whose typed parse fails stays readable and
    // repairable through get/update (no core start locally;
    // `ls` on the same home would refuse to default it).
    let broken = TempHome::new();
    std::fs::write(
        broken.path().join("config.json"),
        r#"{"daemon":{"listen":123}}"#,
    )
    .unwrap();
    let out = agents(broken.path(), &["--json", "daemon", "config", "get"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc["config"]["daemon"]["listen"], 123, "{doc}");
    let out = agents(
        broken.path(),
        &[
            "--json",
            "daemon",
            "config",
            "update",
            r#"{"daemon":{"listen":"127.0.0.1:6768"}}"#,
        ],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
    let out = agents(broken.path(), &["--json", "ls"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );

    // Agent settings on a mock agent.
    let (out, doc) = json(&["--json", "create", "--provider", "mock", "--cwd", &cwd]);
    assert!(out.status.success(), "{doc}");
    let id = doc["id"].as_str().unwrap().to_string();
    let (out, doc) = json(&["--json", "mode", &id, "plan"]);
    assert!(out.status.success(), "{doc}");
    assert_eq!(
        doc.as_object().unwrap().keys().collect::<Vec<_>>(),
        ["agent"],
        "{doc}"
    );
    assert_eq!(doc["agent"]["modeId"], "plan", "{doc}");
    let (out, doc) = json(&["--json", "mode", &id, "paln"]);
    assert_eq!(out.status.code(), Some(2), "{doc}");
    assert_eq!(doc["code"], "invalid_config", "{doc}");
    let (out, doc) = json(&["--json", "model", &id, "mock-9"]);
    assert!(out.status.success(), "{doc}");
    assert_eq!(doc["agent"]["model"], "mock-9", "{doc}");
    let (out, doc) = json(&["--json", "model", &id, "--clear"]);
    assert!(out.status.success(), "{doc}");
    assert_eq!(doc["agent"]["model"], serde_json::Value::Null, "{doc}");
    // Omission/blank is never a silent clear.
    for args in [
        vec!["--json", "model", &id],
        vec!["--json", "model", &id, " "],
        vec!["--json", "mode", &id, " "],
    ] {
        let (out, doc) = json(&args);
        assert_eq!(out.status.code(), Some(2), "{args:?}: {doc}");
        assert_eq!(doc["code"], "invalid_config", "{args:?}: {doc}");
    }
    // Metadata replaces wholesale, secrets redacted, {} clears.
    let (out, doc) = json(&[
        "--json",
        "metadata",
        &id,
        r#"{"team":"x","apiKey":"sekret"}"#,
    ]);
    assert!(out.status.success(), "{doc}");
    assert_eq!(doc["agent"]["metadata"]["team"], "x", "{doc}");
    assert_eq!(doc["agent"]["metadata"]["apiKey"], "[redacted]", "{doc}");
    assert!(!String::from_utf8_lossy(&out.stdout).contains("sekret"));
    let (out, doc) = json(&["--json", "metadata", &id, "{}"]);
    assert!(out.status.success(), "{doc}");
    assert_eq!(doc["agent"]["metadata"], serde_json::json!({}), "{doc}");
    let oversize = format!(r#"{{"k":"{}"}}"#, "x".repeat(70_000));
    for args in [
        vec!["--json", "metadata", &id, "[]"],
        vec!["--json", "metadata", &id, &oversize],
    ] {
        let (out, doc) = json(&args);
        assert_eq!(out.status.code(), Some(2), "{doc}");
        assert_eq!(doc["code"], "invalid_config", "{doc}");
    }

    // Detach drops parent/open-tab labels; attention
    // acknowledge clears the flag. Seed both on the record.
    let mut stack = vec![home.path().join("agents")];
    let mut record_path = None;
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path);
            } else if path
                .file_name()
                .is_some_and(|n| n == format!("{id}.json").as_str())
            {
                record_path = Some(path);
            }
        }
    }
    let record_path = record_path.expect("agent record file");
    let mut record: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&record_path).unwrap()).unwrap();
    record["labels"]["agents.parent-agent-id"] = serde_json::json!("parent-1");
    record["labels"]["paseo.parent-agent-id"] = serde_json::json!("parent-1");
    record["labels"]["agents.open-agent-tab.c1"] = serde_json::json!("true");
    record["requiresAttention"] = serde_json::json!(true);
    std::fs::write(&record_path, serde_json::to_vec(&record).unwrap()).unwrap();
    let (out, doc) = json(&["--json", "detach", &id]);
    assert!(out.status.success(), "{doc}");
    assert_eq!(
        doc["agent"]["parentAgentId"],
        serde_json::Value::Null,
        "{doc}"
    );
    assert_eq!(doc["agent"]["labels"], serde_json::json!({}), "{doc}");
    let (out, doc) = json(&["--json", "attention", "acknowledge", &id]);
    assert!(out.status.success(), "{doc}");
    assert_eq!(doc["agent"]["requiresAttention"], false, "{doc}");

    // Workspace title/metadata.
    let (out, doc) = json(&["--json", "workspace", "create", &cwd]);
    assert!(out.status.success(), "{doc}");
    let ws = doc["workspaceId"].as_str().unwrap().to_string();
    let (out, doc) = json(&["--json", "workspace", "title", &ws, " My Title "]);
    assert!(out.status.success(), "{doc}");
    assert_eq!(
        doc.as_object().unwrap().keys().collect::<Vec<_>>(),
        ["workspace"],
        "{doc}"
    );
    assert_eq!(doc["workspace"]["title"], "My Title", "{doc}");
    let (out, doc) = json(&["--json", "workspace", "metadata", &ws, r#"{"k":1}"#]);
    assert!(out.status.success(), "{doc}");
    assert_eq!(
        doc["workspace"]["metadata"],
        serde_json::json!({"k": 1}),
        "{doc}"
    );
    let (out, doc) = json(&["--json", "workspace", "title", &ws, "--clear"]);
    assert!(out.status.success(), "{doc}");
    assert_eq!(doc["workspace"]["title"], serde_json::Value::Null, "{doc}");
    for args in [
        vec!["--json", "workspace", "title", &ws],
        vec!["--json", "workspace", "title", &ws, " "],
        vec!["--json", "workspace", "metadata", &ws, "[]"],
    ] {
        let (out, doc) = json(&args);
        assert_eq!(out.status.code(), Some(2), "{args:?}: {doc}");
        assert_eq!(doc["code"], "invalid_config", "{args:?}: {doc}");
    }

    // Unknown ids: exit 3 with the entity code, every command.
    for (args, code) in [
        (vec!["--json", "mode", "nope", "plan"], "agent_not_found"),
        (vec!["--json", "model", "nope", "mock-1"], "agent_not_found"),
        (vec!["--json", "metadata", "nope", "{}"], "agent_not_found"),
        (vec!["--json", "detach", "nope"], "agent_not_found"),
        (
            vec!["--json", "attention", "acknowledge", "nope"],
            "agent_not_found",
        ),
        (
            vec!["--json", "workspace", "title", "nope", "T"],
            "workspace_not_found",
        ),
        (
            vec!["--json", "workspace", "metadata", "nope", "{}"],
            "workspace_not_found",
        ),
    ] {
        let (out, doc) = json(&args);
        assert_eq!(out.status.code(), Some(3), "{args:?}: {doc}");
        assert_eq!(doc["code"], code, "{args:?}: {doc}");
    }
}

/// The same settings route through a daemon holding the home
/// (live apply + publish + launch-snapshot restart classes),
/// and fail closed — never a secondary write — when the home
/// is held but the daemon is unreachable. Shape validation
/// still answers exit 2 before routing.
#[test]
fn config_and_settings_route_through_daemon_and_fail_closed() {
    let home = TempHome::new();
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
    let out = agents(home.path(), &["--json", "workspace", "create", &cwd]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let ws = doc["workspaceId"].as_str().unwrap().to_string();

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
    let routed = |args: &[&str]| -> Output {
        Command::new(env!("CARGO_BIN_EXE_agents"))
            .arg("--home")
            .arg(home.path())
            .arg("--daemon-url")
            .arg(&url)
            .args(args)
            .output()
            .unwrap()
    };
    let mut up = false;
    for _ in 0..50 {
        std::thread::sleep(std::time::Duration::from_millis(200));
        if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
            std::thread::sleep(std::time::Duration::from_millis(300));
            up = true;
            break;
        }
    }
    assert!(up, "daemon came up");
    let outputs: Vec<(Vec<String>, Output)> = [
        vec!["--json", "mode", &id, "plan"],
        vec!["--json", "model", &id, "mock-9"],
        vec!["--json", "metadata", &id, r#"{"team":"routed"}"#],
        vec!["--json", "detach", &id],
        vec!["--json", "attention", "acknowledge", &id],
        vec!["--json", "workspace", "title", &ws, "Routed"],
        vec!["--json", "workspace", "metadata", &ws, r#"{"k":2}"#],
        vec!["--json", "daemon", "config", "get"],
        vec![
            "--json",
            "daemon",
            "config",
            "update",
            r#"{"worktrees":{"root":"wt2"},"daemon":{"listen":"127.0.0.1:6769"}}"#,
        ],
        vec!["--json", "mode", "nope", "plan"],
        vec!["--json", "workspace", "title", "nope", "T"],
        vec!["--json", "metadata", &id, "[]"],
        vec!["--json", "model", &id],
    ]
    .into_iter()
    .map(|args| {
        let owned: Vec<String> = args.iter().map(|a| a.to_string()).collect();
        let out = routed(&args);
        (owned, out)
    })
    .collect();
    let _ = daemon.kill();
    let _ = daemon.wait();
    let doc_of = |index: usize| -> serde_json::Value {
        let (args, out) = &outputs[index];
        serde_json::from_slice(&out.stdout).unwrap_or_else(|_| {
            panic!(
                "{args:?}: {} {}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            )
        })
    };
    for (index, (args, out)) in outputs.iter().enumerate().take(9) {
        assert_eq!(out.status.code(), Some(0), "{args:?}: {}", doc_of(index));
    }
    assert_eq!(doc_of(0)["agent"]["modeId"], "plan", "{}", doc_of(0));
    assert_eq!(doc_of(1)["agent"]["model"], "mock-9", "{}", doc_of(1));
    assert_eq!(
        doc_of(2)["agent"]["metadata"]["team"],
        "routed",
        "{}",
        doc_of(2)
    );
    assert_eq!(doc_of(5)["workspace"]["title"], "Routed", "{}", doc_of(5));
    assert_eq!(
        doc_of(6)["workspace"]["metadata"],
        serde_json::json!({"k": 2}),
        "{}",
        doc_of(6)
    );
    assert!(doc_of(7)["config"].is_object(), "{}", doc_of(7));
    // Routed update: live path applied, listen pending
    // against the daemon's launch snapshot.
    assert_eq!(
        doc_of(8)["applied"],
        serde_json::json!(["worktrees.root"]),
        "{}",
        doc_of(8)
    );
    assert_eq!(
        doc_of(8)["restartRequired"],
        serde_json::json!(["daemon.listen"]),
        "{}",
        doc_of(8)
    );
    assert_eq!(outputs[9].1.status.code(), Some(3), "{}", doc_of(9));
    assert_eq!(doc_of(9)["code"], "agent_not_found", "{}", doc_of(9));
    assert_eq!(outputs[10].1.status.code(), Some(3), "{}", doc_of(10));
    assert_eq!(doc_of(10)["code"], "workspace_not_found", "{}", doc_of(10));
    for index in [11, 12] {
        assert_eq!(outputs[index].1.status.code(), Some(2), "{}", doc_of(index));
        assert_eq!(doc_of(index)["code"], "invalid_config", "{}", doc_of(index));
    }

    // Held home, unreachable daemon: fail closed, no
    // secondary write (config file byte-identical).
    let before = std::fs::read(home.path().join("config.json")).unwrap();
    let _lock = agents_fs::file_lock::FileLock::try_acquire(&home.path().join("paseo.pid"))
        .unwrap()
        .expect("lock free");
    for args in [
        vec!["daemon", "config", "get"],
        vec![
            "daemon",
            "config",
            "update",
            r#"{"daemon":{"listen":null}}"#,
        ],
        vec!["mode", &id, "default"],
        vec!["workspace", "title", &ws, "Nope"],
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_agents"))
            .arg("--home")
            .arg(home.path())
            .arg("--daemon-url")
            .arg("ws://127.0.0.1:9")
            .args(&args)
            .output()
            .unwrap();
        assert!(!out.status.success(), "{args:?}");
        let stderr = String::from_utf8_lossy(&out.stderr).to_string();
        assert!(
            stderr.contains("refusing secondary fallback"),
            "{args:?}: {stderr}"
        );
    }
    assert_eq!(
        std::fs::read(home.path().join("config.json")).unwrap(),
        before,
        "fail-closed config update wrote nothing"
    );
}

/// Loop 56 CLI status/routing: `status` reports the daemon
/// (flock + trusted discovery), workspace pin/unpin and label
/// mutations route through a real daemon preserving the bare
/// local JSON shapes, `daemon stop` identity-verifies and
/// stops it, and completion/aliases/examples are on the help
/// surface. Unix only for the stop signal path.
#[cfg(unix)]
#[test]
fn status_daemon_pin_labels_routed_and_daemon_stop() {
    let home = TempHome::new();
    let work = home.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    let doc = |out: &Output| -> serde_json::Value {
        serde_json::from_slice(&out.stdout).unwrap_or_else(|_| {
            panic!(
                "not one JSON doc: {} {}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            )
        })
    };
    // Local first: workspace + status with no daemon.
    let out = agents(
        home.path(),
        &["--json", "workspace", "create", work.to_str().unwrap()],
    );
    assert!(out.status.success(), "{}", doc(&out));
    let ws = doc(&out)["workspaceId"].as_str().unwrap().to_string();
    let out = agents(home.path(), &["--json", "status"]);
    assert!(out.status.success(), "{}", doc(&out));
    assert_eq!(
        doc(&out)["daemon"],
        serde_json::json!({"running": false, "listen": null}),
        "{}",
        doc(&out)
    );
    let out = agents(home.path(), &["status"]);
    assert!(
        String::from_utf8_lossy(&out.stdout).contains("daemon:    not running"),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
    // Daemon stop with no daemon: reported no-op, exit 0.
    let out = agents(home.path(), &["--json", "daemon", "stop"]);
    assert!(out.status.success(), "{}", doc(&out));
    assert_eq!(
        doc(&out),
        serde_json::json!({"stopped": false, "running": false, "pid": null, "listen": null})
    );

    // Completion + aliases + examples on the surface.
    for shell in ["bash", "zsh", "fish"] {
        let out = agents(home.path(), &["completion", shell]);
        assert!(out.status.success(), "{shell}");
        let script = String::from_utf8_lossy(&out.stdout);
        assert!(script.contains("agents"), "{shell}");
        assert!(script.contains("workspace"), "{shell}");
    }
    let out = agents(home.path(), &["completion", "tcsh"]);
    assert_eq!(out.status.code(), Some(2));
    for args in [
        vec!["--help"],
        vec!["workspace", "--help"],
        vec!["daemon", "--help"],
        vec!["workspace", "labels", "--help"],
    ] {
        let out = agents(home.path(), &args);
        assert!(out.status.success(), "{args:?}");
        assert!(
            String::from_utf8_lossy(&out.stdout).contains("Examples:"),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stdout)
        );
    }
    let out = agents(home.path(), &["--json", "list"]);
    assert!(out.status.success(), "list alias: {}", doc(&out));
    let out = agents(home.path(), &["--json", "workspace", "list"]);
    assert!(out.status.success(), "workspace list alias");

    // Real daemon: status names it, pin/labels route to it.
    let (mut daemon, url) = spawn_daemon(home.path());
    let port = url.rsplit(':').next().unwrap().to_string();
    let routed = |args: &[&str]| agents(home.path(), args);
    let out = routed(&["--json", "status"]);
    let status = doc(&out);
    assert_eq!(
        status["daemon"],
        serde_json::json!({"running": true, "listen": format!("127.0.0.1:{port}")}),
        "{status}"
    );
    let out = routed(&["status"]);
    assert!(
        String::from_utf8_lossy(&out.stdout)
            .contains(&format!("daemon:    running (127.0.0.1:{port})")),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );

    // Pin/unpin routed: bare workspace shape, pinnedAt flips.
    let out = routed(&["--json", "workspace", "pin", &ws]);
    assert!(out.status.success(), "{}", doc(&out));
    assert_eq!(doc(&out)["workspaceId"], ws, "{}", doc(&out));
    assert!(doc(&out)["pinnedAt"].is_string(), "{}", doc(&out));
    assert!(
        doc(&out).get("workspace").is_none(),
        "bare shape: {}",
        doc(&out)
    );
    // Label catalog mutations routed: bare label shape.
    let out = routed(&[
        "--json",
        "workspace",
        "labels",
        "create",
        "bug",
        "--color",
        "red",
    ]);
    assert!(out.status.success(), "{}", doc(&out));
    assert_eq!(
        doc(&out),
        serde_json::json!({"name": "bug", "color": "red"}),
        "{}",
        doc(&out)
    );
    let out = routed(&[
        "--json",
        "workspace",
        "labels",
        "update",
        "bug",
        "--new-name",
        "defect",
    ]);
    assert!(out.status.success(), "{}", doc(&out));
    assert_eq!(doc(&out)["name"], "defect", "{}", doc(&out));
    // Assignment routed: bare workspace with the label.
    let out = routed(&["--json", "workspace", "labels", "set", &ws, "defect"]);
    assert!(out.status.success(), "{}", doc(&out));
    assert_eq!(
        doc(&out)["labels"],
        serde_json::json!(["defect"]),
        "{}",
        doc(&out)
    );
    // Unknown label delete routed: exit 3, typed code.
    let out = routed(&["--json", "workspace", "labels", "delete", "nope"]);
    assert_eq!(out.status.code(), Some(3), "{}", doc(&out));
    assert_eq!(
        doc(&out)["code"],
        "workspace_label_not_found",
        "{}",
        doc(&out)
    );
    // Delete routed strips the assignment.
    let out = routed(&["--json", "workspace", "labels", "delete", "defect"]);
    assert!(out.status.success(), "{}", doc(&out));
    assert_eq!(doc(&out)["name"], "defect", "{}", doc(&out));
    let out = routed(&["--json", "workspace", "unpin", &ws]);
    assert!(out.status.success(), "{}", doc(&out));
    assert_eq!(
        doc(&out)["pinnedAt"],
        serde_json::Value::Null,
        "{}",
        doc(&out)
    );

    // Identity-verified stop: process exits, status flips.
    let out = routed(&["--json", "daemon", "stop"]);
    assert!(out.status.success(), "{}", doc(&out));
    assert_eq!(doc(&out)["stopped"], true, "{}", doc(&out));
    assert_eq!(doc(&out)["running"], false, "{}", doc(&out));
    assert_eq!(
        doc(&out)["listen"],
        format!("127.0.0.1:{port}"),
        "{}",
        doc(&out)
    );
    let exited = daemon.wait().unwrap();
    assert!(exited.success(), "daemon exit: {exited}");
    let out = agents(home.path(), &["--json", "status"]);
    assert_eq!(
        doc(&out)["daemon"],
        serde_json::json!({"running": false, "listen": null}),
        "{}",
        doc(&out)
    );
    // The routed mutations persisted.
    let out = agents(home.path(), &["--json", "workspace", "ls"]);
    assert!(out.status.success());
    assert_eq!(
        doc(&out)[0]["pinnedAt"],
        serde_json::Value::Null,
        "{}",
        doc(&out)
    );
}
