//! Forge CLI trust gate: invalid repo/host/number is rejected
//! before any forge CLI spawns (fake `gh` marker must not appear).

use std::process::Command;

#[test]
fn forge_cli_rejects_invalid_inputs_before_spawn() {
    let base = std::env::temp_dir().join(format!("agents-cli-forge-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    let bin = base.join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    let marker = base.join("gh-called");
    let fake = bin.join("gh");
    std::fs::write(&fake, format!("#!/bin/sh\ntouch {}\n", marker.display())).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let path = format!(
        "{}:{}",
        bin.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    for args in [
        vec![
            "forge", "github", "pr", "view", "--repo", "--evil", "--number", "1",
        ],
        vec![
            "forge", "github", "pr", "view", "--repo", "o/r", "--number", "0",
        ],
        vec![
            "forge",
            "github",
            "pr",
            "view",
            "--repo",
            "o/r",
            "--number",
            "1",
            "--host",
            "evil.example.com",
        ],
        vec!["forge", "gitlab", "pr", "poll", "--targets", "o/r#1"],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_agents"))
            .arg("--home")
            .arg(base.join("home"))
            .args(&args)
            .env("PATH", &path)
            .output()
            .unwrap();
        assert!(!output.status.success(), "{args:?} unexpectedly succeeded");
    }
    assert!(!marker.exists(), "forge CLI spawned despite trust gate");
    let _ = std::fs::remove_dir_all(&base);
}

/// Non-checkout forge operations run in a neutral directory
/// (`std::env::temp_dir`), never the CLI/daemon process cwd: the
/// fake `gh` records its working directory, and it must be the
/// temp dir (pinned via TMPDIR) — not the directory the CLI was
/// launched from, whose checkout could otherwise influence an
/// operation addressed at an explicit `--repo`.
#[test]
fn forge_cli_runs_in_neutral_cwd() {
    let base = std::env::temp_dir().join(format!("agents-cli-forge-cwd-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    let bin = base.join("bin");
    let work = base.join("work");
    let neutral = base.join("neutral");
    for dir in [&bin, &work, &neutral] {
        std::fs::create_dir_all(dir).unwrap();
    }
    let pwd_file = base.join("gh-pwd");
    let fake = bin.join("gh");
    std::fs::write(
        &fake,
        format!(
            "#!/bin/sh\npwd > {}\nif [ \"$2\" = \"checks\" ]; then echo '[]'; else echo '{{\"number\":1,\"title\":\"t\",\"state\":\"OPEN\",\"url\":\"https://example.invalid/1\",\"headRefName\":\"h\",\"baseRefName\":\"main\"}}'; fi\n",
            pwd_file.display()
        ),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let path = format!(
        "{}:{}",
        bin.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let output = Command::new(env!("CARGO_BIN_EXE_agents"))
        .arg("--home")
        .arg(base.join("home"))
        .args([
            "forge", "github", "pr", "view", "--repo", "o/r", "--number", "1",
        ])
        .current_dir(&work)
        .env("PATH", &path)
        .env("TMPDIR", &neutral)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "forge pr view failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let recorded = std::fs::read_to_string(&pwd_file).unwrap();
    let recorded = std::path::Path::new(recorded.trim())
        .canonicalize()
        .unwrap();
    assert_eq!(recorded, neutral.canonicalize().unwrap());
    assert_ne!(recorded, work.canonicalize().unwrap());
    let _ = std::fs::remove_dir_all(&base);
}

/// `forge github pr view`: a failed checks read is not a
/// silent empty list — the PR returns with `checks: []` and
/// `checksError: "<msg>"`; a successful read (even no checks)
/// is `checksError: null`. Same payload as the daemon
/// `forge.github.pull_request` RPC (shared core helper).
#[test]
fn forge_pr_view_checks_error_string_or_null() {
    for (checks_script, expect_error) in [
        ("echo '[]'", false),
        ("echo 'checks boom' >&2; exit 1", true),
    ] {
        let base = std::env::temp_dir().join(format!(
            "agents-cli-forge-checks-{}-{expect_error}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&base);
        let bin = base.join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        let fake = bin.join("gh");
        std::fs::write(
            &fake,
            format!(
                "#!/bin/sh\nif [ \"$2\" = \"checks\" ]; then {checks_script}; else echo '{{\"number\":1,\"title\":\"t\",\"state\":\"OPEN\",\"url\":\"https://example.invalid/1\",\"headRefName\":\"h\",\"baseRefName\":\"main\"}}'; fi\n"
            ),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let path = format!(
            "{}:{}",
            bin.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let output = Command::new(env!("CARGO_BIN_EXE_agents"))
            .arg("--home")
            .arg(base.join("home"))
            .args([
                "forge", "github", "pr", "view", "--repo", "o/r", "--number", "1",
            ])
            .env("PATH", &path)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "checks_error={expect_error}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(doc["checks"], serde_json::json!([]), "{doc}");
        if expect_error {
            assert!(
                doc["checksError"].as_str().unwrap().contains("checks boom"),
                "{doc}"
            );
        } else {
            assert_eq!(doc["checksError"], serde_json::Value::Null, "{doc}");
        }
        let _ = std::fs::remove_dir_all(&base);
    }
}

/// A local forge failure carries the routed code under
/// `--json`: `forge_error` at exit 1, not the generic
/// `error` the local path used to flatten to. The trust
/// gate still exits 2 with `invalid_config`.
#[test]
fn forge_cli_local_failure_json_code_is_forge_error() {
    let base =
        std::env::temp_dir().join(format!("agents-cli-forge-json-code-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    let bin = base.join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    let fake = bin.join("gh");
    std::fs::write(&fake, "#!/bin/sh\necho 'gh boom' >&2\nexit 1\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let path = format!(
        "{}:{}",
        bin.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_agents"))
            .arg("--home")
            .arg(base.join("home"))
            .args(args)
            .env("PATH", &path)
            .output()
            .unwrap()
    };

    let output = run(&[
        "--json", "forge", "github", "pr", "view", "--repo", "o/r", "--number", "1",
    ]);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(doc["code"], "forge_error", "{doc}");
    assert!(
        doc["error"].as_str().unwrap().starts_with("forge_error: "),
        "{doc}"
    );

    // Gate refusal keeps its typed code/exit.
    let output = run(&[
        "--json",
        "forge",
        "github",
        "pr",
        "view",
        "--repo=--evil",
        "--number",
        "1",
    ]);
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(doc["code"], "invalid_config", "{doc}");

    let _ = std::fs::remove_dir_all(&base);
}

/// Loop-51: poll targets empty after parsing (`",,,"`) and
/// over the one 50-target cap refuse as `invalid_config`
/// exit 2 before any forge CLI spawns — the RPC's
/// `invalid_request`, never an empty success or `forge_error`.
#[test]
fn forge_poll_empty_and_over_cap_targets_refuse_invalid_config() {
    let base =
        std::env::temp_dir().join(format!("agents-cli-forge-poll-cap-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    let bin = base.join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    let marker = base.join("gh-called");
    let fake = bin.join("gh");
    std::fs::write(&fake, format!("#!/bin/sh\ntouch {}\n", marker.display())).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let path = format!(
        "{}:{}",
        bin.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let over_cap = (1..=51)
        .map(|n| format!("o/r#{n}"))
        .collect::<Vec<_>>()
        .join(",");
    // 51 duplicates of one target also exceed the raw cap.
    let dup_over_cap = vec!["o/r#1"; 51].join(",");
    for targets in [",,,", "", "  ", over_cap.as_str(), dup_over_cap.as_str()] {
        let output = Command::new(env!("CARGO_BIN_EXE_agents"))
            .arg("--home")
            .arg(base.join("home"))
            .args([
                "--json",
                "forge",
                "github",
                "pr",
                "poll",
                "--targets",
                targets,
            ])
            .env("PATH", &path)
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(2),
            "targets={targets:?}: {} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(doc["code"], "invalid_config", "targets={targets:?}: {doc}");
    }
    assert!(!marker.exists(), "forge CLI spawned despite poll gate");
    let _ = std::fs::remove_dir_all(&base);
}
