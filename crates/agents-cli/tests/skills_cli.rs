//! `agents skills` CLI parity with the daemon `agent.skills.*`
//! RPCs: status, select (confirm gate on removals), uninstall.

use std::process::Command;

fn run(
    home: &std::path::Path,
    user: &std::path::Path,
    source: &std::path::Path,
    args: &[&str],
) -> (bool, serde_json::Value) {
    let (code, value) = run_code(home, user, source, args);
    (code == Some(0), value)
}

fn run_code(
    home: &std::path::Path,
    user: &std::path::Path,
    source: &std::path::Path,
    args: &[&str],
) -> (Option<i32>, serde_json::Value) {
    let output = Command::new(env!("CARGO_BIN_EXE_agents"))
        .arg("--home")
        .arg(home)
        .arg("--json")
        .args(args)
        .env("HOME", user)
        .env("AGENTS_SKILLS_SOURCE", source)
        .output()
        .unwrap();
    // One JSON document, nothing on stderr, every path.
    assert!(
        output.stderr.is_empty(),
        "{args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let value = serde_json::from_slice(&output.stdout).unwrap_or(serde_json::Value::Null);
    (output.status.code(), value)
}

#[test]
fn skills_cli_status_select_confirm_and_uninstall() {
    let base = std::env::temp_dir().join(format!("agents-cli-skills-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    let (home, user, source) = (base.join("home"), base.join("user"), base.join("source"));
    for name in ["alpha", "beta"] {
        let dir = source.join(name);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("SKILL.md"), format!("# {name}\n")).unwrap();
    }
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(&user).unwrap();

    let (ok, status) = run(&home, &user, &source, &["skills", "status"]);
    assert!(ok);
    assert_eq!(status["available"], serde_json::json!(["alpha", "beta"]));

    let (ok, saved) = run(&home, &user, &source, &["skills", "select", "--all"]);
    assert!(ok, "{saved}");
    assert_eq!(saved["installed"], serde_json::json!(["alpha", "beta"]));
    assert!(user.join(".agents/skills/beta/SKILL.md").exists());

    // Narrowing removes beta: without --confirm nothing changes
    // and the exit is exactly 1 (docs/cli.md matrix: the printed
    // snapshot is the one document, no second error document).
    let (code, plan) = run_code(
        &home,
        &user,
        &source,
        &["skills", "select", "--custom", "alpha"],
    );
    assert_eq!(code, Some(1), "{plan}");
    assert_eq!(plan["requiresConfirmation"], true);
    assert!(user.join(".agents/skills/beta/SKILL.md").exists());
    let (ok, saved) = run(
        &home,
        &user,
        &source,
        &["skills", "select", "--custom", "alpha", "--confirm"],
    );
    assert!(ok, "{saved}");
    assert_eq!(saved["installed"], serde_json::json!(["alpha"]));
    assert!(!user.join(".agents/skills/beta").exists());

    // `reconcile` without --confirm against the stored custom
    // selection, with beta put back on disk, is the same
    // exit-1 plan (nothing removed); --confirm converges.
    let beta_dir = user.join(".agents/skills/beta");
    std::fs::create_dir_all(&beta_dir).unwrap();
    std::fs::write(beta_dir.join("SKILL.md"), "# beta\n").unwrap();
    let (code, plan) = run_code(&home, &user, &source, &["skills", "reconcile"]);
    assert_eq!(code, Some(1), "{plan}");
    assert_eq!(plan["requiresConfirmation"], true, "{plan}");
    assert!(beta_dir.join("SKILL.md").exists());
    let (code, saved) = run_code(&home, &user, &source, &["skills", "reconcile", "--confirm"]);
    assert_eq!(code, Some(0), "{saved}");
    assert!(!beta_dir.exists());

    let (ok, _) = run(&home, &user, &source, &["skills", "uninstall"]);
    assert!(ok);
    assert!(!user.join(".agents/skills/alpha").exists());

    let _ = std::fs::remove_dir_all(&base);
}
