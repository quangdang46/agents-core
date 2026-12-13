//! `agents skills` CLI parity with the daemon `agent.skills.*`
//! RPCs: status, select (confirm gate on removals), uninstall.

use std::process::Command;

fn run(
    home: &std::path::Path,
    user: &std::path::Path,
    source: &std::path::Path,
    args: &[&str],
) -> (bool, serde_json::Value) {
    let output = Command::new(env!("CARGO_BIN_EXE_agents"))
        .arg("--home")
        .arg(home)
        .arg("--json")
        .args(args)
        .env("HOME", user)
        .env("AGENTS_SKILLS_SOURCE", source)
        .output()
        .unwrap();
    let value = serde_json::from_slice(&output.stdout).unwrap_or(serde_json::Value::Null);
    (output.status.success(), value)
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

    // Narrowing removes beta: without --confirm nothing changes.
    let (ok, plan) = run(
        &home,
        &user,
        &source,
        &["skills", "select", "--custom", "alpha"],
    );
    assert!(!ok);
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

    let (ok, _) = run(&home, &user, &source, &["skills", "uninstall"]);
    assert!(ok);
    assert!(!user.join(".agents/skills/alpha").exists());

    let _ = std::fs::remove_dir_all(&base);
}
