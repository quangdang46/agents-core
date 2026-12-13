//! `--json run` stdout must be exactly one JSON document: the
//! foreground stream echo used to print assistant text before the
//! JSON result (`stored{...}`), breaking parsers (dogfood
//! 2026-12-13).

use std::process::Command;

fn run_json(home: &std::path::Path, args: &[&str]) -> serde_json::Value {
    let output = Command::new(env!("CARGO_BIN_EXE_agents"))
        .arg("--home")
        .arg(home)
        .arg("--json")
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    // Fails if any streamed text precedes/follows the JSON.
    serde_json::from_slice(&output.stdout).unwrap_or_else(|e| {
        panic!(
            "stdout is not pure JSON ({e}): {:?}",
            String::from_utf8_lossy(&output.stdout)
        )
    })
}

#[test]
fn json_run_stdout_is_pure_json_across_resume() {
    let home = std::env::temp_dir().join(format!("agents-cli-json-run-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&home);

    let first = run_json(&home, &["run", "stored-a", "--provider", "mock"]);
    assert_eq!(first["finalText"], "Mock reply to: stored-a");
    let agent_id = first["agentId"].as_str().unwrap().to_string();

    // Second process resumes the same agent; stdout stays pure JSON.
    let second = run_json(&home, &["run", "alpha", "--agent-id", &agent_id]);
    assert_eq!(second["agentId"], agent_id);
    assert_eq!(second["finalText"], "Mock reply to: alpha");

    let _ = std::fs::remove_dir_all(&home);
}
