//! Native git worktree creation through the CLI: branch-off
//! cuts a core-owned checkout with recovery facts persisted;
//! checkout of a checked-out branch fails with the wire code.

use std::process::Command;

fn git(cwd: &std::path::Path, args: &[&str]) {
    let out = Command::new("git")
        .args(args)
        .current_dir(cwd)
        .env("GIT_AUTHOR_NAME", "t")
        .env("GIT_AUTHOR_EMAIL", "t@t")
        .env("GIT_COMMITTER_NAME", "t")
        .env("GIT_COMMITTER_EMAIL", "t@t")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn native_worktree_branch_off_and_checkout_conflict() {
    let base = std::env::temp_dir().join(format!("agents-cli-worktree-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    let repo = base.join("repo");
    let home = base.join("home");
    std::fs::create_dir_all(&repo).unwrap();
    git(&repo, &["init", "-b", "main"]);
    std::fs::write(repo.join("f.txt"), "hi\n").unwrap();
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-m", "init"]);

    let out = Command::new(env!("CARGO_BIN_EXE_agents"))
        .arg("--home")
        .arg(&home)
        .arg("--json")
        .args([
            "workspace",
            "create",
            repo.to_str().unwrap(),
            "--kind",
            "worktree",
            "--slug",
            "feat-x",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let ws: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(ws["branch"], "feat-x");
    assert_eq!(ws["isAgentsOwnedWorktree"], true);
    let cwd = ws["cwd"].as_str().unwrap();
    assert!(std::path::Path::new(cwd).join("f.txt").exists());
    assert_eq!(ws["worktreeRoot"], cwd);
    assert!(ws["mainRepoRoot"].as_str().unwrap().ends_with("repo"));

    // main is checked out in the main repo: checkout must refuse.
    let out = Command::new(env!("CARGO_BIN_EXE_agents"))
        .arg("--home")
        .arg(&home)
        .arg("--json")
        .args([
            "workspace",
            "create",
            repo.to_str().unwrap(),
            "--kind",
            "worktree",
            "--slug",
            "feat-y",
            "--action",
            "checkout",
            "--ref-name",
            "main",
        ])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stdout).contains("branch_already_checked_out"));
    // Typed code in the `code` field (not only message text),
    // conflict exit 1.
    assert_eq!(out.status.code(), Some(1));
    let err: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(err["code"], "branch_already_checked_out");

    // Unknown checkout branch: typed not-found code, exit 3.
    let out = Command::new(env!("CARGO_BIN_EXE_agents"))
        .arg("--home")
        .arg(&home)
        .arg("--json")
        .args([
            "workspace",
            "create",
            repo.to_str().unwrap(),
            "--kind",
            "worktree",
            "--slug",
            "feat-z",
            "--action",
            "checkout",
            "--ref-name",
            "no-such-branch",
        ])
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(3),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
    let err: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(err["code"], "unknown_branch");

    // `checkout-branch` is the RPC/MCP alias of `checkout`:
    // an existing, unchecked-out branch checks out under it.
    git(&repo, &["branch", "feat-existing"]);
    let out = Command::new(env!("CARGO_BIN_EXE_agents"))
        .arg("--home")
        .arg(&home)
        .arg("--json")
        .args([
            "workspace",
            "create",
            repo.to_str().unwrap(),
            "--kind",
            "worktree",
            "--slug",
            "feat-existing-ws",
            "--action",
            "checkout-branch",
            "--ref-name",
            "feat-existing",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{} {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let alias_ws: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(alias_ws["branch"], "feat-existing", "{alias_ws}");

    // Invalid slug creates nothing.
    let out = Command::new(env!("CARGO_BIN_EXE_agents"))
        .arg("--home")
        .arg(&home)
        .args([
            "workspace",
            "create",
            repo.to_str().unwrap(),
            "--kind",
            "worktree",
            "--slug",
            "../evil",
        ])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(!base.join("evil").exists());

    // Dirty owned worktree refuses archive; clean archives and
    // removes the checkout; restore recreates it.
    let ws_id = ws["workspaceId"].as_str().unwrap().to_string();
    std::fs::write(std::path::Path::new(cwd).join("dirty.txt"), "x").unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_agents"))
        .arg("--home")
        .arg(&home)
        .args(["workspace", "archive", &ws_id])
        .output()
        .unwrap();
    assert!(!out.status.success(), "dirty archive must refuse");
    std::fs::remove_file(std::path::Path::new(cwd).join("dirty.txt")).unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_agents"))
        .arg("--home")
        .arg(&home)
        .arg("--json")
        .args(["workspace", "archive", &ws_id])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        !std::path::Path::new(cwd).exists(),
        "owned worktree removed"
    );
    let out = Command::new(env!("CARGO_BIN_EXE_agents"))
        .arg("--home")
        .arg(&home)
        .args(["workspace", "inspect", &ws_id])
        .output()
        .unwrap();
    let state: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(state["state"], "archived");
    assert_eq!(state["worktree"], "missing-recreatable");
    let out = Command::new(env!("CARGO_BIN_EXE_agents"))
        .arg("--home")
        .arg(&home)
        .arg("--json")
        .args(["workspace", "restore", &ws_id])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        std::path::Path::new(cwd).join("f.txt").exists(),
        "worktree recreated"
    );

    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn workspace_create_idempotency_key_local_retry_and_conflict() {
    let base = std::env::temp_dir().join(format!("agents-cli-idem-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    let repo = base.join("repo");
    let home = base.join("home");
    std::fs::create_dir_all(&repo).unwrap();
    git(&repo, &["init", "-b", "main"]);
    std::fs::write(repo.join("f.txt"), "hi\n").unwrap();
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-m", "init"]);

    let create = |slug: &str| {
        Command::new(env!("CARGO_BIN_EXE_agents"))
            .arg("--home")
            .arg(&home)
            .arg("--json")
            .args([
                "workspace",
                "create",
                repo.to_str().unwrap(),
                "--kind",
                "worktree",
                "--slug",
                slug,
                "--idempotency-key",
                "cli-key-1",
            ])
            .output()
            .unwrap()
    };
    let first = create("feat-a");
    assert!(
        first.status.success(),
        "{}",
        String::from_utf8_lossy(&first.stderr)
    );
    let first_ws: serde_json::Value = serde_json::from_slice(&first.stdout).unwrap();
    // A fresh CLI process with the same key + payload returns
    // the same workspace and cuts no second worktree.
    let retry = create("feat-a");
    assert!(
        retry.status.success(),
        "{}",
        String::from_utf8_lossy(&retry.stderr)
    );
    let retry_ws: serde_json::Value = serde_json::from_slice(&retry.stdout).unwrap();
    assert_eq!(retry_ws["workspaceId"], first_ws["workspaceId"]);
    assert!(!home.join("worktrees/feat-a-2").exists());
    // Same key, different payload: conflict.
    let conflict = create("feat-b");
    assert!(!conflict.status.success());
    assert!(!home.join("worktrees/feat-b").exists());

    let _ = std::fs::remove_dir_all(&base);
}
