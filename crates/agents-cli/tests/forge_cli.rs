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
