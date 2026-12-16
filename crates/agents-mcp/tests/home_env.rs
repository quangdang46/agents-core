//! Env home parity with CLI/daemon: blank `AGENTS_CORE_HOME`
//! with no legacy home and tilde spellings are exit 2 naming
//! the variable (no literal `~` home); blank primary with a
//! usable legacy `PASEO_HOME` resolves to the legacy home.

use std::io::Write;
use std::process::{Command, Output, Stdio};

fn run_mcp(primary: &str, legacy: Option<&std::path::Path>) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_agents-mcp"));
    cmd.env("AGENTS_CORE_HOME", primary)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    match legacy {
        Some(path) => {
            cmd.env("PASEO_HOME", path);
        }
        None => {
            cmd.env_remove("PASEO_HOME");
        }
    }
    let mut child = cmd.spawn().expect("spawn agents-mcp");
    // EOF on stdin: a successfully started server exits 0.
    child.stdin.take().unwrap().write_all(b"").unwrap();
    child.wait_with_output().expect("wait agents-mcp")
}

#[test]
fn env_home_parity_blank_legacy_and_tilde() {
    for (primary, needle) in [
        ("", "AGENTS_CORE_HOME"),
        ("   ", "AGENTS_CORE_HOME"),
        ("~/agents", "AGENTS_CORE_HOME"),
    ] {
        let out = run_mcp(primary, None);
        assert_eq!(out.status.code(), Some(2), "{primary:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains(needle),
            "{primary:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    // Tilde legacy is an error naming PASEO_HOME.
    let out = run_mcp("", Some(std::path::Path::new("~/agents")));
    assert_eq!(out.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("PASEO_HOME"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    // Blank primary + usable legacy home: serves (EOF exit 0)
    // against the legacy home.
    let legacy = std::env::temp_dir().join(format!("agents-mcp-home-env-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&legacy);
    std::fs::create_dir_all(&legacy).unwrap();
    let out = run_mcp("", Some(&legacy));
    assert!(
        out.status.success(),
        "legacy home: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let _ = std::fs::remove_dir_all(&legacy);
}
