//! Workspace script runner: one implementation shared by the
//! daemon `workspace.script.run` RPC, the CLI
//! `workspace run-script` command, and the MCP `run_script`
//! tool (local and `serverId`-routed alike).
//!
//! The script name must exist in the workspace's
//! `package.json` (validated before any execution); the
//! command itself comes from the workspace's own manifest
//! and runs via `sh -c`, matching npm semantics. This is
//! arbitrary code execution in the workspace directory, so
//! surfaces gate it on `workspace.write` (daemon RPC) /
//! local trust (MCP, CLI) — never a read grant.

use crate::error::{AgentsError, Result};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Wall-clock bound for one script run, every surface.
pub const WORKSPACE_SCRIPT_TIMEOUT: Duration = Duration::from_secs(120);
/// Stored stdout/stderr cap per stream (bytes, before the
/// truncation marker); excess is drained and discarded by
/// the bounded runner so a chatty script cannot deadlock on
/// a full pipe or exhaust memory.
pub const WORKSPACE_SCRIPT_OUTPUT_CAP: usize = 65536;

/// One settled script run. Field names are the wire shape
/// (`workspace.script.run` RPC payload minus `workspaceId`,
/// MCP `run_script` result, CLI `--json` minus
/// `workspaceId`). A non-zero exit is a settled result
/// (`success: false`), not an error: only admission
/// failures (no manifest, unknown script, spawn failure,
/// timeout, cancellation) are errors.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceScriptResult {
    pub script: String,
    pub command: String,
    pub exit_code: Option<i32>,
    pub success: bool,
    pub stdout: String,
    pub stderr: String,
}

/// Run a named `package.json` script in `cwd` under
/// [`WORKSPACE_SCRIPT_TIMEOUT`].
pub fn run_workspace_script(cwd: &str, script: &str) -> Result<WorkspaceScriptResult> {
    run_workspace_script_timeout(cwd, script, WORKSPACE_SCRIPT_TIMEOUT, None)
}

/// [`run_workspace_script`] with an explicit timeout and an
/// optional cancellation token: cancelling kills the
/// script's whole process group (the async core method
/// wires this to future drop, so daemon eviction/abort
/// stops a running script instead of leaving arbitrary
/// code running under revoked authority).
pub fn run_workspace_script_timeout(
    cwd: &str,
    script: &str,
    timeout: Duration,
    cancel: Option<crate::subprocess::CancelToken>,
) -> Result<WorkspaceScriptResult> {
    let manifest_path = Path::new(cwd).join("package.json");
    let text =
        crate::read_to_string_capped(&manifest_path, crate::MAX_MANIFEST_BYTES).map_err(|e| {
            AgentsError::InvalidConfig(format!("no readable package.json in '{cwd}': {e}"))
        })?;
    let manifest: serde_json::Value = serde_json::from_str(&text)
        .map_err(|e| AgentsError::InvalidConfig(format!("package.json is not valid JSON: {e}")))?;
    let command = manifest["scripts"][script]
        .as_str()
        .ok_or_else(|| AgentsError::InvalidConfig(format!("no script '{script}' in package.json")))?
        .to_string();
    // Shared bounded runner: stdin null (a script reading it
    // would consume JSON-RPC frames on the MCP surface),
    // secret env stripped, own process group killed on
    // timeout/cancel, pipes drained with caps and a drain
    // deadline so a detached grandchild holding a pipe
    // cannot stretch the call past the timeout.
    let mut cmd =
        crate::subprocess::BoundedCommand::new("sh", &["-c".to_string(), command.clone()]);
    cmd.cwd = Some(PathBuf::from(cwd));
    cmd.timeout = timeout;
    cmd.stdout_cap = WORKSPACE_SCRIPT_OUTPUT_CAP;
    cmd.stderr_cap = WORKSPACE_SCRIPT_OUTPUT_CAP;
    cmd.cancel = cancel;
    let output = crate::subprocess::run_bounded(cmd).map_err(|e| match e {
        crate::subprocess::BoundedError::Timeout(_) => AgentsError::Timeout {
            operation: format!("script '{script}'"),
            waited_ms: timeout.as_millis() as u64,
        },
        crate::subprocess::BoundedError::Spawn(e) => {
            AgentsError::Other(format!("spawn script: {e}"))
        }
        crate::subprocess::BoundedError::Overloaded(message) => {
            AgentsError::Other(format!("script '{script}': {message}"))
        }
        crate::subprocess::BoundedError::Cancelled => {
            AgentsError::Other(format!("script '{script}' cancelled"))
        }
        crate::subprocess::BoundedError::Io(e) => AgentsError::Other(format!("wait script: {e}")),
    })?;
    let cap = |bytes: &[u8]| {
        let text = String::from_utf8_lossy(bytes);
        if text.len() >= WORKSPACE_SCRIPT_OUTPUT_CAP {
            // Cut on a char boundary: the cap byte can sit
            // inside a multi-byte character.
            let mut end = WORKSPACE_SCRIPT_OUTPUT_CAP;
            while !text.is_char_boundary(end) {
                end -= 1;
            }
            format!("{}…[truncated]", &text[..end])
        } else {
            text.into_owned()
        }
    };
    Ok(WorkspaceScriptResult {
        script: script.to_string(),
        command,
        exit_code: output.status.code(),
        success: output.status.success(),
        stdout: cap(&output.stdout),
        stderr: cap(&output.stderr),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_script_success_unknown_and_nonzero() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("package.json"),
            r#"{"scripts":{"hello":"echo hello-from-script","fail":"echo oops >&2; exit 3"}}"#,
        )
        .unwrap();
        let cwd = dir.path().to_string_lossy().into_owned();
        let result = run_workspace_script(&cwd, "hello").unwrap();
        assert!(result.success);
        assert_eq!(result.exit_code, Some(0));
        assert!(result.stdout.contains("hello-from-script"));
        // Unknown script (including an injection-shaped name)
        // refuses before anything executes.
        let err = run_workspace_script(&cwd, "nope; rm -rf /").unwrap_err();
        assert_eq!(err.wire_code(), "invalid_request");
        // Non-zero exit is a settled result, not an error.
        let result = run_workspace_script(&cwd, "fail").unwrap();
        assert!(!result.success);
        assert_eq!(result.exit_code, Some(3));
        assert!(result.stderr.contains("oops"));
        // Wire shape is the MCP/RPC key set.
        let wire = serde_json::to_value(&result).unwrap();
        let mut keys: Vec<&str> = wire
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            ["command", "exitCode", "script", "stderr", "stdout", "success"]
        );
    }

    #[test]
    fn run_script_missing_or_invalid_manifest_refuses() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path().to_string_lossy().into_owned();
        let err = run_workspace_script(&cwd, "hello").unwrap_err();
        assert_eq!(err.wire_code(), "invalid_request");
        assert!(
            err.to_string().contains("no readable package.json"),
            "{err}"
        );
        std::fs::write(dir.path().join("package.json"), "{not json").unwrap();
        let err = run_workspace_script(&cwd, "hello").unwrap_err();
        assert!(err.to_string().contains("not valid JSON"), "{err}");
    }

    #[test]
    fn run_script_drains_large_utf8_output_and_null_stdin() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("package.json"),
            r#"{"scripts":{"big":"python3 -c \"print('é'*40000)\"","read":"read x; echo read-done"}}"#,
        )
        .unwrap();
        let cwd = dir.path().to_string_lossy().into_owned();
        // 80 KiB of multi-byte output: exceeds the pipe buffer and
        // puts byte 65536 inside a character.
        let result = run_workspace_script(&cwd, "big").unwrap();
        assert!(result.success);
        assert!(result.stdout.ends_with("…[truncated]"), "capped output");
        assert!(result.stdout.len() <= WORKSPACE_SCRIPT_OUTPUT_CAP + "…[truncated]".len());
        // stdin is null, so `read` returns immediately.
        let result =
            run_workspace_script_timeout(&cwd, "read", Duration::from_secs(10), None).unwrap();
        assert!(result.stdout.contains("read-done"));
    }

    #[test]
    fn run_script_detached_grandchild_returns_bounded() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("package.json"),
            r#"{"scripts":{"bg":"echo started; sleep 30 &"}}"#,
        )
        .unwrap();
        let cwd = dir.path().to_string_lossy().into_owned();
        let started = std::time::Instant::now();
        let result =
            run_workspace_script_timeout(&cwd, "bg", Duration::from_secs(10), None).unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "grandchild pipe stretched run_script: {:?}",
            started.elapsed()
        );
        assert!(result.success);
        assert!(result.stdout.contains("started"));
    }

    #[test]
    fn run_script_timeout_and_cancel_are_typed() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("package.json"),
            r#"{"scripts":{"slow":"sleep 30"}}"#,
        )
        .unwrap();
        let cwd = dir.path().to_string_lossy().into_owned();
        let err = run_workspace_script_timeout(&cwd, "slow", Duration::from_millis(200), None)
            .unwrap_err();
        assert_eq!(err.wire_code(), "timeout", "{err}");
        assert_eq!(err.cli_exit_code(), 124);
        // Pre-cancelled: nothing spawns.
        let token = crate::subprocess::CancelToken::new();
        token.cancel();
        let err = run_workspace_script_timeout(&cwd, "slow", Duration::from_secs(10), Some(token))
            .unwrap_err();
        assert!(err.to_string().contains("cancelled"), "{err}");
    }
}
