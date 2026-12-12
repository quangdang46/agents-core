//! Bounded synchronous subprocess runner shared by forge CLIs,
//! workspace git, and plugin git installs.
//!
//! Every child gets: stdin null (explicit, not `Command::output`'s
//! implicit close), stdout/stderr drained concurrently with stored
//! caps (excess discarded so a chatty child cannot deadlock on a
//! full pipe or exhaust memory), a wall-clock timeout that kills
//! the whole process group on Unix (checkout/clone grandchildren
//! included), and daemon secret env stripped (the child's own CLI
//! token may be kept explicitly, e.g. `GH_TOKEN` for `gh`).

use std::io::Read;
use std::path::PathBuf;
use std::process::{Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

pub struct BoundedCommand {
    pub program: String,
    pub args: Vec<String>,
    pub cwd: Option<PathBuf>,
    pub timeout: Duration,
    pub stdout_cap: usize,
    pub stderr_cap: usize,
    /// Secret env keys to keep (the child's own auth), e.g.
    /// `GH_TOKEN` when running `gh`. Everything else in
    /// [`crate::SECRET_ENV_KEYS`] is removed.
    pub keep_secret_keys: &'static [&'static str],
    pub env_set: Vec<(String, String)>,
}

impl BoundedCommand {
    pub fn new(program: &str, args: &[String]) -> Self {
        BoundedCommand {
            program: program.to_string(),
            args: args.to_vec(),
            cwd: None,
            timeout: Duration::from_secs(60),
            stdout_cap: 8 * 1024 * 1024,
            stderr_cap: 64 * 1024,
            keep_secret_keys: &[],
            env_set: Vec::new(),
        }
    }
}

pub struct BoundedOutput {
    pub status: ExitStatus,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub stdout_truncated: bool,
    pub stderr_truncated: bool,
}

#[derive(Debug)]
pub enum BoundedError {
    Spawn(std::io::Error),
    Timeout(Duration),
    Io(std::io::Error),
}

impl std::fmt::Display for BoundedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BoundedError::Spawn(e) => write!(f, "spawn: {e}"),
            BoundedError::Timeout(d) => write!(f, "timed out after {}s", d.as_secs()),
            BoundedError::Io(e) => write!(f, "{e}"),
        }
    }
}

fn drain<R: Read + Send + 'static>(
    mut reader: R,
    cap: usize,
) -> std::thread::JoinHandle<(Vec<u8>, bool)> {
    std::thread::spawn(move || {
        let mut stored = Vec::new();
        let mut truncated = false;
        let mut buf = [0u8; 8192];
        loop {
            match reader.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    let room = cap.saturating_sub(stored.len());
                    if room >= n {
                        stored.extend_from_slice(&buf[..n]);
                    } else {
                        stored.extend_from_slice(&buf[..room]);
                        truncated = true;
                    }
                }
                Err(_) => break,
            }
        }
        (stored, truncated)
    })
}

pub fn run_bounded(cmd: BoundedCommand) -> Result<BoundedOutput, BoundedError> {
    let mut command = Command::new(&cmd.program);
    command
        .args(&cmd.args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(cwd) = &cmd.cwd {
        command.current_dir(cwd);
    }
    for key in crate::SECRET_ENV_KEYS {
        if !cmd.keep_secret_keys.contains(key) {
            command.env_remove(key);
        }
    }
    for (key, value) in &cmd.env_set {
        command.env(key, value);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.process_group(0);
    }
    let mut child = command.spawn().map_err(BoundedError::Spawn)?;
    let stdout_thread = child.stdout.take().map(|r| drain(r, cmd.stdout_cap));
    let stderr_thread = child.stderr.take().map(|r| drain(r, cmd.stderr_cap));
    let deadline = Instant::now() + cmd.timeout;
    let status = loop {
        match child.try_wait().map_err(BoundedError::Io)? {
            Some(status) => break status,
            None => {
                if Instant::now() >= deadline {
                    #[cfg(unix)]
                    unsafe {
                        libc::kill(-(child.id() as i32), libc::SIGKILL);
                    }
                    #[cfg(not(unix))]
                    let _ = child.kill();
                    let _ = child.wait();
                    if let Some(t) = stdout_thread {
                        let _ = t.join();
                    }
                    if let Some(t) = stderr_thread {
                        let _ = t.join();
                    }
                    return Err(BoundedError::Timeout(cmd.timeout));
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    };
    let (stdout, stdout_truncated) = stdout_thread
        .and_then(|t| t.join().ok())
        .unwrap_or_default();
    let (stderr, stderr_truncated) = stderr_thread
        .and_then(|t| t.join().ok())
        .unwrap_or_default();
    Ok(BoundedOutput {
        status,
        stdout,
        stderr,
        stdout_truncated,
        stderr_truncated,
    })
}

/// Forge CLI helper: run, require success, return stdout text.
/// Truncated stdout is an error (never parse partial JSON).
pub fn run_cli_text(
    program: &str,
    args: &[String],
    cwd: Option<PathBuf>,
    timeout: Duration,
    keep_secret_keys: &'static [&'static str],
) -> crate::Result<String> {
    let mut cmd = BoundedCommand::new(program, args);
    cmd.cwd = cwd;
    cmd.timeout = timeout;
    cmd.keep_secret_keys = keep_secret_keys;
    let output = run_bounded(cmd).map_err(|e| match e {
        BoundedError::Spawn(io) => crate::AgentsError::Io(std::io::Error::new(
            io.kind(),
            format!("spawn {program}: {io}"),
        )),
        other => crate::AgentsError::Io(std::io::Error::new(
            std::io::ErrorKind::Other,
            format!(
                "{program} {} failed: {other}",
                args.first().map(String::as_str).unwrap_or("")
            ),
        )),
    })?;
    if output.stdout_truncated {
        return Err(crate::AgentsError::Io(std::io::Error::new(
            std::io::ErrorKind::Other,
            format!(
                "{program} {} failed: stdout exceeded {} bytes",
                args.first().map(String::as_str).unwrap_or(""),
                8 * 1024 * 1024
            ),
        )));
    }
    if output.status.success() {
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    } else {
        Err(crate::AgentsError::Io(std::io::Error::new(
            std::io::ErrorKind::Other,
            format!(
                "{program} {} failed: {}",
                args.first().map(String::as_str).unwrap_or(""),
                String::from_utf8_lossy(&output.stderr).trim()
            ),
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sh(script: &str) -> BoundedCommand {
        BoundedCommand::new("sh", &["-c".to_string(), script.to_string()])
    }

    #[test]
    fn timeout_kills_process_group() {
        let dir = std::env::temp_dir().join(format!("bounded-test-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let marker = dir.join("marker");
        let _ = std::fs::remove_file(&marker);
        let mut cmd = sh(&format!("(sleep 1; touch {}) & sleep 30", marker.display()));
        cmd.timeout = Duration::from_millis(200);
        assert!(matches!(run_bounded(cmd), Err(BoundedError::Timeout(_))));
        std::thread::sleep(Duration::from_millis(1500));
        assert!(!marker.exists(), "grandchild survived group kill");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn output_cap_drains_without_deadlock() {
        let mut cmd = sh("head -c 100000 /dev/zero | tr '\\0' x; echo done >&2");
        cmd.stdout_cap = 1024;
        let out = run_bounded(cmd).unwrap();
        assert!(out.status.success());
        assert_eq!(out.stdout.len(), 1024);
        assert!(out.stdout_truncated);
        assert!(String::from_utf8_lossy(&out.stderr).contains("done"));
    }

    #[test]
    fn secret_env_stripped_unless_kept() {
        std::env::set_var("PASEO_PASSWORD", "should-not-leak");
        let out = run_bounded(sh("printenv PASEO_PASSWORD || echo absent")).unwrap();
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "absent");
        std::env::remove_var("PASEO_PASSWORD");
    }
}
