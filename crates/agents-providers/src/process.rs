//! Process plumbing shared by CLI-based providers.
//!
//! Port of the spawn helpers in `packages/process` and the provider
//! launch-config logic in
//! `packages/server/src/server/agent/provider-launch-config.ts`:
//! resolve the provider binary, build the launch command/environment,
//! and stream a child process's stdout as lines.

use agents_core::AgentsError;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use tokio::process::Command;

/// Find a binary on `PATH` (no shell involved).
pub fn find_binary(name: &str) -> Option<PathBuf> {
    if Path::new(name).exists() {
        return Some(PathBuf::from(name));
    }
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(name);
        if candidate.is_file() && is_executable(&candidate) {
            return Some(candidate);
        }
        // Windows PATHEXT handling is out of scope for v1; the binary is
        // usually found via the extensionless name on Unix.
        #[cfg(windows)]
        for ext in ["exe", "cmd", "bat"] {
            let candidate = dir.join(format!("{name}.{ext}"));
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    None
}

#[cfg(unix)]
fn is_executable(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path)
        .map(|m| m.permissions().mode() & 0o111 != 0)
        .unwrap_or(false)
}

#[cfg(not(unix))]
fn is_executable(path: &Path) -> bool {
    path.is_file()
}

/// Build the launch environment for a provider process: the host env plus
/// the provider's configured overrides. Provider auth stays the provider's
/// own business — the core never injects API keys.
pub fn launch_env(extra: &HashMap<String, String>) -> HashMap<String, String> {
    let mut env: HashMap<String, String> = std::env::vars().collect();
    // Daemon/operator secrets are not inherited; an explicitly
    // configured provider env entry below still wins.
    agents_core::strip_secret_env(&mut env);
    env.extend(extra.iter().map(|(k, v)| (k.clone(), v.clone())));
    env
}

/// Lifecycle defaults for every provider child: dropping the
/// handle kills the child, and on Unix the child leads its own
/// process group so [`kill_child_group`] reaches tool
/// grandchildren instead of orphaning them in the workspace.
pub fn configure_provider_child(cmd: &mut Command) {
    cmd.kill_on_drop(true);
    #[cfg(unix)]
    cmd.process_group(0);
}

/// Kill the child's whole process group (Unix), falling back to
/// the leader alone elsewhere.
pub fn kill_child_group(child: &mut tokio::process::Child) {
    #[cfg(unix)]
    if let Some(pid) = child.id() {
        // SAFETY: pid is our spawned child and group leader
        // (configure_provider_child); negative pid targets its group.
        unsafe {
            libc::kill(-(pid as i32), libc::SIGKILL);
        }
    }
    let _ = child.start_kill();
}

/// Drain piped stderr so a chatty provider cannot deadlock on a
/// full pipe buffer (~64 KiB) while we wait on stdout. Lines are
/// bounded and discarded: providers surface errors on their
/// protocol stream, and stderr was previously piped unread, so
/// nothing observable is lost.
pub fn drain_child_stderr(child: &mut tokio::process::Child) {
    if let Some(stderr) = child.stderr.take() {
        tokio::spawn(async move {
            let mut reader = tokio::io::BufReader::new(stderr);
            loop {
                match agents_core::line_reader::read_line_bounded(
                    &mut reader,
                    agents_core::line_reader::MAX_LOG_LINE_BYTES,
                )
                .await
                {
                    Ok(agents_core::line_reader::BoundedLine::Line(_)) => {}
                    Ok(agents_core::line_reader::BoundedLine::TooLong) => {}
                    _ => break,
                }
            }
        });
    }
}

/// Strip inherited secret keys from a provider child command.
pub fn strip_child_secret_env(cmd: &mut Command) {
    for key in agents_core::SECRET_ENV_KEYS {
        cmd.env_remove(key);
    }
}

/// Spawn, retrying briefly on ETXTBSY ("Text file busy", os error 26).
/// A just-written executable (provider update, test mock) can be held
/// open for writing by an inherited fd in a sibling process; the file
/// becomes exec-able once that fd closes. Bounded: 50 x 10ms.
pub async fn spawn_retrying_etxtbsy(
    mut build: impl FnMut() -> Command,
) -> std::io::Result<tokio::process::Child> {
    let mut attempt = 0;
    loop {
        match build().spawn() {
            Ok(child) => return Ok(child),
            Err(e) if e.raw_os_error() == Some(26) && attempt < 50 => {
                attempt += 1;
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            Err(e) => return Err(e),
        }
    }
}

/// Spawn a provider CLI in one-shot mode, piping the prompt on stdin and
/// streaming stdout lines to `on_line`. Returns the process exit status.
pub async fn run_one_shot(
    binary: &Path,
    args: &[String],
    cwd: &Path,
    env: &HashMap<String, String>,
    prompt: &str,
    cancelled: &std::sync::atomic::AtomicBool,
    mut on_line: impl FnMut(String),
) -> Result<std::process::ExitStatus, AgentsError> {
    let mut child = spawn_retrying_etxtbsy(|| {
        let mut cmd = Command::new(binary);
        cmd.args(args)
            .current_dir(cwd)
            .envs(env)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        configure_provider_child(&mut cmd);
        cmd
    })
    .await
    .map_err(|e| AgentsError::provider(binary.to_string_lossy(), e.to_string()))?;
    drain_child_stderr(&mut child);
    if let Some(mut stdin) = child.stdin.take() {
        use tokio::io::AsyncWriteExt as _;
        let _ = stdin.write_all(prompt.as_bytes()).await;
        let _ = stdin.shutdown().await;
    }
    let stdout = child.stdout.take();
    if let Some(stdout) = stdout {
        // Reader task owns the bounded line reader: polling
        // cancellation by timing out the read future directly
        // would drop a partially buffered line.
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<
            std::io::Result<agents_core::line_reader::BoundedLine>,
        >();
        tokio::spawn(async move {
            let mut reader = tokio::io::BufReader::new(stdout);
            loop {
                let read = agents_core::line_reader::read_line_bounded(
                    &mut reader,
                    agents_core::line_reader::MAX_STDIO_LINE_BYTES,
                )
                .await;
                let done = !matches!(read, Ok(agents_core::line_reader::BoundedLine::Line(_)));
                if tx.send(read).is_err() || done {
                    break;
                }
            }
        });
        loop {
            if cancelled.load(std::sync::atomic::Ordering::SeqCst) {
                kill_child_group(&mut child);
                let _ = child.wait().await;
                return Err(AgentsError::provider(
                    binary.to_string_lossy(),
                    "interrupted",
                ));
            }
            let read = tokio::time::timeout(std::time::Duration::from_millis(100), rx.recv()).await;
            let read = match read {
                Ok(Some(read)) => read,
                Ok(None) => break,
                Err(_) => continue,
            };
            match read {
                Ok(agents_core::line_reader::BoundedLine::Line(line)) => on_line(line),
                Ok(agents_core::line_reader::BoundedLine::TooLong) => {
                    kill_child_group(&mut child);
                    let _ = child.wait().await;
                    return Err(AgentsError::provider(
                        binary.to_string_lossy(),
                        "provider stdout line exceeded 100 MiB cap; killed",
                    ));
                }
                _ => break,
            }
        }
    }
    let status = child
        .wait()
        .await
        .map_err(|e| AgentsError::provider(binary.to_string_lossy(), e.to_string()))?;
    Ok(status)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_binaries_on_path() {
        assert!(find_binary("sh").is_some() || find_binary("true").is_some());
        assert!(find_binary("definitely-not-a-real-binary-xyz").is_none());
    }

    #[tokio::test]
    async fn one_shot_captures_stdout() {
        let sh = find_binary("sh").expect("sh on PATH");
        let mut lines = Vec::new();
        let status = run_one_shot(
            &sh,
            &["-c".to_string(), "cat".to_string()],
            Path::new("/tmp"),
            &HashMap::new(),
            "hello\n",
            &std::sync::atomic::AtomicBool::new(false),
            |line| lines.push(line),
        )
        .await
        .unwrap();
        assert!(status.success());
        assert_eq!(lines, vec!["hello"]);
    }

    #[tokio::test]
    async fn one_shot_stderr_flood_does_not_deadlock() {
        let sh = find_binary("sh").expect("sh on PATH");
        let mut lines = Vec::new();
        let status = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            run_one_shot(
                &sh,
                &[
                    "-c".to_string(),
                    "head -c 300000 /dev/zero | tr '\\0' x >&2; echo done".to_string(),
                ],
                Path::new("/tmp"),
                &HashMap::new(),
                "",
                &std::sync::atomic::AtomicBool::new(false),
                |line| lines.push(line),
            ),
        )
        .await
        .expect("stderr flood deadlocked")
        .unwrap();
        assert!(status.success());
        assert_eq!(lines, vec!["done"]);
    }

    #[tokio::test]
    async fn one_shot_interrupt_kills_child_and_grandchild() {
        let sh = find_binary("sh").expect("sh on PATH");
        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join("grandchild-survived");
        let cancelled = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = cancelled.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            flag.store(true, std::sync::atomic::Ordering::SeqCst);
        });
        let script = format!("(sleep 1; touch {}) & sleep 30", marker.display());
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            run_one_shot(
                &sh,
                &["-c".to_string(), script],
                Path::new("/tmp"),
                &HashMap::new(),
                "",
                &cancelled,
                |_| {},
            ),
        )
        .await
        .expect("interrupt did not stop the child");
        assert!(result.is_err());
        tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
        assert!(!marker.exists(), "grandchild survived group kill");
    }
}
