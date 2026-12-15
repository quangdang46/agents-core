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

/// Find a binary: absolute-PATH-only for bare names, slash paths
/// canonicalized against the daemon cwd, exec bit required.
pub fn find_binary(name: &str) -> Option<PathBuf> {
    agents_core::subprocess::resolve_trusted_program(name)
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
/// full pipe buffer (~64 KiB) while we wait on stdout. Keeps a
/// bounded tail: one-shot CLIs (codex exec outside a git repo,
/// auth failures) report the real error only on stderr, and
/// discarding it left callers with an opaque exit status
/// (dogfood 2026-12-13).
pub fn drain_child_stderr(child: &mut tokio::process::Child) -> tokio::task::JoinHandle<String> {
    let stderr = child.stderr.take();
    tokio::spawn(async move {
        let mut tail = String::new();
        if let Some(stderr) = stderr {
            let mut reader = tokio::io::BufReader::new(stderr);
            loop {
                match agents_core::line_reader::read_line_bounded(
                    &mut reader,
                    agents_core::line_reader::MAX_LOG_LINE_BYTES,
                )
                .await
                {
                    Ok(agents_core::line_reader::BoundedLine::Line(line)) => {
                        tail.push_str(&line);
                        tail.push('\n');
                        trim_stderr_tail(&mut tail);
                    }
                    Ok(agents_core::line_reader::BoundedLine::TooLong) => {}
                    _ => break,
                }
            }
        }
        tail.trim().to_string()
    })
}

/// Keep only the last ~4 KiB of stderr. The cut must land on a
/// char boundary: draining at a raw byte offset inside a
/// multi-byte character panics, which silently dropped the whole
/// tail (the drain task died and callers saw no stderr at all).
fn trim_stderr_tail(tail: &mut String) {
    const MAX_TAIL_BYTES: usize = 4096;
    if tail.len() > MAX_TAIL_BYTES {
        let mut cut = tail.len() - MAX_TAIL_BYTES;
        while !tail.is_char_boundary(cut) {
            cut += 1;
        }
        tail.drain(..cut);
    }
}

/// Strip inherited secret keys from a provider child command.
pub fn strip_child_secret_env(cmd: &mut Command) {
    for (key, _) in std::env::vars_os() {
        let key = key.to_string_lossy();
        // Provider API keys are the provider child's own auth.
        if agents_core::is_secret_env_key(&key)
            && !agents_core::PROVIDER_API_KEY_ENV_KEYS.contains(&key.as_ref())
        {
            cmd.env_remove(key.as_ref());
        }
    }
}

pub use agents_core::subprocess::spawn_retrying_etxtbsy;

/// No-progress deadline for one chunk of a provider stdin
/// write. A child that stops reading stdin (wedged tool,
/// deadlock) otherwise parks the sender forever on a full pipe
/// — and every later sender behind the stdin lock, including
/// interrupt/close. The deadline is per chunk, not per frame:
/// a multi-MiB prompt to a child that keeps reading makes
/// progress and never trips it. On `TimedOut` the frame may be
/// partially written, so the caller must kill the child rather
/// than reuse the stream (the next frame would append to the
/// partial line and both would be lost).
pub(crate) const SEND_PROGRESS_DEADLINE: std::time::Duration = std::time::Duration::from_secs(30);

pub(crate) async fn write_with_progress_deadline<W>(
    writer: &mut W,
    bytes: &[u8],
    chunk_deadline: std::time::Duration,
) -> std::io::Result<()>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    use tokio::io::AsyncWriteExt as _;
    for chunk in bytes.chunks(64 * 1024) {
        tokio::time::timeout(chunk_deadline, writer.write_all(chunk))
            .await
            .map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "provider stdin write stalled (child not reading)",
                )
            })??;
    }
    tokio::time::timeout(chunk_deadline, writer.flush())
        .await
        .map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "provider stdin flush stalled (child not reading)",
            )
        })?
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
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        // Strip inherited daemon/operator secrets first; an
        // explicitly configured env entry still wins.
        strip_child_secret_env(&mut cmd);
        cmd.envs(env);
        configure_provider_child(&mut cmd);
        cmd
    })
    .await
    .map_err(|e| AgentsError::provider(binary.to_string_lossy(), e.to_string()))?;
    let stderr_tail = drain_child_stderr(&mut child);
    // Writer task, concurrent with the stdout reader below: a
    // prompt larger than the pipe buffer deadlocked against a
    // child flooding stdout before consuming stdin, and cancel
    // was unreachable while the inline write blocked. EPIPE on
    // early child exit stays non-fatal, as before.
    let writer = child.stdin.take().map(|mut stdin| {
        let prompt = prompt.to_owned();
        tokio::spawn(async move {
            use tokio::io::AsyncWriteExt as _;
            let _ = stdin.write_all(prompt.as_bytes()).await;
            let _ = stdin.shutdown().await;
        })
    });
    let stdout = child.stdout.take();
    if let Some(stdout) = stdout {
        // Reader task owns the bounded line reader: polling
        // cancellation by timing out the read future directly
        // would drop a partially buffered line.
        // Bounded: the reader awaits space, so a child flooding
        // stdout while `on_line` is slow backpressures into its
        // pipe instead of queueing lines without bound.
        let (tx, mut rx) = crate::transport_channel::transport_incoming_channel::<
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
                let bytes = match &read {
                    Ok(agents_core::line_reader::BoundedLine::Line(line)) => line.len(),
                    _ => 0,
                };
                if tx.send(read, bytes).await.is_err() || done {
                    break;
                }
            }
        });
        loop {
            if cancelled.load(std::sync::atomic::Ordering::SeqCst) {
                if let Some(writer) = &writer {
                    writer.abort();
                }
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
                    if let Some(writer) = &writer {
                        writer.abort();
                    }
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
    // Never await the writer: a child that closed stdout but
    // stopped reading stdin would hang the wait. Aborting drops
    // stdin (EOF) deterministically.
    if let Some(writer) = &writer {
        writer.abort();
    }
    let status = child
        .wait()
        .await
        .map_err(|e| AgentsError::provider(binary.to_string_lossy(), e.to_string()))?;
    if !status.success() {
        let tail = stderr_tail.await.unwrap_or_default();
        if !tail.is_empty() {
            return Err(AgentsError::provider(
                binary.to_string_lossy(),
                format!("provider exited with status {status}: {tail}"),
            ));
        }
    }
    Ok(status)
}

/// Spawn a provider child with piped stdio for a JSONL transport
/// (Pi RPC, JSON-RPC): secret env stripped, configured env applied,
/// stderr drained, ETXTBSY-retried. `noun` names the process in
/// the missing-pipe errors ("Pi process" / "child process") so
/// existing error strings are preserved exactly.
pub async fn spawn_piped(
    binary: &std::path::Path,
    args: &[String],
    cwd: &str,
    env: &HashMap<String, String>,
    noun: &str,
) -> agents_core::Result<(
    tokio::process::Child,
    tokio::process::ChildStdin,
    tokio::process::ChildStdout,
)> {
    let mut child = spawn_retrying_etxtbsy(|| {
        let mut cmd = Command::new(binary);
        cmd.args(args)
            .current_dir(cwd)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        strip_child_secret_env(&mut cmd);
        for (key, value) in env {
            cmd.env(key, value);
        }
        configure_provider_child(&mut cmd);
        cmd
    })
    .await
    .map_err(|e| AgentsError::provider(binary.to_string_lossy(), e.to_string()))?;
    drain_child_stderr(&mut child);
    let stdin = child.stdin.take().ok_or_else(|| {
        AgentsError::provider(binary.to_string_lossy(), format!("no stdin on {noun}"))
    })?;
    let stdout = child.stdout.take().ok_or_else(|| {
        AgentsError::provider(binary.to_string_lossy(), format!("no stdout on {noun}"))
    })?;
    Ok((child, stdin, stdout))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn write_progress_deadline_trips_on_stalled_reader_only() {
        // Nobody reads: a frame larger than the pipe buffer
        // stalls and the no-progress deadline trips instead of
        // parking the sender forever.
        let (mut writer, _reader) = tokio::io::duplex(1024);
        let err = write_with_progress_deadline(
            &mut writer,
            &vec![b'x'; 256 * 1024],
            std::time::Duration::from_millis(100),
        )
        .await
        .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
        // A reader that keeps draining: the same large frame
        // makes progress chunk by chunk and completes, even
        // though the total transfer outlasts one deadline.
        let (mut writer, mut reader) = tokio::io::duplex(1024);
        let drain = tokio::spawn(async move {
            use tokio::io::AsyncReadExt as _;
            let mut buf = Vec::new();
            let mut chunk = [0u8; 4096];
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                match reader.read(&mut chunk).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => buf.extend_from_slice(&chunk[..n]),
                }
                if buf.len() >= 256 * 1024 {
                    break;
                }
            }
            buf.len()
        });
        write_with_progress_deadline(
            &mut writer,
            &vec![b'y'; 256 * 1024],
            std::time::Duration::from_millis(500),
        )
        .await
        .unwrap();
        assert_eq!(drain.await.unwrap(), 256 * 1024);
    }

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
    async fn one_shot_failure_surfaces_stderr_tail() {
        let sh = find_binary("sh").expect("sh on PATH");
        let err = run_one_shot(
            &sh,
            &[
                "-c".to_string(),
                "echo not-a-git-repo >&2; exit 3".to_string(),
            ],
            Path::new("/tmp"),
            &HashMap::new(),
            "",
            &std::sync::atomic::AtomicBool::new(false),
            |_| {},
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("not-a-git-repo"), "{err}");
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
    async fn one_shot_large_prompt_and_stdout_flood_do_not_deadlock() {
        let sh = find_binary("sh").expect("sh on PATH");
        let prompt = "x".repeat(300_000);
        let mut lines = Vec::new();
        let status = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            run_one_shot(
                &sh,
                &[
                    "-c".to_string(),
                    "head -c 300000 /dev/zero | tr '\\0' y; echo; cat >/dev/null; echo done"
                        .to_string(),
                ],
                Path::new("/tmp"),
                &HashMap::new(),
                &prompt,
                &std::sync::atomic::AtomicBool::new(false),
                |line| lines.push(line),
            ),
        )
        .await
        .expect("large prompt + stdout flood deadlocked")
        .unwrap();
        assert!(status.success());
        assert_eq!(lines.last().map(String::as_str), Some("done"));
    }

    #[tokio::test]
    async fn one_shot_interrupt_during_blocked_stdin_write() {
        let sh = find_binary("sh").expect("sh on PATH");
        let prompt = "x".repeat(300_000);
        let cancelled = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = cancelled.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            flag.store(true, std::sync::atomic::Ordering::SeqCst);
        });
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            run_one_shot(
                &sh,
                &["-c".to_string(), "sleep 30".to_string()],
                Path::new("/tmp"),
                &HashMap::new(),
                &prompt,
                &cancelled,
                |_| {},
            ),
        )
        .await
        .expect("interrupt unreachable during blocked stdin write");
        assert!(result.unwrap_err().to_string().contains("interrupted"));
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

    #[tokio::test]
    async fn one_shot_strips_inherited_secrets_but_explicit_env_wins() {
        let sh = find_binary("sh").expect("sh on PATH");
        // Inherited daemon/operator secrets must not reach the
        // child; an explicitly configured entry still wins.
        std::env::set_var("PASEO_PASSWORD", "inherited-secret");
        std::env::set_var("GH_TOKEN", "inherited-secret");
        let script = "echo \"paseo=${PASEO_PASSWORD:-absent} gh=${GH_TOKEN:-absent}\"";
        let mut inherited = Vec::new();
        let inherited_result = run_one_shot(
            &sh,
            &["-c".to_string(), script.to_string()],
            Path::new("/tmp"),
            &HashMap::new(),
            "",
            &std::sync::atomic::AtomicBool::new(false),
            |line| inherited.push(line),
        )
        .await;
        let explicit_env: HashMap<String, String> =
            [("GH_TOKEN".to_string(), "explicit".to_string())].into();
        let mut explicit = Vec::new();
        let explicit_result = run_one_shot(
            &sh,
            &["-c".to_string(), script.to_string()],
            Path::new("/tmp"),
            &explicit_env,
            "",
            &std::sync::atomic::AtomicBool::new(false),
            |line| explicit.push(line),
        )
        .await;
        std::env::remove_var("PASEO_PASSWORD");
        std::env::remove_var("GH_TOKEN");
        inherited_result.unwrap();
        explicit_result.unwrap();
        assert_eq!(inherited, vec!["paseo=absent gh=absent"]);
        assert_eq!(explicit, vec!["paseo=absent gh=explicit"]);
    }

    #[test]
    fn stderr_tail_trim_respects_char_boundaries() {
        // 5000 two-byte chars: the raw 4096-byte cut lands inside
        // a character and must advance to the next boundary
        // instead of panicking in drain(..cut).
        let mut tail = "\u{e9}".repeat(5000);
        tail.push('\n');
        trim_stderr_tail(&mut tail);
        assert!(tail.len() <= 4096, "{}", tail.len());
        assert!(tail.starts_with('\u{e9}'));
        assert!(tail.ends_with('\n'));
        let mut short = "abc".to_string();
        trim_stderr_tail(&mut short);
        assert_eq!(short, "abc");
    }

    #[tokio::test]
    async fn one_shot_multibyte_stderr_tail_survives() {
        let sh = find_binary("sh").expect("sh on PATH");
        // One long multi-byte stderr line, then fail: the tail
        // must reach the error instead of dying in the drain task.
        let err = run_one_shot(
            &sh,
            &[
                "-c".to_string(),
                "python3 -c 'import sys; sys.stderr.write(chr(233) * 5000 + chr(10))'; exit 3"
                    .to_string(),
            ],
            Path::new("/tmp"),
            &HashMap::new(),
            "",
            &std::sync::atomic::AtomicBool::new(false),
            |_| {},
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains('\u{e9}'), "{err}");
    }
}

/// Write config JSON (may carry MCP secrets) to a private 0600
/// temp file so it never appears in child argv (`ps`/`/proc`).
/// Caller owns deletion.
pub fn write_private_config_file(json: &str) -> std::io::Result<PathBuf> {
    use std::io::Write;
    for attempt in 0..16 {
        let path = std::env::temp_dir().join(format!(
            "agents-mcp-config-{}-{}-{attempt}.json",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        match opts.open(&path) {
            Ok(mut f) => {
                f.write_all(json.as_bytes())?;
                return Ok(path);
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::AlreadyExists,
        "mcp config temp file",
    ))
}
