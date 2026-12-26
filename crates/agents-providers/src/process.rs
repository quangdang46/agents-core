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
/// the provider's configured overrides. Known provider key variables are
/// inherited and explicit `env` entries (API keys included) are set on the
/// child; daemon/operator secrets are stripped from the inherited env
/// first, so an explicit entry is the only way one reaches the child.
pub fn launch_env(extra: &HashMap<String, String>) -> HashMap<String, String> {
    let mut env: HashMap<String, String> = std::env::vars().collect();
    // Daemon/operator secrets are not inherited; an explicitly
    // configured provider env entry below still wins.
    agents_core::strip_secret_env(&mut env);
    env.extend(extra.iter().map(|(k, v)| (k.clone(), v.clone())));
    // Provider children run with cwd = workspace; a relative
    // or empty PATH entry (inherited or configured) would let
    // workspace-planted helpers shadow system tools.
    let path = env.get("PATH").cloned();
    env.insert(
        "PATH".to_string(),
        agents_core::subprocess::sanitized_path_from(path.as_deref().map(std::ffi::OsStr::new)),
    );
    env
}

/// Lifecycle defaults for every provider child: dropping the
/// handle kills the child, and on Unix the child leads its own
/// process group so [`kill_child_group`] reaches tool
/// grandchildren instead of orphaning them in the workspace.
pub fn configure_provider_child(cmd: &mut Command) {
    // Last word on PATH (see launch_env): sanitize whatever
    // explicit PATH the spawn site set, else the inherited
    // one, so helper lookups never resolve inside the
    // workspace cwd.
    let explicit_path = cmd
        .as_std()
        .get_envs()
        .find(|(key, _)| *key == "PATH")
        .and_then(|(_, value)| value.map(|v| v.to_os_string()));
    let inherited;
    let path_var = match &explicit_path {
        Some(path) => Some(path.as_os_str()),
        None => {
            inherited = std::env::var_os("PATH");
            inherited.as_deref()
        }
    };
    cmd.env(
        "PATH",
        agents_core::subprocess::sanitized_path_from(path_var),
    );
    cmd.kill_on_drop(true);
    #[cfg(unix)]
    cmd.process_group(0);
    // A SIGKILLed daemon cannot run kill_on_drop or group-kill:
    // on Linux the child dies with the parent instead of
    // orphaning in the workspace.
    agents_core::subprocess::die_with_parent(cmd);
}

/// Kill a whole process group by its leader pid (Unix).
/// For callers that captured the pid before the leader was
/// reaped (`child.id()` is `None` after `wait`/`try_wait`):
/// grandchildren left in the group are still reachable by
/// pgid, and the kill must land immediately after the reap
/// so the pgid cannot have been reused by an unrelated
/// group (a group with live members cannot be reused at
/// all). No-op elsewhere.
pub(crate) fn kill_process_group(pid: u32) {
    #[cfg(unix)]
    {
        // SAFETY: pid is our spawned child and group leader
        // (configure_provider_child); negative pid targets
        // its group. Pid 0 / past pid_t would target our own
        // or a wrapped group, so refuse those.
        if pid != 0 && pid <= i32::MAX as u32 {
            unsafe {
                libc::kill(-(pid as i32), libc::SIGKILL);
            }
        }
    }
    #[cfg(not(unix))]
    let _ = pid;
}

/// Kill the child's whole process group (Unix), falling back to
/// the leader alone elsewhere.
pub fn kill_child_group(child: &mut tokio::process::Child) {
    if let Some(pid) = child.id() {
        kill_process_group(pid);
    }
    let _ = child.start_kill();
}

/// Kill the child in a shared slot, poison-safe: `Drop`
/// paths (WriteGuard, reader death) must never panic on a
/// poisoned lock, and the child is ours either way.
pub(crate) fn kill_child_slot(child: &std::sync::Mutex<Option<tokio::process::Child>>) {
    let mut slot = child
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(child) = slot.as_mut() {
        kill_child_group(child);
    }
}

/// Like [`kill_child_slot`] but takes the handle out, so a
/// later `ensure_process` sees no child and respawns instead
/// of reusing a killed one. Dropping the taken handle after
/// the group kill is safe (`kill_on_drop` is already armed).
pub(crate) fn take_and_kill_child_slot(child: &std::sync::Mutex<Option<tokio::process::Child>>) {
    let taken = child
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .take();
    if let Some(mut child) = taken {
        kill_child_group(&mut child);
    }
}

/// RAII owner for a just-spawned provider child whose
/// readiness handshake has not finished (OpenCode health
/// poll, Claude publish, missing-pipe errors): dropping the
/// spawn future mid-handshake (caller timeout, task abort)
/// must group-kill, because `kill_on_drop` alone kills only
/// the leader and orphans tool grandchildren in the
/// workspace. [`SpawnGuard::into_child`] is the ownership
/// transfer: once a session/server slot owns the child, its
/// own close/drop paths group-kill instead.
pub(crate) struct SpawnGuard {
    child: Option<tokio::process::Child>,
    /// Helper tasks (stdin writer, stdout reader, stderr
    /// drain) that must not outlive the spawn: aborting the
    /// owning future otherwise detaches them against a dead
    /// child's pipes (writer parked on a full stdin pipe,
    /// reader holding parse-budget guards for queued lines).
    tasks: Vec<tokio::task::AbortHandle>,
}

impl SpawnGuard {
    pub(crate) fn new(child: tokio::process::Child) -> Self {
        SpawnGuard {
            child: Some(child),
            tasks: Vec::new(),
        }
    }

    pub(crate) fn child_mut(&mut self) -> &mut tokio::process::Child {
        self.child.as_mut().expect("spawn guard child present")
    }

    /// Track a helper task: guard drop aborts it. Tracking
    /// the same handle twice is harmless (abort is
    /// idempotent).
    pub(crate) fn track<T>(&mut self, task: &tokio::task::JoinHandle<T>) {
        self.tasks.push(task.abort_handle());
    }

    /// The child was waited on (reaped): drop must not
    /// group-kill, because the pid/pgid may already have
    /// been reused by an unrelated process. Tracked tasks
    /// still abort on drop.
    pub(crate) fn disarm_kill(&mut self) {
        self.child = None;
    }

    /// Hand the child to its long-term owner; drop is then
    /// a no-op for the guard.
    pub(crate) fn into_child(mut self) -> tokio::process::Child {
        self.tasks.clear();
        self.child.take().expect("spawn guard child present")
    }
}

impl Drop for SpawnGuard {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
        if let Some(mut child) = self.child.take() {
            kill_child_group(&mut child);
        }
    }
}

/// RAII owner for a private temp file (MCP config, may carry
/// secrets at 0600): drop removes it, so aborting the future
/// that was using it (one-shot Claude turn, interactive
/// respawn handshake) cannot leak the file until the stale
/// sweep. Shared by the one-shot CLI path (local guard) and
/// the interactive Claude session (guard in the session
/// slot; take/overwrite/drop all remove).
pub(crate) struct TempFileGuard {
    path: Option<PathBuf>,
}

impl TempFileGuard {
    pub(crate) fn new(path: PathBuf) -> Self {
        TempFileGuard { path: Some(path) }
    }

    #[cfg(test)]
    pub(crate) fn path(&self) -> &Path {
        self.path.as_deref().expect("temp file guard path present")
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// Shared bounded stderr tail a [`drain_child_stderr`] task
/// keeps current; error paths snapshot it via [`stderr_suffix`].
pub type StderrTail = std::sync::Arc<std::sync::Mutex<String>>;

/// Drain piped stderr so a chatty provider cannot deadlock on a
/// full pipe buffer (~64 KiB) while we wait on stdout. Keeps a
/// bounded tail: one-shot CLIs (codex exec outside a git repo,
/// auth failures) report the real error only on stderr, and
/// discarding it left callers with an opaque exit status
/// (dogfood 2026-12-13).
pub fn drain_child_stderr(
    child: &mut tokio::process::Child,
) -> (tokio::task::JoinHandle<String>, StderrTail) {
    let stderr = child.stderr.take();
    let shared = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
    let shared_task = shared.clone();
    let handle = tokio::spawn(async move {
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
                        *shared_task
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner()) = tail.clone();
                    }
                    Ok(agents_core::line_reader::BoundedLine::TooLong) => {
                        // Resync to the next line; the remainder
                        // is not tail material.
                        if agents_core::line_reader::discard_until_newline(&mut reader)
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Ok(agents_core::line_reader::BoundedLine::Eof) => break,
                    Err(e) if e.kind() == std::io::ErrorKind::InvalidData => {
                        // Invalid UTF-8 line: the line was
                        // consumed, keep draining — stopping here
                        // fills the stderr pipe and deadlocks a
                        // chatty child. Lossy placeholder keeps
                        // the tail honest about the gap.
                        tail.push_str("[invalid utf-8 line]\n");
                        trim_stderr_tail(&mut tail);
                        *shared_task
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner()) = tail.clone();
                    }
                    Err(_) => break,
                }
            }
        }
        tail.trim().to_string()
    });
    (handle, shared)
}

/// `; stderr: …` suffix for a process-ended / startup error,
/// or empty when the child said nothing there. Redacted and
/// bounded exactly like Claude's (`redact_cli_stderr` caps the
/// echo at ~500 chars): auth/CLI failures often exist only on
/// stderr, and a bare "process ended" is undiagnosable, but
/// the tail is provider-controlled text that may echo a key.
pub fn stderr_suffix(tail: &StderrTail) -> String {
    let tail = tail
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    let tail = tail.trim();
    if tail.is_empty() {
        return String::new();
    }
    format!(
        "; stderr: {}",
        agents_core::subprocess::redact_cli_stderr(tail)
    )
}

/// Bounded wait for a non-empty [`stderr_suffix`]: a send
/// that fails with EPIPE against a just-died child returns
/// before the reader's settle, and the child's final stderr
/// line may still be in its pipe. Poll briefly so the
/// send-failure error carries the same diagnostic the
/// process-ended drain would; empty after the bound means
/// the child really said nothing.
pub async fn wait_stderr_suffix(tail: &StderrTail) -> String {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(250);
    loop {
        let suffix = stderr_suffix(tail);
        if !suffix.is_empty() || tokio::time::Instant::now() >= deadline {
            return suffix;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}

/// Bounded wait for the stderr drain to reach EOF before an
/// error snapshots the tail: stdout EOF / child exit can be
/// observed before the drain task reads the child's final
/// stderr line out of its pipe, and snapshotting then races
/// the very diagnostic the suffix exists for. A grandchild
/// inheriting stderr keeps the pipe open past the child's
/// death, so the wait is capped (then the drain is aborted)
/// instead of hanging the error path on the grandchild.
pub async fn settle_stderr_tail(task: &mut tokio::task::JoinHandle<String>) {
    if tokio::time::timeout(std::time::Duration::from_millis(250), &mut *task)
        .await
        .is_err()
    {
        task.abort();
    }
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
    // Unconditional for the named keys: removal is recorded
    // on the command whether or not the parent currently
    // carries them, so the strip is observable (and testable)
    // without mutating process-global env.
    for key in agents_core::SECRET_ENV_KEYS {
        cmd.env_remove(key);
    }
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
/// interrupt/close. On `TimedOut` the frame may be partially
/// written, so the caller must kill the child rather than
/// reuse the stream (the next frame would append to the
/// partial line and both would be lost).
pub(crate) const SEND_PROGRESS_DEADLINE: std::time::Duration = std::time::Duration::from_secs(30);

/// Minimum average drain rate for one stdin frame, on top of
/// the per-chunk no-progress deadline above. Per-chunk alone
/// is a slow-drip hole: a child reading each 64 KiB chunk just
/// inside the deadline holds the transport's stdin lock for
/// ~30 s per chunk — hours for a 100 MiB frame — while
/// interrupt/close frames queue behind it. The total frame
/// deadline is therefore the chunk deadline (grace for a child
/// busy before it starts reading) plus the frame length at
/// this rate: a 100 MiB frame bounds the lock hold to ~130 s,
/// a small control frame to ~30 s. A child actually reading
/// a local pipe drains orders of magnitude faster than
/// 1 MiB/s, so only a wedged or drip-feeding reader trips it.
pub(crate) const SEND_MIN_RATE_BYTES_PER_SEC: u64 = 1024 * 1024;

/// Total deadline for one frame of `bytes_len` bytes: one
/// chunk deadline of grace plus the length at
/// [`SEND_MIN_RATE_BYTES_PER_SEC`].
pub(crate) fn frame_deadline(
    bytes_len: usize,
    chunk_deadline: std::time::Duration,
) -> std::time::Duration {
    let rate_micros = (bytes_len as u128 * 1_000_000 / SEND_MIN_RATE_BYTES_PER_SEC as u128) as u64;
    chunk_deadline + std::time::Duration::from_micros(rate_micros)
}

pub(crate) async fn write_with_progress_deadline<W>(
    writer: &mut W,
    bytes: &[u8],
    chunk_deadline: std::time::Duration,
) -> std::io::Result<()>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    write_with_frame_deadline(
        writer,
        bytes,
        chunk_deadline,
        frame_deadline(bytes.len(), chunk_deadline),
    )
    .await
}

/// [`write_with_progress_deadline`] with the total frame
/// deadline explicit, so tests can exercise the slow-drip
/// bound without waiting out the production rate. Each chunk
/// gets the smaller of the chunk deadline and the time left
/// in the frame budget; expiry of the frame budget reports
/// the slow reader, not a stall.
async fn write_with_frame_deadline<W>(
    writer: &mut W,
    bytes: &[u8],
    chunk_deadline: std::time::Duration,
    total_deadline: std::time::Duration,
) -> std::io::Result<()>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    use tokio::io::AsyncWriteExt as _;
    let frame_end = tokio::time::Instant::now() + total_deadline;
    // Remaining frame budget, or the slow-drip error once it
    // is spent. Checked before each chunk/flush so a frame
    // that drips to exactly the budget still fails closed
    // instead of starting one more chunk on a fresh deadline.
    let remaining = |frame_end: tokio::time::Instant| {
        frame_end
            .checked_duration_since(tokio::time::Instant::now())
            .filter(|left| !left.is_zero())
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "provider stdin write exceeded total frame deadline \
                     (child reading too slowly)",
                )
            })
    };
    for chunk in bytes.chunks(64 * 1024) {
        let budget = chunk_deadline.min(remaining(frame_end)?);
        tokio::time::timeout(budget, writer.write_all(chunk))
            .await
            .map_err(|_| {
                if tokio::time::Instant::now() >= frame_end {
                    std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "provider stdin write exceeded total frame deadline \
                         (child reading too slowly)",
                    )
                } else {
                    std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "provider stdin write stalled (child not reading)",
                    )
                }
            })??;
    }
    let budget = chunk_deadline.min(remaining(frame_end)?);
    tokio::time::timeout(budget, writer.flush())
        .await
        .map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "provider stdin flush stalled (child not reading)",
            )
        })?
}

/// RAII for one stdin frame write, shared by the JSON-RPC,
/// Pi, and Claude transports. Construct it **armed** only
/// after the stdin lock is held and the write is about to
/// start: dropping the send future while it is still waiting
/// for the lock has written nothing, so it must not poison
/// the stream (no guard exists yet on that path). Once
/// armed, dropping the future mid-write (caller timeout
/// wrapper, task abort, select cancellation) may leave a
/// partial frame in the pipe; the next frame would append to
/// the fragment and both would be lost. The drop therefore
/// runs the transport's poison closure synchronously —
/// poison flag first, then kill the child group — the same
/// posture as a write error / progress-deadline expiry, so
/// the corrupt stream is never reused and pending waiters
/// fail via reader EOF instead of hanging. Disarm only on a
/// fully written frame; a write error leaves the guard armed
/// so its drop poisons and kills (a failed write may also
/// be partial).
///
/// `Drop` never panics and never spawns: the closure only
/// touches atomics and the poison-safe child-slot kill, so
/// it is safe outside a runtime / during shutdown, unlike a
/// `tokio::spawn` cleanup. Generation-scoped transports
/// (Claude respawn) capture their stream tag in the closure
/// and no-op when a successor has superseded it.
pub(crate) struct WriteGuard {
    armed: bool,
    on_poison: Option<Box<dyn FnOnce() + Send>>,
}

impl WriteGuard {
    pub(crate) fn armed(on_poison: impl FnOnce() + Send + 'static) -> Self {
        WriteGuard {
            armed: true,
            on_poison: Some(Box::new(on_poison)),
        }
    }

    /// The frame landed whole: drop is a no-op.
    pub(crate) fn disarm(&mut self) {
        self.armed = false;
        self.on_poison = None;
    }
}

impl Drop for WriteGuard {
    fn drop(&mut self) {
        if self.armed {
            if let Some(on_poison) = self.on_poison.take() {
                on_poison();
            }
        }
    }
}

/// Spawn a provider CLI in one-shot mode, piping the prompt on stdin and
/// streaming stdout lines to `on_line`. Returns the process exit status.
///
/// Every stdout line charges its estimated JSON parse
/// expansion to the shared parse budget in the reader task
/// (one-shot stdout is stream-json / `--json` / `--format
/// json` for every wired spec, and `on_line` parses it): the
/// guard travels the reader channel with the line and is
/// held while `on_line` runs, so queued lines and the parse
/// in flight are both charged. Refusal kills the child group
/// like an oversize line instead of handing `on_line` a line
/// whose parse tree was never admitted.
pub async fn run_one_shot(
    binary: &Path,
    args: &[String],
    cwd: &Path,
    env: &HashMap<String, String>,
    prompt: &str,
    cancelled: &std::sync::atomic::AtomicBool,
    on_line: impl FnMut(String),
) -> Result<std::process::ExitStatus, AgentsError> {
    run_one_shot_with_exit_grace(
        binary,
        args,
        cwd,
        env,
        prompt,
        cancelled,
        std::time::Duration::from_secs(5),
        agents_core::parse_budget::shared_parse_budget(),
        on_line,
    )
    .await
}

/// Post-exit stdout drain bounds. Once the leader exits,
/// queued/in-flight stdout lines are drained until EOF or
/// a short idle with an empty queue (a grandchild holding
/// stdout may never EOF) — but the drain is bounded in
/// total time and bytes: past either bound the turn fails
/// and the group is killed instead of silently dropping
/// the queued backlog and reporting the leader's exit 0 as
/// success. The byte bound sits above the incoming
/// channel's 64 MiB queue plus a pipe buffer, so a backlog
/// the leader legitimately wrote before exiting always
/// drains; only a grandchild still producing past it (or a
/// consumer too slow for the deadline) trips the failure.
const POST_EXIT_DRAIN_IDLE: std::time::Duration = std::time::Duration::from_millis(200);
const POST_EXIT_DRAIN_DEADLINE: std::time::Duration = std::time::Duration::from_secs(30);
const POST_EXIT_DRAIN_MAX_BYTES: usize = 128 * 1024 * 1024;
/// Grace for the prompt writer to report EPIPE after the
/// leader exits successfully: a writer still blocked past
/// it never delivered the whole prompt (a grandchild holds
/// stdin), which must not read as success either.
const PROMPT_WRITER_GRACE: std::time::Duration = std::time::Duration::from_millis(500);

#[allow(clippy::too_many_arguments)]
async fn run_one_shot_with_exit_grace(
    binary: &Path,
    args: &[String],
    cwd: &Path,
    env: &HashMap<String, String>,
    prompt: &str,
    cancelled: &std::sync::atomic::AtomicBool,
    exit_grace: std::time::Duration,
    parse_budget: std::sync::Arc<agents_core::parse_budget::ParseBudget>,
    on_line: impl FnMut(String),
) -> Result<std::process::ExitStatus, AgentsError> {
    run_one_shot_inner(
        binary,
        args,
        cwd,
        env,
        prompt,
        cancelled,
        exit_grace,
        parse_budget,
        POST_EXIT_DRAIN_DEADLINE,
        POST_EXIT_DRAIN_MAX_BYTES,
        on_line,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_one_shot_inner(
    binary: &Path,
    args: &[String],
    cwd: &Path,
    env: &HashMap<String, String>,
    prompt: &str,
    cancelled: &std::sync::atomic::AtomicBool,
    exit_grace: std::time::Duration,
    parse_budget: std::sync::Arc<agents_core::parse_budget::ParseBudget>,
    post_exit_drain_deadline: std::time::Duration,
    post_exit_drain_max_bytes: usize,
    mut on_line: impl FnMut(String),
) -> Result<std::process::ExitStatus, AgentsError> {
    let child = spawn_retrying_etxtbsy(|| {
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
    // Guard from spawn to wait: aborting this future (caller
    // timeout, task abort) must group-kill (kill_on_drop is
    // leader-only and orphans grandchildren) and abort the
    // writer/reader/stderr tasks instead of detaching them.
    // `disarm_kill` runs once the child is waited on.
    let mut guard = SpawnGuard::new(child);
    // Captured before any wait: after the leader is reaped
    // `child.id()` is gone, but a post-exit drain failure
    // still has to group-kill the grandchildren producing
    // the backlog.
    let child_pid = guard.child_mut().id();
    let (mut stderr_tail, stderr_shared) = drain_child_stderr(guard.child_mut());
    guard.track(&stderr_tail);
    // Writer task, concurrent with the stdout reader below: a
    // prompt larger than the pipe buffer deadlocked against a
    // child flooding stdout before consuming stdin, and cancel
    // was unreachable while the inline write blocked. The
    // write result is kept, not discarded: EPIPE (child
    // closed stdin / exited before consuming the prompt)
    // surfaces after the exit wait instead of letting an
    // exit-0 child that never received the prompt report
    // fake success. Shutdown after a whole write is EOF
    // signalling only, so its error stays non-fatal.
    let prompt_nonempty = !prompt.is_empty();
    let mut writer = guard.child_mut().stdin.take().map(|mut stdin| {
        let prompt = prompt.to_owned();
        tokio::spawn(async move {
            use tokio::io::AsyncWriteExt as _;
            match stdin.write_all(prompt.as_bytes()).await {
                Ok(()) => {
                    let _ = stdin.shutdown().await;
                    None
                }
                Err(e) => Some(e),
            }
        })
    });
    if let Some(writer) = &writer {
        guard.track(writer);
    }
    let stdout = guard.child_mut().stdout.take();
    if let Some(stdout) = stdout {
        // Reader task owns the bounded line reader: polling
        // cancellation by timing out the read future directly
        // would drop a partially buffered line.
        // Bounded: the reader awaits space, so a child flooding
        // stdout while `on_line` is slow backpressures into its
        // pipe instead of queueing lines without bound.
        // The parse guard travels with its line through the
        // channel and is held across `on_line` (which parses
        // it) in the consumer loop below.
        enum OneShotLine {
            Line(String, agents_core::parse_budget::ParseGuard),
            TooLong,
            Eof,
            ParseRefused,
            ReadFailed(std::io::Error),
        }
        let (tx, mut rx) = crate::transport_channel::transport_incoming_channel::<OneShotLine>();
        let reader_task = tokio::spawn(async move {
            let mut reader = tokio::io::BufReader::new(stdout);
            loop {
                let read = agents_core::line_reader::read_line_bounded(
                    &mut reader,
                    agents_core::line_reader::MAX_STDIO_LINE_BYTES,
                )
                .await;
                let (item, bytes, done) = match read {
                    Ok(agents_core::line_reader::BoundedLine::Line(line)) => {
                        let bytes = line.len();
                        match parse_budget.try_acquire_json(line.as_bytes()) {
                            Some(guard) => (OneShotLine::Line(line, guard), bytes, false),
                            // Refusal is terminal like TooLong:
                            // the consumer kills the child
                            // group instead of parsing a line
                            // the budget never admitted.
                            None => (OneShotLine::ParseRefused, 0, true),
                        }
                    }
                    Ok(agents_core::line_reader::BoundedLine::TooLong) => {
                        (OneShotLine::TooLong, 0, true)
                    }
                    Ok(agents_core::line_reader::BoundedLine::Eof) => (OneShotLine::Eof, 0, true),
                    Err(e) => (OneShotLine::ReadFailed(e), 0, true),
                };
                if tx.send(item, bytes).await.is_err() || done {
                    break;
                }
            }
        });
        guard.track(&reader_task);
        let mut child_exited_at: Option<tokio::time::Instant> = None;
        let mut last_line_at = tokio::time::Instant::now();
        let mut post_exit_bytes: usize = 0;
        loop {
            // Child exited but a grandchild inherits stdout:
            // EOF may never come. Drain the queued/in-flight
            // backlog until EOF or a short idle with an empty
            // queue, bounded in total time and bytes (see
            // POST_EXIT_DRAIN_*): the old fixed 200ms cutoff
            // dropped whatever was still queued behind a slow
            // `on_line` and then reported exit 0 as success.
            if child_exited_at.is_none() && matches!(guard.child_mut().try_wait(), Ok(Some(_))) {
                let now = tokio::time::Instant::now();
                child_exited_at = Some(now);
                last_line_at = now;
            }
            if let Some(exited_at) = child_exited_at {
                if exited_at.elapsed() > post_exit_drain_deadline
                    || post_exit_bytes > post_exit_drain_max_bytes
                {
                    if let Some(writer) = &writer {
                        writer.abort();
                    }
                    if let Some(pid) = child_pid {
                        kill_process_group(pid);
                    }
                    let _ = guard.child_mut().wait().await;
                    guard.disarm_kill();
                    stderr_tail.abort();
                    return Err(AgentsError::provider(
                        binary.to_string_lossy(),
                        "provider stdout backlog after exit exceeded the bounded drain; killed",
                    ));
                }
                if rx.is_empty() && last_line_at.elapsed() > POST_EXIT_DRAIN_IDLE {
                    break;
                }
            }
            if cancelled.load(std::sync::atomic::Ordering::SeqCst) {
                if let Some(writer) = &writer {
                    writer.abort();
                }
                kill_child_group(guard.child_mut());
                let _ = guard.child_mut().wait().await;
                guard.disarm_kill();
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
                OneShotLine::Line(line, _parse_guard) => {
                    if child_exited_at.is_some() {
                        // +1 for the newline: an empty-line
                        // flood still charges the byte bound.
                        post_exit_bytes =
                            post_exit_bytes.saturating_add(line.len().saturating_add(1));
                    }
                    last_line_at = tokio::time::Instant::now();
                    on_line(line);
                }
                OneShotLine::ParseRefused => {
                    if let Some(writer) = &writer {
                        writer.abort();
                    }
                    kill_child_group(guard.child_mut());
                    let _ = guard.child_mut().wait().await;
                    guard.disarm_kill();
                    stderr_tail.abort();
                    return Err(AgentsError::provider(
                        binary.to_string_lossy(),
                        "provider stdout parse expansion exceeded shared budget; killed",
                    ));
                }
                OneShotLine::TooLong => {
                    if let Some(writer) = &writer {
                        writer.abort();
                    }
                    kill_child_group(guard.child_mut());
                    let _ = guard.child_mut().wait().await;
                    guard.disarm_kill();
                    return Err(AgentsError::provider(
                        binary.to_string_lossy(),
                        "provider stdout line exceeded 100 MiB cap; killed",
                    ));
                }
                OneShotLine::Eof => break,
                OneShotLine::ReadFailed(e) => {
                    // Invalid UTF-8 / IO error is not EOF: treating
                    // it as end-of-stream let a child that emitted
                    // garbage then exited 0 report fake success.
                    if let Some(writer) = &writer {
                        writer.abort();
                    }
                    kill_child_group(guard.child_mut());
                    let _ = guard.child_mut().wait().await;
                    guard.disarm_kill();
                    stderr_tail.abort();
                    return Err(AgentsError::provider(
                        binary.to_string_lossy(),
                        format!("provider stdout read failed: {e}"),
                    ));
                }
            }
        }
    }
    // Do not await the writer yet: a child that closed
    // stdout but stopped reading stdin would hang the exit
    // wait. Its result is checked boundedly once the exit
    // status is known (below); abort paths above and in the
    // exit wait drop stdin deterministically.
    // Bounded exit wait: stdout EOF (or an invalid stdout
    // line) does not mean the child exited — it may wedge or
    // keep running, and cancel must still be honoured here.
    // Past the grace, kill the group instead of hanging the
    // turn (and the session behind it) forever.
    let deadline = tokio::time::Instant::now() + exit_grace;
    let status = loop {
        match guard.child_mut().try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) => {
                if cancelled.load(std::sync::atomic::Ordering::SeqCst) {
                    kill_child_group(guard.child_mut());
                    let _ = guard.child_mut().wait().await;
                    guard.disarm_kill();
                    stderr_tail.abort();
                    return Err(AgentsError::provider(
                        binary.to_string_lossy(),
                        "interrupted",
                    ));
                }
                if tokio::time::Instant::now() >= deadline {
                    kill_child_group(guard.child_mut());
                    let _ = guard.child_mut().wait().await;
                    guard.disarm_kill();
                    stderr_tail.abort();
                    return Err(AgentsError::provider(
                        binary.to_string_lossy(),
                        "provider did not exit after stdout ended; killed",
                    ));
                }
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
            Err(e) => {
                return Err(AgentsError::provider(
                    binary.to_string_lossy(),
                    e.to_string(),
                ));
            }
        }
    };
    // Waited on (try_wait reaped it): guard drop must not
    // group-kill a possibly-reused pgid. Tracked tasks still
    // abort on drop, including an abort during the tail wait.
    guard.disarm_kill();
    if status.success() && prompt_nonempty {
        // The prompt must have landed whole: a writer error
        // (EPIPE — stdin closed before the prompt was
        // consumed) or a writer still blocked past the grace
        // (grandchild holding stdin) means the exit-0 child
        // never received it, however clean its stdout looked.
        // A failed exit keeps its own error surface below, so
        // the expected EPIPE there is not double-reported.
        let write_error = match writer.take() {
            Some(mut writer) => {
                match tokio::time::timeout(PROMPT_WRITER_GRACE, &mut writer).await {
                    Ok(joined) => joined.ok().flatten(),
                    Err(_) => {
                        writer.abort();
                        Some(std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            "prompt write did not complete after provider exit",
                        ))
                    }
                }
            }
            None => Some(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "provider stdin unavailable",
            )),
        };
        if let Some(e) = write_error {
            stderr_tail.abort();
            return Err(AgentsError::provider(
                binary.to_string_lossy(),
                format!("failed to deliver prompt to provider stdin: {e}"),
            ));
        }
    } else if let Some(writer) = &writer {
        writer.abort();
    }
    if !status.success() {
        // Bounded tail wait: a grandchild inheriting stderr
        // keeps the pipe open after the child exits; awaiting
        // EOF would hang on the grandchild's lifetime.
        let tail =
            match tokio::time::timeout(std::time::Duration::from_secs(2), &mut stderr_tail).await {
                Ok(joined) => joined.unwrap_or_default(),
                Err(_) => {
                    stderr_tail.abort();
                    stderr_shared.lock().unwrap().trim().to_string()
                }
            };
        if !tail.is_empty() {
            return Err(AgentsError::provider(
                binary.to_string_lossy(),
                format!(
                    "provider exited with status {status}: {}",
                    agents_core::redact::redact_free_text(&tail)
                ),
            ));
        }
    }
    stderr_tail.abort();
    Ok(status)
}

/// A [`spawn_piped`] child with its stdio pipes and stderr
/// drain. The tail/task are returned, not discarded: the
/// transport reader settles the drain on stdout EOF and
/// appends [`stderr_suffix`] to its process-ended errors
/// (Codex/ACP/MSP/Pi startup and mid-turn deaths were blind
/// without it — the real auth/CLI error sat in the tail).
pub struct PipedChild {
    pub child: tokio::process::Child,
    pub stdin: tokio::process::ChildStdin,
    pub stdout: tokio::process::ChildStdout,
    pub stderr_tail: StderrTail,
    pub stderr_task: tokio::task::JoinHandle<String>,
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
) -> agents_core::Result<PipedChild> {
    let child = spawn_retrying_etxtbsy(|| {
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
    // Guard until the caller owns the child: a missing-pipe
    // error return group-kills instead of orphaning
    // grandchildren behind the leader-only kill_on_drop.
    let mut guard = SpawnGuard::new(child);
    let (stderr_task, stderr_tail) = drain_child_stderr(guard.child_mut());
    guard.track(&stderr_task);
    let stdin = guard.child_mut().stdin.take().ok_or_else(|| {
        AgentsError::provider(binary.to_string_lossy(), format!("no stdin on {noun}"))
    })?;
    let stdout = guard.child_mut().stdout.take().ok_or_else(|| {
        AgentsError::provider(binary.to_string_lossy(), format!("no stdout on {noun}"))
    })?;
    Ok(PipedChild {
        child: guard.into_child(),
        stdin,
        stdout,
        stderr_tail,
        stderr_task,
    })
}

/// Write config JSON (may carry MCP secrets) to a private 0600
/// temp file so it never appears in child argv (`ps`/`/proc`).
/// Caller owns deletion.
/// Sweep stale MCP config temp files left by a crashed or
/// SIGKILLed daemon: they may carry MCP secrets and otherwise
/// sit in the temp dir forever. Only files whose embedded
/// pid is dead are removed — a live pid (another daemon, or
/// pid reuse) keeps its file. Runs once per process.
fn sweep_stale_mcp_config_files() {
    static SWEPT: std::sync::Once = std::sync::Once::new();
    SWEPT.call_once(|| {
        let Ok(entries) = std::fs::read_dir(std::env::temp_dir()) else {
            return;
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            let Some(rest) = name.strip_prefix("agents-mcp-config-") else {
                continue;
            };
            let Some(pid) = rest
                .split('-')
                .next()
                .and_then(|pid| pid.parse::<u32>().ok())
            else {
                continue;
            };
            if pid == std::process::id() || pid_is_alive(pid) {
                continue;
            }
            let _ = std::fs::remove_file(entry.path());
        }
    });
}

fn pid_is_alive(pid: u32) -> bool {
    // 0 and values past `pid_t` are never a real pid: as a
    // `kill` target 0 means our own process group and a
    // wrapped-negative value means another process group, so
    // probing either would report a bogus owner alive forever
    // and its stale config file would never sweep.
    if pid == 0 || pid > i32::MAX as u32 {
        return false;
    }
    #[cfg(unix)]
    {
        // Signal 0: existence/permission probe, no signal sent.
        let rc = unsafe { libc::kill(pid as libc::pid_t, 0) };
        rc == 0 || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
    }
    #[cfg(not(unix))]
    {
        // No portable probe: never delete another process's file.
        true
    }
}

pub fn write_private_config_file(json: &str) -> std::io::Result<PathBuf> {
    use std::io::Write;
    sweep_stale_mcp_config_files();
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

/// Grandchild deflake helpers shared by the provider
/// group-kill tests: the leader script backgrounds the
/// grandchild and writes its pid (`$!` — `$$` inside a
/// subshell is still the leader's pid, so writing `$$`
/// would only ever prove the leader died) to a pidfile, the
/// test waits for that file before triggering the kill (no
/// fixed sleep hoping it spawned), then polls the pid dead
/// — a zombie counts as dead, since its parent is gone and
/// init may reap lazily — instead of sleeping past a marker
/// touch and asserting the marker absent. The disarm
/// positive control waits for its marker the same way.
#[cfg(test)]
pub(crate) mod grandchild_tests {
    use std::path::Path;

    pub(crate) async fn wait_pidfile(path: &Path) -> i32 {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            if let Ok(text) = std::fs::read_to_string(path) {
                if let Ok(pid) = text.trim().parse::<i32>() {
                    return pid;
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "grandchild pidfile never appeared"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    fn pid_dead(pid: i32) -> bool {
        if unsafe { libc::kill(pid, 0) } != 0 {
            return true;
        }
        std::fs::read_to_string(format!("/proc/{pid}/stat"))
            .ok()
            .and_then(|stat| {
                stat.rsplit_once(')')
                    .map(|(_, rest)| rest.trim_start().starts_with(['Z', 'X']))
            })
            .unwrap_or(false)
    }

    pub(crate) async fn assert_pid_dead(pid: i32, what: &str) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !pid_dead(pid) {
            assert!(
                std::time::Instant::now() < deadline,
                "grandchild {pid} survived {what}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    pub(crate) async fn wait_marker(path: &Path, what: &str) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !path.exists() {
            assert!(
                std::time::Instant::now() < deadline,
                "marker never appeared: {what}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use super::grandchild_tests::{assert_pid_dead, wait_marker, wait_pidfile};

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
        // A reader that keeps draining above the minimum
        // rate: a 1 MiB frame makes progress chunk by chunk
        // and completes inside the scaled frame budget.
        let (mut writer, mut reader) = tokio::io::duplex(8192);
        let drain = tokio::spawn(async move {
            use tokio::io::AsyncReadExt as _;
            let mut buf = Vec::new();
            let mut chunk = [0u8; 8192];
            loop {
                tokio::task::yield_now().await;
                match reader.read(&mut chunk).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => buf.extend_from_slice(&chunk[..n]),
                }
                if buf.len() >= 1024 * 1024 {
                    break;
                }
            }
            buf.len()
        });
        write_with_progress_deadline(
            &mut writer,
            &vec![b'y'; 1024 * 1024],
            std::time::Duration::from_millis(500),
        )
        .await
        .unwrap();
        assert_eq!(drain.await.unwrap(), 1024 * 1024);
    }

    #[test]
    fn frame_deadline_scales_with_length_at_min_rate() {
        // One chunk deadline of grace plus length / 1 MiB/s:
        // a control frame keeps ~the stall bound, the largest
        // stdio frame (100 MiB) bounds the stdin-lock hold to
        // ~130 s instead of 30 s per 64 KiB chunk.
        assert_eq!(
            frame_deadline(0, SEND_PROGRESS_DEADLINE),
            std::time::Duration::from_secs(30)
        );
        assert_eq!(
            frame_deadline(1024, SEND_PROGRESS_DEADLINE),
            std::time::Duration::from_secs(30)
                + std::time::Duration::from_micros(1024 * 1_000_000 / (1024 * 1024))
        );
        assert_eq!(
            frame_deadline(1024 * 1024, SEND_PROGRESS_DEADLINE),
            std::time::Duration::from_secs(31)
        );
        assert_eq!(
            frame_deadline(100 * 1024 * 1024, SEND_PROGRESS_DEADLINE),
            std::time::Duration::from_secs(130)
        );
    }

    #[tokio::test]
    async fn slow_drip_reader_trips_total_frame_deadline() {
        // The reader keeps draining — every 64 KiB chunk
        // would finish well inside a generous per-chunk
        // deadline — but far below the minimum rate. The
        // total frame deadline must trip and release the
        // (simulated) stdin lock instead of letting the drip
        // hold it for the whole transfer (~2.5 s here, hours
        // at production scale).
        let (mut writer, mut reader) = tokio::io::duplex(1024);
        let drain = tokio::spawn(async move {
            use tokio::io::AsyncReadExt as _;
            let mut chunk = [0u8; 1024];
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                match reader.read(&mut chunk).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
            }
        });
        let started = tokio::time::Instant::now();
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            write_with_frame_deadline(
                &mut writer,
                &vec![b'x'; 256 * 1024],
                // Per-chunk deadline the drip never trips.
                std::time::Duration::from_secs(2),
                std::time::Duration::from_millis(300),
            ),
        )
        .await
        .expect("slow drip must not hold the write past the frame deadline")
        .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
        assert!(
            err.to_string().contains("total frame deadline"),
            "slow drip must report the frame bound, not a stall: {err}"
        );
        assert!(
            started.elapsed() < std::time::Duration::from_millis(1500),
            "frame deadline tripped late: {:?}",
            started.elapsed()
        );
        drain.abort();
        // A reader draining above the minimum rate completes
        // a frame whose total transfer outlasts one chunk
        // deadline, inside the scaled frame budget.
        // 8 KiB per millisecond is ~8 MiB/s: above the
        // minimum rate, so the scaled frame budget admits it.
        let (mut writer, mut reader) = tokio::io::duplex(8192);
        let drain = tokio::spawn(async move {
            use tokio::io::AsyncReadExt as _;
            let mut buf = Vec::new();
            let mut chunk = [0u8; 8192];
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                match reader.read(&mut chunk).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => buf.extend_from_slice(&chunk[..n]),
                }
                if buf.len() >= 1024 * 1024 {
                    break;
                }
            }
            buf.len()
        });
        write_with_frame_deadline(
            &mut writer,
            &vec![b'y'; 1024 * 1024],
            std::time::Duration::from_millis(100),
            std::time::Duration::from_secs(2),
        )
        .await
        .unwrap();
        assert_eq!(drain.await.unwrap(), 1024 * 1024);
    }

    #[test]
    fn write_guard_poisons_only_when_armed() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let hits = std::sync::Arc::new(AtomicUsize::new(0));
        // Armed drop (abort mid-write): poison closure runs.
        let h = hits.clone();
        drop(WriteGuard::armed(move || {
            h.fetch_add(1, Ordering::SeqCst);
        }));
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        // Disarmed (frame landed whole): no poison.
        let h = hits.clone();
        let mut guard = WriteGuard::armed(move || {
            h.fetch_add(1, Ordering::SeqCst);
        });
        guard.disarm();
        drop(guard);
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn spawn_guard_drop_group_kills_grandchildren() {
        // Readiness abort path: dropping the guard (not
        // into_child) must kill the whole group, not just
        // the leader kill_on_drop would reach.
        let sh = find_binary("sh").expect("sh on PATH");
        let dir = tempfile::tempdir().unwrap();
        let pidfile = dir.path().join("grandchild.pid");
        let script = format!("sleep 30 & echo $! > {}; sleep 30", pidfile.display());
        let mut cmd = Command::new(&sh);
        cmd.args(["-c", &script])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());
        configure_provider_child(&mut cmd);
        let guard = SpawnGuard::new(cmd.spawn().unwrap());
        let grandchild = wait_pidfile(&pidfile).await;
        drop(guard);
        assert_pid_dead(grandchild, "spawn guard drop").await;
    }

    #[tokio::test]
    async fn one_shot_abort_group_kills_grandchildren() {
        // Aborting the run future (caller timeout / task
        // abort) drops the bare child handle: kill_on_drop
        // reaches only the leader. The SpawnGuard must
        // group-kill so the grandchild never runs.
        let sh = find_binary("sh").expect("sh on PATH");
        let dir = tempfile::tempdir().unwrap();
        let pidfile = dir.path().join("grandchild.pid");
        let script = format!("sleep 30 & echo $! > {}; sleep 30", pidfile.display());
        let task = tokio::spawn(async move {
            run_one_shot(
                &sh,
                &["-c".to_string(), script],
                Path::new("/tmp"),
                &HashMap::new(),
                "",
                &std::sync::atomic::AtomicBool::new(false),
                |_| {},
            )
            .await
        });
        let grandchild = wait_pidfile(&pidfile).await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_pid_dead(grandchild, "one-shot abort").await;
    }

    #[tokio::test]
    async fn spawn_guard_drop_aborts_tracked_tasks_and_disarm_spares_group() {
        let sh = find_binary("sh").expect("sh on PATH");
        // Tracked helper tasks abort on guard drop instead
        // of detaching against the dead child's pipes.
        let mut cmd = Command::new(&sh);
        cmd.args(["-c", "sleep 30"])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());
        configure_provider_child(&mut cmd);
        let mut guard = SpawnGuard::new(cmd.spawn().unwrap());
        let helper = tokio::spawn(std::future::pending::<()>());
        guard.track(&helper);
        drop(guard);
        assert!(helper.await.unwrap_err().is_cancelled());
        // Disarmed after wait: the leader was reaped, its
        // pgid may be reused, so drop must not group-kill.
        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join("grandchild-ran");
        let script = format!("(sleep 1; touch {}) & exit 0", marker.display());
        let mut cmd = Command::new(&sh);
        cmd.args(["-c", &script])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());
        configure_provider_child(&mut cmd);
        let mut guard = SpawnGuard::new(cmd.spawn().unwrap());
        assert!(guard.child_mut().wait().await.unwrap().success());
        guard.disarm_kill();
        drop(guard);
        wait_marker(&marker, "disarmed guard still group-killed").await;
    }

    #[test]
    fn temp_file_guard_drop_removes_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mcp-config.json");
        std::fs::write(&path, "{}").unwrap();
        let guard = TempFileGuard::new(path.clone());
        assert_eq!(guard.path(), path);
        assert!(path.exists());
        drop(guard);
        assert!(!path.exists(), "temp file survived guard drop");
        // Slot overwrite (interactive respawn publish) drops
        // the previous guard and removes its file.
        let first = dir.path().join("first.json");
        let second = dir.path().join("second.json");
        std::fs::write(&first, "{}").unwrap();
        std::fs::write(&second, "{}").unwrap();
        let mut slot = Some(TempFileGuard::new(first.clone()));
        assert!(slot.is_some() && first.exists());
        slot = Some(TempFileGuard::new(second.clone()));
        assert!(!first.exists() && second.exists());
        drop(slot.take());
        assert!(!second.exists());
    }

    #[tokio::test]
    async fn one_shot_dense_line_refused_and_child_killed() {
        // A number-dense stdout line whose parse expansion
        // does not fit the budget is refused in the reader:
        // `on_line` never sees it (its parse was never
        // admitted) and the child group is killed like an
        // oversize line, grandchild included.
        let sh = find_binary("sh").expect("sh on PATH");
        let dir = tempfile::tempdir().unwrap();
        let pidfile = dir.path().join("grandchild.pid");
        let budget = agents_core::parse_budget::ParseBudget::new(256 * 1024);
        let mut lines = Vec::new();
        let script = format!(
            "sleep 30 & echo $! > {}; python3 -c 'import json,sys; print(json.dumps([0]*8000), flush=True)'; sleep 30",
            pidfile.display()
        );
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            run_one_shot_with_exit_grace(
                &sh,
                &["-c".to_string(), script],
                Path::new("/tmp"),
                &HashMap::new(),
                "",
                &std::sync::atomic::AtomicBool::new(false),
                std::time::Duration::from_secs(5),
                budget.clone(),
                |line| lines.push(line),
            ),
        )
        .await
        .expect("dense refusal must not hang")
        .unwrap_err();
        assert!(err.to_string().contains("parse expansion"), "{err}");
        assert!(lines.is_empty(), "refused line reached on_line");
        assert_eq!(budget.used_bytes(), 0);
        let grandchild = wait_pidfile(&pidfile).await;
        assert_pid_dead(grandchild, "refusal kill").await;
        // A string-heavy line of larger raw size fits the same
        // budget and reaches on_line (guard held across the
        // callback, released after).
        let mut lines = Vec::new();
        let status = run_one_shot_with_exit_grace(
            &sh,
            &[
                "-c".to_string(),
                r#"python3 -c 'import json; print(json.dumps({"pad": "x"*65536}))'"#.to_string(),
            ],
            Path::new("/tmp"),
            &HashMap::new(),
            "",
            &std::sync::atomic::AtomicBool::new(false),
            std::time::Duration::from_secs(5),
            budget.clone(),
            |line| lines.push(line),
        )
        .await
        .unwrap();
        assert!(status.success());
        assert_eq!(lines.len(), 1);
        assert!(lines[0].len() > 64 * 1024);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn pid_is_alive_rejects_non_pids() {
        // 0 is our own process group to kill(2) and values
        // past i32::MAX wrap negative (another process
        // group); neither is a live owner pid.
        assert!(!pid_is_alive(0));
        assert!(!pid_is_alive(i32::MAX as u32 + 1));
        assert!(!pid_is_alive(u32::MAX));
        #[cfg(unix)]
        assert!(pid_is_alive(std::process::id()));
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
        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join("started");
        let prompt = "x".repeat(300_000);
        let cancelled = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        // Marker-cancel instead of a fixed sleep: cancel
        // only once the child is provably running (and not
        // reading stdin, so the large prompt write blocks).
        let task = {
            let sh = sh.clone();
            let cancelled = cancelled.clone();
            let script = format!("touch {}; sleep 30", marker.display());
            tokio::spawn(async move {
                run_one_shot(
                    &sh,
                    &["-c".to_string(), script],
                    Path::new("/tmp"),
                    &HashMap::new(),
                    &prompt,
                    &cancelled,
                    |_| {},
                )
                .await
            })
        };
        wait_marker(&marker, "blocked-stdin child started").await;
        cancelled.store(true, std::sync::atomic::Ordering::SeqCst);
        let result = tokio::time::timeout(std::time::Duration::from_secs(10), task)
            .await
            .expect("interrupt unreachable during blocked stdin write")
            .unwrap();
        assert!(result.unwrap_err().to_string().contains("interrupted"));
    }

    #[tokio::test]
    async fn one_shot_interrupt_kills_child_and_grandchild() {
        let sh = find_binary("sh").expect("sh on PATH");
        let dir = tempfile::tempdir().unwrap();
        let pidfile = dir.path().join("grandchild.pid");
        let cancelled = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let script = format!("sleep 30 & echo $! > {}; sleep 30", pidfile.display());
        let task = {
            let sh = sh.clone();
            let cancelled = cancelled.clone();
            tokio::spawn(async move {
                run_one_shot(
                    &sh,
                    &["-c".to_string(), script],
                    Path::new("/tmp"),
                    &HashMap::new(),
                    "",
                    &cancelled,
                    |_| {},
                )
                .await
            })
        };
        let grandchild = wait_pidfile(&pidfile).await;
        cancelled.store(true, std::sync::atomic::Ordering::SeqCst);
        let result = tokio::time::timeout(std::time::Duration::from_secs(10), task)
            .await
            .expect("interrupt did not stop the child")
            .unwrap();
        assert!(result.is_err());
        assert_pid_dead(grandchild, "interrupt group kill").await;
    }

    #[tokio::test]
    async fn one_shot_strips_inherited_secrets_but_explicit_env_wins() {
        let sh = find_binary("sh").expect("sh on PATH");
        // Inherited daemon/operator secrets must not reach the
        // child; an explicitly configured entry still wins.
        // No process-global set_var (parallel tests share the
        // env and remove each other's plants): the strip
        // records unconditional removals on the command.
        let mut probe = Command::new(&sh);
        strip_child_secret_env(&mut probe);
        for key in ["PASEO_PASSWORD", "GH_TOKEN"] {
            assert!(
                probe
                    .as_std()
                    .get_envs()
                    .any(|(k, v)| k == key && v.is_none()),
                "{key} removal not recorded"
            );
        }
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
        inherited_result.unwrap();
        explicit_result.unwrap();
        assert_eq!(inherited, vec!["paseo=absent gh=absent"]);
        assert_eq!(explicit, vec!["paseo=absent gh=explicit"]);
    }

    #[tokio::test]
    async fn one_shot_invalid_utf8_stderr_keeps_draining() {
        // Invalid UTF-8 stderr lines must not stop the drain:
        // a flood past the pipe buffer would deadlock the child
        // and lose the real error tail after it.
        let sh = find_binary("sh").expect("sh on PATH");
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            run_one_shot(
                &sh,
                &[
                    "-c".to_string(),
                    r#"python3 -c 'import sys; [sys.stderr.buffer.write(b"\xff\xfe bad\n") for _ in range(20000)]; sys.stderr.write("real-error\n")'; exit 3"#
                        .to_string(),
                ],
                Path::new("/tmp"),
                &HashMap::new(),
                "",
                &std::sync::atomic::AtomicBool::new(false),
                |_| {},
            ),
        )
        .await
        .expect("invalid utf-8 stderr flood deadlocked")
        .unwrap_err();
        assert!(err.to_string().contains("real-error"), "{err}");
    }

    #[tokio::test]
    async fn one_shot_post_exit_backlog_drained_not_dropped() {
        // Leader exits with a queued backlog behind a slow
        // consumer and a grandchild holding stdout (no EOF):
        // the old 200ms cutoff dropped the queue and reported
        // exit 0. The bounded drain must deliver every line.
        let sh = find_binary("sh").expect("sh on PATH");
        let mut lines = Vec::new();
        let status = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            run_one_shot(
                &sh,
                &[
                    "-c".to_string(),
                    "(sleep 5) & python3 -c 'for i in range(200): print(i, flush=True)'; exit 0"
                        .to_string(),
                ],
                Path::new("/tmp"),
                &HashMap::new(),
                "",
                &std::sync::atomic::AtomicBool::new(false),
                |line| {
                    std::thread::sleep(std::time::Duration::from_millis(5));
                    lines.push(line);
                },
            ),
        )
        .await
        .expect("post-exit drain hung")
        .unwrap();
        assert!(status.success());
        assert_eq!(lines.len(), 200, "queued backlog dropped after exit");
        assert_eq!(lines.last().map(String::as_str), Some("199"));
    }

    #[tokio::test]
    async fn one_shot_post_exit_flood_past_drain_bound_fails_and_kills_group() {
        // A grandchild still producing past the bounded drain
        // fails the turn and is group-killed, instead of the
        // backlog being dropped behind a fake success.
        let sh = find_binary("sh").expect("sh on PATH");
        let dir = tempfile::tempdir().unwrap();
        let pidfile = dir.path().join("grandchild.pid");
        let marker = dir.path().join("grandchild-survived");
        let script = format!(
            "(python3 -c \"for i in range(1000000): print('x'*100, flush=True)\"; touch {}) & echo $! > {}; exit 0",
            marker.display(),
            pidfile.display()
        );
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            run_one_shot_inner(
                &sh,
                &["-c".to_string(), script],
                Path::new("/tmp"),
                &HashMap::new(),
                "",
                &std::sync::atomic::AtomicBool::new(false),
                std::time::Duration::from_secs(5),
                agents_core::parse_budget::shared_parse_budget(),
                std::time::Duration::from_secs(5),
                1024,
                |_| {},
            ),
        )
        .await
        .expect("post-exit flood hung")
        .unwrap_err();
        assert!(err.to_string().contains("bounded drain"), "{err}");
        let grandchild = wait_pidfile(&pidfile).await;
        assert_pid_dead(grandchild, "drain kill").await;
        assert!(!marker.exists(), "flooding grandchild survived drain kill");
    }

    #[tokio::test]
    async fn one_shot_prompt_writer_epipe_surfaces_not_fake_success() {
        // Child exits 0 without reading stdin: a prompt past
        // the pipe buffer EPIPEs in the writer, and that must
        // fail the turn even though stdout/exit look clean.
        let sh = find_binary("sh").expect("sh on PATH");
        let prompt = "x".repeat(300_000);
        let mut lines = Vec::new();
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            run_one_shot(
                &sh,
                &["-c".to_string(), "echo done; exit 0".to_string()],
                Path::new("/tmp"),
                &HashMap::new(),
                &prompt,
                &std::sync::atomic::AtomicBool::new(false),
                |line| lines.push(line),
            ),
        )
        .await
        .expect("writer EPIPE path hung")
        .unwrap_err();
        assert_eq!(lines, vec!["done"]);
        assert!(
            err.to_string().contains("failed to deliver prompt"),
            "{err}"
        );
        // Grandchild holding stdin: writer still blocked after
        // the leader exits 0 — also not a delivered prompt.
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            run_one_shot(
                &sh,
                &["-c".to_string(), "(sleep 5) & exit 0".to_string()],
                Path::new("/tmp"),
                &HashMap::new(),
                &prompt,
                &std::sync::atomic::AtomicBool::new(false),
                |_| {},
            ),
        )
        .await
        .expect("blocked writer path hung")
        .unwrap_err();
        assert!(
            err.to_string().contains("failed to deliver prompt"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn one_shot_stdout_eof_without_exit_is_bounded_and_cancelable() {
        // Child closes stdout but keeps running: the exit wait
        // is bounded (kill past grace) and cancel is honoured
        // during it, instead of hanging forever.
        let sh = find_binary("sh").expect("sh on PATH");
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            run_one_shot_with_exit_grace(
                &sh,
                &["-c".to_string(), "exec 1>&-; sleep 30".to_string()],
                Path::new("/tmp"),
                &HashMap::new(),
                "",
                &std::sync::atomic::AtomicBool::new(false),
                std::time::Duration::from_millis(300),
                agents_core::parse_budget::shared_parse_budget(),
                |_| {},
            ),
        )
        .await
        .expect("stdout EOF wait hung")
        .unwrap_err();
        assert!(err.to_string().contains("did not exit"), "{err}");

        // Marker-cancel: cancel once the child is provably
        // running with stdout closed, not after a fixed
        // sleep that load can outrun.
        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join("started");
        let cancelled = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let task = {
            let sh = sh.clone();
            let cancelled = cancelled.clone();
            let script = format!("touch {}; exec 1>&-; sleep 30", marker.display());
            tokio::spawn(async move {
                run_one_shot(
                    &sh,
                    &["-c".to_string(), script],
                    Path::new("/tmp"),
                    &HashMap::new(),
                    "",
                    &cancelled,
                    |_| {},
                )
                .await
            })
        };
        wait_marker(&marker, "stdout-closed child started").await;
        cancelled.store(true, std::sync::atomic::Ordering::SeqCst);
        let err = tokio::time::timeout(std::time::Duration::from_secs(10), task)
            .await
            .expect("cancel during exit wait hung")
            .unwrap()
            .unwrap_err();
        assert!(err.to_string().contains("interrupted"), "{err}");
    }

    #[tokio::test]
    async fn one_shot_grandchild_stderr_does_not_hang_tail() {
        // Grandchild inherits stderr and outlives the child:
        // the tail wait is bounded instead of awaiting EOF on
        // the grandchild's lifetime.
        let sh = find_binary("sh").expect("sh on PATH");
        let started = std::time::Instant::now();
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            run_one_shot(
                &sh,
                &[
                    "-c".to_string(),
                    "(sleep 5; echo late >&2) & echo early-error >&2; exit 3".to_string(),
                ],
                Path::new("/tmp"),
                &HashMap::new(),
                "",
                &std::sync::atomic::AtomicBool::new(false),
                |_| {},
            ),
        )
        .await
        .expect("grandchild stderr hung the tail")
        .unwrap_err();
        assert!(started.elapsed() < std::time::Duration::from_secs(4));
        assert!(err.to_string().contains("status"), "{err}");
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

#[cfg(test)]
mod path_tests {
    use super::*;

    #[test]
    fn launch_env_sanitizes_relative_path_entries() {
        let env = launch_env(&[("PATH".to_string(), ".:relative::/usr/bin".to_string())].into());
        assert_eq!(env["PATH"], "/usr/bin");
        let env = launch_env(&[("PATH".to_string(), ".".to_string())].into());
        assert_eq!(env["PATH"], "/usr/bin:/bin");
    }

    #[test]
    fn configure_provider_child_sanitizes_explicit_path() {
        let mut cmd = Command::new("/bin/true");
        cmd.env("PATH", ".:/opt/bin:relative");
        configure_provider_child(&mut cmd);
        let path = cmd
            .as_std()
            .get_envs()
            .find(|(key, _)| *key == "PATH")
            .and_then(|(_, value)| value)
            .unwrap()
            .to_string_lossy()
            .into_owned();
        assert_eq!(path, "/opt/bin");
    }

    #[tokio::test]
    async fn one_shot_invalid_utf8_stdout_fails_turn_not_fake_success() {
        let sh = find_binary("sh").expect("sh on PATH");
        let err = run_one_shot(
            &sh,
            &["-c".to_string(), "printf '\\377\\n'; exit 0".to_string()],
            Path::new("/tmp"),
            &HashMap::new(),
            "",
            &std::sync::atomic::AtomicBool::new(false),
            |_| {},
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("stdout read failed"), "{err}");
    }
}
