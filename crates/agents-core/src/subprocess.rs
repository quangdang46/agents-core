//! Bounded synchronous subprocess runner shared by forge CLIs,
//! workspace git, and plugin git installs.
//!
//! Every child gets: stdin null (explicit, not `Command::output`'s
//! implicit close), stdout/stderr drained concurrently with stored
//! caps (excess discarded so a chatty child cannot deadlock on a
//! full pipe or exhaust memory), a wall-clock timeout that kills
//! the whole process group on Unix (checkout/clone grandchildren
//! included), an optional [`CancelToken`] checked before spawn,
//! while queueing for a git permit, and in the wait loop (same
//! group kill), and daemon secret env stripped (the child's own
//! CLI token may be kept explicitly, e.g. `GH_TOKEN` for `gh`).
//! Cancellation stops the local CLI process only: a request the
//! CLI already sent to a forge may still land there.

use std::io::Read;
use std::path::PathBuf;
use std::process::{Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Cooperative cancellation for a bounded command. Clones share
/// one flag: the owner (e.g. an async RPC future) cancels, the
/// blocking runner thread observes it before spawn, while
/// waiting for a git permit, and in its wait loop, then kills
/// and reaps the child's process group. Killing stops the
/// local CLI only; work it already handed to a remote forge is
/// not recalled or rolled back.
#[derive(Debug, Clone, Default)]
pub struct CancelToken(Arc<AtomicBool>);

impl CancelToken {
    pub fn new() -> Self {
        CancelToken(Arc::new(AtomicBool::new(false)))
    }

    pub fn cancel(&self) {
        self.0.store(true, Ordering::SeqCst);
    }

    pub fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

/// RAII guard: dropping it cancels the token unless disarmed.
/// An async future holding this across a `spawn_blocking` await
/// turns abort/drop (disconnect, eviction) into cancellation of
/// the blocking child, which a started blocking task otherwise
/// cannot be recalled from; disarm once the blocking work has
/// completed normally so a late drop cancels nothing.
pub struct CancelOnDrop {
    token: Option<CancelToken>,
}

impl CancelOnDrop {
    pub fn new(token: CancelToken) -> Self {
        CancelOnDrop { token: Some(token) }
    }

    pub fn disarm(&mut self) {
        self.token = None;
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if let Some(token) = &self.token {
            token.cancel();
        }
    }
}

/// Spawn a tokio child, retrying briefly on ETXTBSY ("Text file
/// busy", os error 26). A just-written executable (provider update,
/// freshly installed plugin, test mock) can be held open for writing
/// by an inherited fd in a sibling process; the file becomes
/// exec-able once that fd closes. Bounded: 50 x 10ms. The command is
/// rebuilt per attempt because a failed spawn consumes it.
pub async fn spawn_retrying_etxtbsy(
    mut build: impl FnMut() -> tokio::process::Command,
) -> std::io::Result<tokio::process::Child> {
    let mut attempt = 0;
    loop {
        match build().spawn() {
            Ok(child) => return Ok(child),
            Err(e) if e.raw_os_error() == Some(26) && attempt < 50 => {
                attempt += 1;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(e) => return Err(e),
        }
    }
}

/// Make a child die with this process on Linux
/// (`PR_SET_PDEATHSIG` + SIGKILL): `kill_on_drop` and process
/// groups only help while the daemon lives to run them, so a
/// SIGKILLed daemon used to orphan provider/plugin/ssh
/// children in the workspace. The pre-exec hook re-checks the
/// parent pid after arming, closing the race where the parent
/// dies between fork and `prctl` (the child then kills itself
/// instead of running parentless). No-op off Linux.
///
/// Only for children that must not outlive the daemon — never
/// for deliberately detached workers. Note the signal is tied
/// to the spawning thread: spawn from a long-lived thread
/// (tokio worker, or the thread running a bounded command to
/// completion), not a pool thread that may retire while the
/// child runs. Grandchildren are not covered; the child's own
/// process group remains the teardown path while we live.
pub fn die_with_parent(cmd: &mut tokio::process::Command) {
    #[cfg(target_os = "linux")]
    {
        let parent = std::process::id() as i32;
        // SAFETY: pre_exec runs in the forked child before exec;
        // prctl/getppid/kill are async-signal-safe, and the
        // closure captures only a pid.
        unsafe {
            cmd.pre_exec(move || {
                if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                if libc::getppid() != parent {
                    libc::kill(libc::getpid(), libc::SIGKILL);
                }
                Ok(())
            });
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = cmd;
    }
}

/// SIGKILL a tokio child's whole process group (Unix; the
/// child must have been spawned with `process_group(0)`),
/// falling back to the leader alone elsewhere. Does not reap:
/// callers `wait`/`kill().await` after.
pub fn kill_tokio_child_group(child: &mut tokio::process::Child) {
    #[cfg(unix)]
    if let Some(pid) = child.id() {
        // SAFETY: pid is our spawned child and group leader;
        // negative pid targets its group.
        unsafe {
            libc::kill(-(pid as i32), libc::SIGKILL);
        }
    }
    let _ = child.start_kill();
}

/// [`die_with_parent`] for a std child (the bounded runner).
pub fn die_with_parent_std(cmd: &mut Command) {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::process::CommandExt;
        let parent = std::process::id() as i32;
        // SAFETY: see `die_with_parent`.
        unsafe {
            cmd.pre_exec(move || {
                if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                if libc::getppid() != parent {
                    libc::kill(libc::getpid(), libc::SIGKILL);
                }
                Ok(())
            });
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = cmd;
    }
}

/// Resolve a trusted program without letting a workspace cwd or a
/// relative/empty `PATH` entry choose the binary. Bare names scan
/// only absolute `PATH` entries; slash paths are canonicalized
/// against the *daemon* cwd at resolve time (never re-resolved
/// against a later child cwd). Requires regular file + exec bit.
pub fn resolve_trusted_program(name: &str) -> Option<PathBuf> {
    fn executable(path: &std::path::Path) -> bool {
        if !path.is_file() {
            return false;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::metadata(path)
                .map(|m| m.permissions().mode() & 0o111 != 0)
                .unwrap_or(false)
        }
        #[cfg(not(unix))]
        {
            true
        }
    }
    let path = std::path::Path::new(name);
    if name.contains('/') || name.contains(std::path::MAIN_SEPARATOR) {
        let canon = std::fs::canonicalize(path).ok()?;
        return executable(&canon).then_some(canon);
    }
    for dir in trusted_path_dirs_from(std::env::var_os("PATH").as_deref()) {
        let candidate = dir.join(name);
        if executable(&candidate) {
            // Not canonicalized: multicall binaries (git wrappers)
            // dispatch on argv[0] basename.
            return Some(candidate);
        }
    }
    None
}

/// Absolute `PATH` entries from `path_var`; when none survive
/// (unset, empty, or relative-only `PATH` — a daemon started
/// from a stripped environment), the system default
/// `/usr/bin:/bin` on Unix. Resolution and the child `PATH`
/// share this list, so a binary the child `PATH` advertises is
/// one the parent could have resolved, and vice versa.
fn trusted_path_dirs_from(path_var: Option<&std::ffi::OsStr>) -> Vec<PathBuf> {
    let dirs: Vec<PathBuf> = path_var
        .map(|v| {
            std::env::split_paths(v)
                .filter(|d| d.is_absolute())
                .collect()
        })
        .unwrap_or_default();
    if dirs.is_empty() {
        #[cfg(unix)]
        return vec![PathBuf::from("/usr/bin"), PathBuf::from("/bin")];
        #[cfg(not(unix))]
        return dirs;
    }
    dirs
}

pub fn sanitized_path_from(path_var: Option<&std::ffi::OsStr>) -> String {
    trusted_path_dirs_from(path_var)
        .iter()
        .map(|d| d.to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join(":")
}

/// `PATH` with empty/relative entries dropped, for trusted
/// children whose grandchildren resolve helpers by name. Never
/// empty on Unix: an empty child `PATH` makes helper lookup
/// fall back to implementation-defined defaults (execvp's
/// confstr path, or the cwd on some libcs), so a stripped
/// daemon `PATH` yields `/usr/bin:/bin` instead.
pub fn sanitized_path() -> String {
    sanitized_path_from(std::env::var_os("PATH").as_deref())
}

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
    pub keep_secret_keys: Vec<&'static str>,
    pub env_set: Vec<(String, String)>,
    /// Git process lane (`docs/data-model.md` git limits); only
    /// consulted when `program == "git"`. `None` inherits the
    /// thread-local lane set by [`with_git_priority`], else Normal.
    pub git_priority: Option<GitPriority>,
    /// Cancellation checked before spawn, while queueing for a
    /// git permit, and in the wait loop (group kill + reap).
    pub cancel: Option<CancelToken>,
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
            keep_secret_keys: Vec::new(),
            env_set: Vec::new(),
            git_priority: None,
            cancel: None,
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
    /// A bounded queue (the git process limiter) is full; the
    /// command was refused immediately instead of queueing.
    Overloaded(String),
    /// The command's [`CancelToken`] was cancelled: before
    /// spawn (nothing ran), while queueing for a git permit
    /// (nothing ran), or mid-run (process group killed and
    /// reaped; a remote request already sent may still land).
    Cancelled,
    Io(std::io::Error),
}

impl std::fmt::Display for BoundedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BoundedError::Spawn(e) => write!(f, "spawn: {e}"),
            BoundedError::Timeout(d) => write!(f, "timed out after {}s", d.as_secs()),
            BoundedError::Overloaded(message) => write!(f, "{message}"),
            BoundedError::Cancelled => write!(f, "cancelled"),
            BoundedError::Io(e) => write!(f, "{e}"),
        }
    }
}

/// One pipe drain thread plus its incrementally-updated output.
/// The thread is detached on purpose: a grandchild that inherits
/// the pipe (backgrounded, or `setsid`-detached out of the killed
/// process group) can hold it open long after the child exits,
/// and joining the thread would block past the deadline. The
/// shared snapshot lets [`DrainHandle::collect`] return what was
/// read by the drain deadline and leave the thread to finish
/// (bounded by the stored cap) whenever the pipe finally closes.
struct DrainShared {
    stored: Vec<u8>,
    truncated: bool,
    /// Set when the handle is collected/dropped before EOF:
    /// the drain thread must stop and release `stored` instead
    /// of reading (and pinning the cap) for the detached
    /// grandchild's whole lifetime.
    abandoned: bool,
}

struct DrainHandle {
    shared: std::sync::Arc<std::sync::Mutex<DrainShared>>,
    done: std::sync::mpsc::Receiver<()>,
}

impl DrainHandle {
    fn abandon(&self) {
        if let Ok(mut guard) = self.shared.lock() {
            guard.abandoned = true;
            guard.stored.clear();
            guard.stored.shrink_to_fit();
        }
    }

    /// Wait for pipe EOF until `deadline`, then snapshot whatever
    /// arrived. A snapshot taken before EOF is marked truncated:
    /// output may still be in flight from a detached grandchild.
    /// Either way the drain is abandoned afterwards: the thread
    /// exits on its next poll tick and frees the stored buffer.
    fn collect(self, deadline: Instant) -> (Vec<u8>, bool) {
        let finished = match deadline.checked_duration_since(Instant::now()) {
            Some(wait) => self.done.recv_timeout(wait).is_ok(),
            None => self.done.try_recv().is_ok(),
        };
        let snapshot = self
            .shared
            .lock()
            .map(|guard| (guard.stored.clone(), guard.truncated))
            .unwrap_or_default();
        self.abandon();
        (snapshot.0, snapshot.1 || !finished)
    }
}

impl Drop for DrainHandle {
    fn drop(&mut self) {
        // Timeout path drops the handles: same abandon, so the
        // detached drain thread is bounded, not leaked.
        self.abandon();
    }
}

#[cfg(not(unix))]
fn drain<R: Read + Send + 'static>(reader: R, cap: usize) -> DrainHandle {
    drain_inner(reader, cap, None)
}

#[cfg(unix)]
fn drain_pipe<R: Read + std::os::unix::io::AsRawFd + Send + 'static>(
    reader: R,
    cap: usize,
) -> DrainHandle {
    // Non-blocking + poll with a short tick: a blocking read on
    // a pipe a detached grandchild holds open (and never writes
    // to) would park the drain thread forever, abandon flag or
    // not. Polling bounds thread lifetime after abandon to one
    // tick.
    let fd = reader.as_raw_fd();
    unsafe {
        let flags = libc::fcntl(fd, libc::F_GETFL);
        if flags >= 0 {
            libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK);
        }
    }
    drain_inner(reader, cap, Some(fd))
}

fn drain_inner<R: Read + Send + 'static>(
    reader: R,
    cap: usize,
    poll_fd: Option<i32>,
) -> DrainHandle {
    let shared = std::sync::Arc::new(std::sync::Mutex::new(DrainShared {
        stored: Vec::new(),
        truncated: false,
        abandoned: false,
    }));
    let (done_tx, done) = std::sync::mpsc::channel();
    let thread_shared = shared.clone();
    std::thread::spawn(move || {
        let mut reader = reader;
        let mut buf = [0u8; 8192];
        loop {
            if thread_shared
                .lock()
                .map(|guard| guard.abandoned)
                .unwrap_or(true)
            {
                break;
            }
            #[cfg(unix)]
            if let Some(fd) = poll_fd {
                let mut pfd = libc::pollfd {
                    fd,
                    events: libc::POLLIN,
                    revents: 0,
                };
                let ready = unsafe { libc::poll(&mut pfd, 1, 100) };
                if ready == 0 {
                    continue;
                }
                if ready < 0 {
                    break;
                }
            }
            match reader.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    if let Ok(mut guard) = thread_shared.lock() {
                        if guard.abandoned {
                            break;
                        }
                        let room = cap.saturating_sub(guard.stored.len());
                        if room >= n {
                            guard.stored.extend_from_slice(&buf[..n]);
                        } else {
                            guard.stored.extend_from_slice(&buf[..room]);
                            guard.truncated = true;
                        }
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
                Err(_) => break,
            }
        }
        if let Ok(mut guard) = thread_shared.lock() {
            if guard.abandoned {
                guard.stored.clear();
                guard.stored.shrink_to_fit();
            }
        }
        let _ = done_tx.send(());
    });
    DrainHandle { shared, done }
}

/// How long pipe drains may lag the child's exit before their
/// snapshot is taken anyway (detached-grandchild pipe). Also
/// capped by the command deadline in `run_bounded`, so total
/// runtime stays within timeout + this grace at the outside.
const DRAIN_GRACE: Duration = Duration::from_secs(1);

/// Git command lane, drained high → normal → background
/// (`docs/data-model.md` "Git process limits").
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum GitPriority {
    High = 0,
    Normal = 1,
    Background = 2,
}

thread_local! {
    static GIT_PRIORITY: std::cell::Cell<Option<GitPriority>> =
        const { std::cell::Cell::new(None) };
}

/// Run `f` with git commands on this thread queued in `priority`
/// lane (the `runWithGitCommandPriority` shape). Restores the
/// previous lane afterwards, including on panic.
pub fn with_git_priority<T>(priority: GitPriority, f: impl FnOnce() -> T) -> T {
    struct Restore(Option<GitPriority>);
    impl Drop for Restore {
        fn drop(&mut self) {
            GIT_PRIORITY.with(|c| c.set(self.0));
        }
    }
    let _restore = Restore(GIT_PRIORITY.with(|c| c.replace(Some(priority))));
    f()
}

struct GitLimiterState {
    limits: (u32, u32), // (starts per second, concurrency)
    running: u32,
    starts: std::collections::VecDeque<Instant>,
    next_ticket: u64,
    /// One FIFO queue per lane (high, normal, background).
    /// Eligibility is a head-of-lane check, never a scan of
    /// every waiter: a waiter may run only at the head of its
    /// lane with every higher lane empty.
    lanes: [std::collections::VecDeque<(u64, std::thread::Thread)>; 3],
    /// Waiters still queued (tombstones below excluded); the
    /// waiter cap counts these.
    live_waiters: usize,
    /// Tickets of non-head waiters that left (cancel/timeout).
    /// Removing from the middle of a lane would be O(lane);
    /// a tombstone is O(1) and is popped when it reaches the
    /// head. Compacted once tombstones outnumber live waiters
    /// so a stuck head cannot accumulate them without bound.
    dead: std::collections::HashSet<u64>,
    /// Targeted wakeups sent; tests pin that only the head
    /// is woken, and only when a slot may have opened.
    #[cfg(test)]
    head_notifications: usize,
}

struct GitLimiter {
    state: std::sync::Mutex<GitLimiterState>,
    waiter_cap: usize,
}

/// Hard ceiling for either git limit. An env/persisted value
/// above this (including one that would wrap a `u32` cast to
/// zero and deadlock every git command) clamps instead of
/// being honored or wrapping.
const MAX_GIT_LIMIT: u64 = 4096;
/// Commands queued for a git permit. Past this, new commands
/// fail fast ([`BoundedError::Overloaded`]) instead of piling
/// up unbounded waiter threads behind a saturated limiter.
const MAX_GIT_WAITERS: usize = 1024;

fn clamp_git_limit(value: Option<u64>, default: u64) -> u32 {
    value.unwrap_or(default).clamp(1, MAX_GIT_LIMIT) as u32
}

fn resolve_limits(persisted: Option<(u32, u32)>) -> (u32, u32) {
    let policy = agents_git::git_process_policy::resolve_git_process_policy(
        agents_config::env_alias::var("GIT_MAX_PROCESSES_PER_SECOND").as_deref(),
        agents_config::env_alias::var("GIT_MAX_PROCESS_CONCURRENCY").as_deref(),
        agents_config::env_alias::var("GIT_CONCURRENCY").as_deref(),
        persisted.map(|(rate, _)| rate as i64),
        persisted.map(|(_, conc)| conc as i64),
    );
    (
        clamp_git_limit(policy["maxProcessesPerSecond"].as_u64(), 64),
        clamp_git_limit(policy["maxProcessConcurrency"].as_u64(), 8),
    )
}

impl GitLimiterState {
    /// Pop tombstoned heads. Each entry is popped once, so
    /// this is amortized O(1) per waiter.
    fn clean_heads(&mut self) {
        for lane in &mut self.lanes {
            while lane
                .front()
                .is_some_and(|(ticket, _)| self.dead.contains(ticket))
            {
                let (ticket, _) = lane.pop_front().unwrap();
                self.dead.remove(&ticket);
            }
        }
    }

    /// Lane position only: head of its lane (or, for a ticket
    /// not yet queued, an empty lane) with every higher lane
    /// empty. O(1): three lane heads, no waiter scan. FIFO
    /// within a lane and lane priority both fall out of this.
    fn at_head(&mut self, priority: GitPriority, ticket: Option<u64>) -> bool {
        self.clean_heads();
        let lane = priority as usize;
        if self.lanes[..lane].iter().any(|higher| !higher.is_empty()) {
            return false;
        }
        match ticket {
            Some(ticket) => self.lanes[lane]
                .front()
                .is_some_and(|(head, _)| *head == ticket),
            None => self.lanes[lane].is_empty(),
        }
    }

    fn eligible(&mut self, priority: GitPriority, ticket: Option<u64>) -> bool {
        let (rate, concurrency) = self.limits;
        self.at_head(priority, ticket)
            && self.running < concurrency
            && (self.starts.len() as u32) < rate
    }

    /// Remove a queued waiter. Returns true when it held the
    /// head position, so the next waiter may now be eligible.
    fn leave(&mut self, priority: GitPriority, ticket: u64) -> bool {
        let was_head = self.at_head(priority, Some(ticket));
        let lane = &mut self.lanes[priority as usize];
        if lane.front().is_some_and(|(head, _)| *head == ticket) {
            lane.pop_front();
        } else {
            self.dead.insert(ticket);
            if self.dead.len() > 64 && self.dead.len() > self.live_waiters {
                for lane in &mut self.lanes {
                    lane.retain(|(queued, _)| !self.dead.contains(queued));
                }
                self.dead.clear();
            }
        }
        self.live_waiters = self.live_waiters.saturating_sub(1);
        was_head
    }

    /// Wake only the waiter that could run next: the head of
    /// the highest non-empty lane. Everyone else stays parked
    /// until they reach that position — no notify-all herd
    /// re-checking eligibility on every release.
    fn notify_head(&mut self) {
        self.clean_heads();
        if let Some((_, thread)) = self.lanes.iter().find_map(|lane| lane.front()) {
            #[cfg(test)]
            {
                self.head_notifications += 1;
            }
            thread.unpark();
        }
    }

    /// Wake the head when a concurrency slot is open. The
    /// rate window may still be full: the head then re-parks
    /// with a timer for the window instead of sleeping to its
    /// deadline (it may have queued as a non-head with no
    /// rate timer armed).
    fn notify_if_slot_open(&mut self) {
        if self.running < self.limits.1 {
            self.notify_head();
        }
    }
}

impl GitLimiter {
    fn new(limits: (u32, u32), waiter_cap: usize) -> Self {
        GitLimiter {
            state: std::sync::Mutex::new(GitLimiterState {
                limits,
                running: 0,
                starts: std::collections::VecDeque::new(),
                next_ticket: 0,
                lanes: Default::default(),
                live_waiters: 0,
                dead: std::collections::HashSet::new(),
                #[cfg(test)]
                head_notifications: 0,
            }),
            waiter_cap,
        }
    }

    fn acquire(
        self: &std::sync::Arc<Self>,
        priority: GitPriority,
        deadline: Instant,
        cancel: Option<&CancelToken>,
    ) -> Result<GitPermit, GitAcquireError> {
        fn prune_starts(state: &mut GitLimiterState, now: Instant) {
            while state
                .starts
                .front()
                .is_some_and(|t| now.duration_since(*t) >= Duration::from_secs(1))
            {
                state.starts.pop_front();
            }
        }
        if cancel.is_some_and(CancelToken::is_cancelled) {
            return Err(GitAcquireError::Cancelled);
        }
        let mut state = self.state.lock().unwrap();
        let ticket = state.next_ticket;
        // Fail fast on a full queue unless this command could
        // run immediately (a high-lane command overtaking queued
        // background waiters while a slot is free).
        prune_starts(&mut state, Instant::now());
        if state.live_waiters >= self.waiter_cap && !state.eligible(priority, None) {
            return Err(GitAcquireError::QueueFull);
        }
        state.next_ticket = state.next_ticket.wrapping_add(1);
        state.lanes[priority as usize].push_back((ticket, std::thread::current()));
        state.live_waiters += 1;
        loop {
            let now = Instant::now();
            if cancel.is_some_and(CancelToken::is_cancelled) {
                // Only a departing head can unblock the next
                // waiter; a non-head departure wakes nobody.
                if state.leave(priority, ticket) {
                    state.notify_if_slot_open();
                }
                return Err(GitAcquireError::Cancelled);
            }
            if now >= deadline {
                if state.leave(priority, ticket) {
                    state.notify_if_slot_open();
                }
                return Err(GitAcquireError::Timeout);
            }
            prune_starts(&mut state, now);
            if state.eligible(priority, Some(ticket)) {
                state.leave(priority, ticket);
                state.running += 1;
                state.starts.push_back(now);
                // Consuming the last slot wakes nobody; a slot
                // still open wakes only the next head (which
                // acquires, or arms its rate-window timer).
                state.notify_if_slot_open();
                return Ok(GitPermit {
                    limiter: self.clone(),
                });
            }
            // Park until woken as the eligible head, the
            // deadline, or — for the head alone — the oldest
            // start leaving the one-second rate window.
            // Non-heads arm no rate timer: becoming head with
            // a slot open notifies them to re-check/arm one.
            let mut wait = deadline.duration_since(now);
            let (rate, _) = state.limits;
            if state.at_head(priority, Some(ticket)) && (state.starts.len() as u32) >= rate {
                if let Some(oldest) = state.starts.front() {
                    wait = wait
                        .min(Duration::from_secs(1).saturating_sub(now.duration_since(*oldest)));
                }
            }
            if cancel.is_some() {
                // Poll the flag: a rate-window or deadline wait
                // can be long, and cancellation must not queue
                // behind it.
                wait = wait.min(Duration::from_millis(10));
            }
            let wait = wait.max(Duration::from_millis(1));
            // Release the lock before parking. A notify racing
            // this park sets the unpark token, so the park
            // returns at once and the loop re-checks; spurious
            // wakeups take the same path.
            drop(state);
            std::thread::park_timeout(wait);
            state = self.state.lock().unwrap();
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum GitAcquireError {
    Timeout,
    QueueFull,
    Cancelled,
}

fn git_limiter() -> &'static std::sync::Arc<GitLimiter> {
    static LIMITER: std::sync::OnceLock<std::sync::Arc<GitLimiter>> = std::sync::OnceLock::new();
    LIMITER
        .get_or_init(|| std::sync::Arc::new(GitLimiter::new(resolve_limits(None), MAX_GIT_WAITERS)))
}

/// Apply persisted `daemon.git` limits at core start. Environment
/// overrides still win (launch snapshot; reload is a restart).
pub fn configure_git_limits(max_processes_per_second: u32, max_process_concurrency: u32) {
    let limiter = git_limiter();
    let mut state = limiter.state.lock().unwrap();
    state.limits = resolve_limits(Some((max_processes_per_second, max_process_concurrency)));
    // Raised limits may open a slot; lowered ones wake nobody.
    state.notify_if_slot_open();
}

struct GitPermit {
    limiter: std::sync::Arc<GitLimiter>,
}
impl Drop for GitPermit {
    fn drop(&mut self) {
        let mut state = self.limiter.state.lock().unwrap();
        state.running = state.running.saturating_sub(1);
        // One slot opened: wake only the head that can take it.
        state.notify_if_slot_open();
    }
}

/// Queue for a git permit until `deadline` (the command's own
/// timeout, so queueing cannot stretch a call past it).
fn acquire_git_permit(
    priority: GitPriority,
    deadline: Instant,
    cancel: Option<&CancelToken>,
) -> Result<GitPermit, GitAcquireError> {
    git_limiter().acquire(priority, deadline, cancel)
}

/// Inherited `GIT_*` keys that redirect git's repository, config,
/// or execution. Stripped for git and forge CLIs (gh/glab/tea run
/// git as a grandchild, e.g. checkout in a caller-chosen cwd).
const GIT_ENV_STRIP: &[&str] = &[
    "GIT_DIR",
    "GIT_WORK_TREE",
    "GIT_COMMON_DIR",
    "GIT_INDEX_FILE",
    "GIT_OBJECT_DIRECTORY",
    "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    "GIT_NAMESPACE",
    "GIT_CONFIG",
    "GIT_CONFIG_COUNT",
    // Config-file selection: an inherited global/system path (or
    // NOSYSTEM) would replace the operator config the neutralize
    // overrides assume, hooks/fsmonitor included.
    "GIT_CONFIG_GLOBAL",
    "GIT_CONFIG_SYSTEM",
    "GIT_CONFIG_NOSYSTEM",
    // Execution redirection: helper/template lookup, proxy and
    // ssh-variant selection, attribute source.
    "GIT_EXEC_PATH",
    "GIT_TEMPLATE_DIR",
    "GIT_PROXY_COMMAND",
    "GIT_SSH_VARIANT",
    "GIT_ATTR_SOURCE",
    // Repository discovery: ceiling/discovery/prefix change
    // which repo (if any) a cwd resolves to.
    "GIT_CEILING_DIRECTORIES",
    "GIT_DISCOVERY_ACROSS_FILESYSTEM",
    "GIT_PREFIX",
    "GIT_SSH",
    "GIT_SSH_COMMAND",
    "GIT_ASKPASS",
    "GIT_EXTERNAL_DIFF",
    "GIT_PAGER",
    "GIT_TRACE",
    "GIT_TRACE_PACKET",
    "GIT_TRACE_PERFORMANCE",
    "GIT_TRACE_SETUP",
];

/// Command-scope config neutralization propagated via environment
/// so it reaches git grandchildren of forge CLIs, which accept no
/// `-c` passthrough. Credential helper / sshCommand / gitProxy
/// are deliberately kept: forge checkout and plugin clone of
/// private repos need the operator's global setup, and the cwd
/// there is operator-chosen for mutation. Residual: wildcard
/// filter/textconv/merge drivers cannot be overridden generically.
const GIT_NEUTRALIZE_CONFIG: &[(&str, &str)] = &[
    ("core.fsmonitor", ""),
    ("core.hooksPath", "/dev/null"),
    ("core.pager", "cat"),
    ("protocol.ext.allow", "never"),
    ("diff.external", ""),
    ("core.askPass", ""),
];

/// Config overrides prepended to every `git` invocation through
/// this runner. Workspace directories are untrusted input: a
/// cloned repo's `.git/config` must not turn a read-only
/// `git status` (daemon RPC, MCP tool, file observer) into code
/// execution as the daemon user. Command-line `-c` wins over
/// repo config and anything it includes. `core.fsmonitor` is the
/// live vector for status/ls-files; hooks/pager/ext-transport
/// are neutralized for the clone/checkout-shaped calls. User
/// global config (identity, safe.directory, credential helpers
/// for operator-chosen clone URLs) is deliberately untouched.
const GIT_NEUTRALIZE_ARGS: &[&str] = &[
    "-c",
    "core.fsmonitor=",
    "-c",
    "core.hooksPath=/dev/null",
    "-c",
    "core.pager=cat",
    "-c",
    "protocol.ext.allow=never",
    "-c",
    "core.askPass=",
];

pub fn run_bounded(cmd: BoundedCommand) -> Result<BoundedOutput, BoundedError> {
    // Pre-set cancellation spawns nothing and consumes no git
    // permit / rate slot.
    if cmd.cancel.as_ref().is_some_and(CancelToken::is_cancelled) {
        return Err(BoundedError::Cancelled);
    }
    // One deadline for queueing, spawn, and the child itself:
    // a git command stuck behind the limiter must not get a
    // fresh full timeout once it finally starts.
    let deadline = Instant::now() + cmd.timeout;
    // Fail closed on an unresolvable program: falling back to
    // the bare name would let `Command`'s own search (child
    // `PATH`, and on some platforms the cwd) choose the binary
    // the trusted resolution just refused — a workspace-planted
    // `git`/`gh` shim in a relative `PATH` entry or the child
    // cwd. Resolve before taking a git permit so an
    // unspawnable command consumes no rate slot.
    let program = resolve_trusted_program(&cmd.program).ok_or_else(|| {
        BoundedError::Spawn(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "program not found in trusted PATH",
        ))
    })?;
    // Every git command through the shared runner counts against
    // the daemon-global rate/concurrency limits, in its lane.
    let _git_permit = if cmd.program == "git" {
        let priority = cmd
            .git_priority
            .or_else(|| GIT_PRIORITY.with(|c| c.get()))
            .unwrap_or(GitPriority::Normal);
        Some(
            acquire_git_permit(priority, deadline, cmd.cancel.as_ref()).map_err(|e| match e {
                GitAcquireError::Timeout => BoundedError::Timeout(cmd.timeout),
                GitAcquireError::QueueFull => BoundedError::Overloaded(format!(
                    "git process queue full ({MAX_GIT_WAITERS} waiters); refusing to queue"
                )),
                GitAcquireError::Cancelled => BoundedError::Cancelled,
            })?,
        )
    } else {
        None
    };
    let mut command = Command::new(&program);
    // A caller-supplied `PATH` is sanitized the same way: a
    // relative/empty entry must not redirect the child's
    // grandchildren (forge CLIs run git, git runs helpers).
    let child_path = match cmd.env_set.iter().rev().find(|(k, _)| k == "PATH") {
        Some((_, value)) => sanitized_path_from(Some(std::ffi::OsStr::new(value))),
        None => sanitized_path(),
    };
    command.env("PATH", child_path);
    if cmd.program == "git" {
        command.args(GIT_NEUTRALIZE_ARGS);
    }
    command
        .args(&cmd.args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(cwd) = &cmd.cwd {
        command.current_dir(cwd);
    }
    for (key, value) in &cmd.env_set {
        if key != "PATH" {
            command.env(key, value);
        }
    }
    // Secret stripping runs after `env_set`, so an explicit
    // entry cannot reintroduce a secret the keep list did not
    // name (the keep list is the one explicit channel, e.g.
    // `GH_TOKEN` for a github.com-pinned `gh`).
    for (key, _) in std::env::vars_os() {
        let key = key.to_string_lossy();
        if crate::is_secret_env_key(&key) && !cmd.keep_secret_keys.contains(&key.as_ref()) {
            command.env_remove(key.as_ref());
        }
    }
    for key in crate::SECRET_ENV_KEYS {
        if !cmd.keep_secret_keys.contains(key) {
            command.env_remove(key);
        }
    }
    for (key, _) in &cmd.env_set {
        if crate::is_secret_env_key(key) && !cmd.keep_secret_keys.contains(&key.as_str()) {
            command.env_remove(key);
        }
    }
    // The bounded runner only spawns non-provider children
    // (git/forge/workspace-git/plugin clone): provider API keys
    // are not theirs to inherit.
    for key in crate::PROVIDER_API_KEY_ENV_KEYS {
        command.env_remove(key);
    }
    if matches!(cmd.program.as_str(), "git" | "gh" | "glab" | "tea") {
        for key in GIT_ENV_STRIP {
            command.env_remove(key);
        }
        // Also drop any GIT_CONFIG_KEY_n/VALUE_n pairs, inherited
        // or injected via `env_set` (the neutralize pairs below
        // are then the only ones present).
        for (key, _) in std::env::vars_os() {
            let key = key.to_string_lossy();
            if key.starts_with("GIT_CONFIG_KEY_") || key.starts_with("GIT_CONFIG_VALUE_") {
                command.env_remove(key.as_ref());
            }
        }
        for (key, _) in &cmd.env_set {
            if key.starts_with("GIT_CONFIG_KEY_") || key.starts_with("GIT_CONFIG_VALUE_") {
                command.env_remove(key);
            }
        }
        command.env("GIT_CONFIG_COUNT", GIT_NEUTRALIZE_CONFIG.len().to_string());
        for (i, (key, value)) in GIT_NEUTRALIZE_CONFIG.iter().enumerate() {
            command.env(format!("GIT_CONFIG_KEY_{i}"), key);
            command.env(format!("GIT_CONFIG_VALUE_{i}"), value);
        }
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.process_group(0);
    }
    die_with_parent_std(&mut command);
    if cmd.cancel.as_ref().is_some_and(CancelToken::is_cancelled) {
        return Err(BoundedError::Cancelled);
    }
    let mut child = command.spawn().map_err(BoundedError::Spawn)?;
    #[cfg(unix)]
    let stdout_thread = child.stdout.take().map(|r| drain_pipe(r, cmd.stdout_cap));
    #[cfg(not(unix))]
    let stdout_thread = child.stdout.take().map(|r| drain(r, cmd.stdout_cap));
    #[cfg(unix)]
    let stderr_thread = child.stderr.take().map(|r| drain_pipe(r, cmd.stderr_cap));
    #[cfg(not(unix))]
    let stderr_thread = child.stderr.take().map(|r| drain(r, cmd.stderr_cap));
    let status = loop {
        match child.try_wait().map_err(BoundedError::Io)? {
            Some(status) => break status,
            None => {
                let cancelled = cmd.cancel.as_ref().is_some_and(CancelToken::is_cancelled);
                if cancelled || Instant::now() >= deadline {
                    #[cfg(unix)]
                    unsafe {
                        libc::kill(-(child.id() as i32), libc::SIGKILL);
                    }
                    #[cfg(not(unix))]
                    let _ = child.kill();
                    // Reap the leader before returning: a killed
                    // but unwaited child is a zombie, and its
                    // group members got the same SIGKILL.
                    let _ = child.wait();
                    // Detach the drains: a grandchild that escaped
                    // the process group (setsid) may hold a pipe
                    // past the deadline; never join unboundedly.
                    drop(stdout_thread);
                    drop(stderr_thread);
                    return Err(if cancelled {
                        BoundedError::Cancelled
                    } else {
                        BoundedError::Timeout(cmd.timeout)
                    });
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    };
    // The child exited; its pipes normally EOF immediately. A
    // detached grandchild inheriting a pipe must not stretch the
    // call to its own lifetime: snapshot at the drain deadline
    // (child exit + grace, never past command deadline + grace).
    let drain_deadline = (Instant::now() + DRAIN_GRACE).min(deadline + DRAIN_GRACE);
    let (stdout, stdout_truncated) = stdout_thread
        .map(|t| t.collect(drain_deadline))
        .unwrap_or_default();
    let (stderr, stderr_truncated) = stderr_thread
        .map(|t| t.collect(drain_deadline))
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
/// Redact credential-shaped substrings from forge CLI stderr
/// before it reaches an RPC/CLI error: gh/glab/tea errors can
/// echo tokens, Authorization headers, or credentialed URLs,
/// and the error crosses to less-trusted callers.
pub fn redact_cli_stderr(text: &str) -> String {
    // Bearer tokens and sk- keys first: they hide inside
    // otherwise ordinary words (`Authorization: Bearer x`).
    let text = crate::redact::redact_secret_text(text);
    let mut out = String::with_capacity(text.len());
    for token in text.split_inclusive(|c: char| c.is_whitespace()) {
        let trimmed = token.trim_end();
        let suffix = &token[trimmed.len()..];
        let lower = trimmed.to_ascii_lowercase();
        let secret_shaped = [
            "ghp_",
            "gho_",
            "ghu_",
            "ghs_",
            "ghr_",
            "github_pat_",
            "glpat-",
        ]
        .iter()
        .any(|prefix| lower.contains(prefix))
            || lower.starts_with("bearer")
            || (trimmed.contains("://") && trimmed.contains('@'))
            || ["token=", "password=", "api_key=", "apikey="]
                .iter()
                .any(|key| lower.contains(key));
        if secret_shaped && trimmed.len() > 8 {
            out.push_str("[redacted]");
        } else {
            out.push_str(trimmed);
        }
        out.push_str(suffix);
    }
    // Bound the echoed stderr: errors are diagnostics, not a
    // channel for megabytes of CLI output.
    if out.len() > 500 {
        let mut cut = 500;
        while !out.is_char_boundary(cut) {
            cut -= 1;
        }
        out.truncate(cut);
        out.push('…');
    }
    out
}

pub fn run_cli_text(
    program: &str,
    args: &[String],
    cwd: Option<PathBuf>,
    timeout: Duration,
    keep_secret_keys: &[&'static str],
) -> crate::Result<String> {
    run_cli_text_with_cancel(program, args, cwd, timeout, keep_secret_keys, None)
}

/// [`run_cli_text`] with a [`CancelToken`]: cancelling kills
/// the local CLI's process group and reaps it. That stops the
/// local CLI only — a request it already sent to the forge may
/// still land, and nothing is rolled back.
pub fn run_cli_text_with_cancel(
    program: &str,
    args: &[String],
    cwd: Option<PathBuf>,
    timeout: Duration,
    keep_secret_keys: &[&'static str],
    cancel: Option<CancelToken>,
) -> crate::Result<String> {
    let mut cmd = BoundedCommand::new(program, args);
    cmd.cwd = cwd;
    cmd.timeout = timeout;
    cmd.keep_secret_keys = keep_secret_keys.to_vec();
    cmd.cancel = cancel;
    let output = run_bounded(cmd).map_err(|e| match e {
        BoundedError::Spawn(io) => crate::AgentsError::Io(std::io::Error::new(
            io.kind(),
            format!("spawn {program}: {io}"),
        )),
        other => crate::AgentsError::Io(std::io::Error::other(format!(
            "{program} {} failed: {other}",
            args.first().map(String::as_str).unwrap_or("")
        ))),
    })?;
    if output.stdout_truncated {
        return Err(crate::AgentsError::Io(std::io::Error::other(format!(
            "{program} {} failed: stdout exceeded {} bytes",
            args.first().map(String::as_str).unwrap_or(""),
            8 * 1024 * 1024
        ))));
    }
    if output.status.success() {
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    } else {
        Err(crate::AgentsError::Io(std::io::Error::other(format!(
            "{program} {} failed: {}",
            args.first().map(String::as_str).unwrap_or(""),
            redact_cli_stderr(String::from_utf8_lossy(&output.stderr).trim())
        ))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sh(script: &str) -> BoundedCommand {
        BoundedCommand::new("sh", &["-c".to_string(), script.to_string()])
    }

    /// Grandchild deflake helpers: the grandchild writes its
    /// pid to a pidfile before sleeping, the test waits for
    /// that file before triggering the kill (no fixed sleep
    /// hoping it spawned), then polls the pid dead — a zombie
    /// counts as dead, since its parent is gone and init may
    /// reap lazily — instead of sleeping past a marker touch
    /// and asserting the marker absent.
    fn wait_pidfile(path: &std::path::Path) -> i32 {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Ok(text) = std::fs::read_to_string(path) {
                if let Ok(pid) = text.trim().parse::<i32>() {
                    return pid;
                }
            }
            assert!(
                Instant::now() < deadline,
                "grandchild pidfile never appeared"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn pid_dead(pid: i32) -> bool {
        if unsafe { libc::kill(pid, 0) } != 0 {
            return true;
        }
        // Zombie: killed, awaiting reap by an init that may
        // be slow; /proc state is the field after the comm.
        std::fs::read_to_string(format!("/proc/{pid}/stat"))
            .ok()
            .and_then(|stat| {
                stat.rsplit_once(')')
                    .map(|(_, rest)| rest.trim_start().starts_with(['Z', 'X']))
            })
            .unwrap_or(false)
    }

    fn assert_pid_dead(pid: i32, what: &str) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while !pid_dead(pid) {
            assert!(
                Instant::now() < deadline,
                "grandchild {pid} survived {what}"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Linux: a child armed with `die_with_parent` dies when its
    /// parent is SIGKILLed (the daemon-death orphan case).
    /// Re-executes this test binary as the intermediate parent.
    #[cfg(target_os = "linux")]
    #[test]
    fn die_with_parent_kills_child_on_parent_death() {
        use std::io::{BufRead, Write};
        if std::env::var_os("AGENTS_PDEATH_HELPER").is_some() {
            let mut cmd = Command::new("sleep");
            cmd.arg("30");
            die_with_parent_std(&mut cmd);
            // Intentionally never waited: the parent is about to
            // be SIGKILLed by the outer test.
            #[allow(clippy::zombie_processes)]
            let child = cmd.spawn().unwrap();
            println!("{}", child.id());
            std::io::stdout().flush().unwrap();
            std::thread::sleep(Duration::from_secs(30));
            return;
        }
        let exe = std::env::current_exe().unwrap();
        let mut parent = Command::new(exe)
            .args([
                "--exact",
                "subprocess::tests::die_with_parent_kills_child_on_parent_death",
                "--nocapture",
            ])
            .env("AGENTS_PDEATH_HELPER", "1")
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        // Bounded reader: lines arrive over mpsc so a
        // wedged helper cannot park the test in read_line.
        let (tx, rx) = std::sync::mpsc::channel::<String>();
        let stdout = parent.stdout.take().unwrap();
        let reader = std::thread::spawn(move || {
            let mut reader = std::io::BufReader::new(stdout);
            let mut line = String::new();
            loop {
                line.clear();
                match reader.read_line(&mut line) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        if tx.send(line.clone()).is_err() {
                            break;
                        }
                    }
                }
            }
        });
        let deadline = Instant::now() + Duration::from_secs(30);
        let child_pid = loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(!remaining.is_zero(), "helper never printed child pid");
            let line = rx
                .recv_timeout(remaining)
                .expect("helper never printed child pid");
            if let Ok(pid) = line.trim().parse::<i32>() {
                break pid;
            }
        };
        // SIGKILL the parent: no cleanup runs anywhere.
        unsafe {
            libc::kill(parent.id() as i32, libc::SIGKILL);
        }
        // Bounded wait for the parent to be reaped.
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            match parent.try_wait().unwrap() {
                Some(_) => break,
                None => {
                    assert!(Instant::now() < deadline, "killed parent never reaped");
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
        }
        let _ = reader.join();
        // Reuse pid_dead: a zombie counts as dead (init
        // may reap lazily), which kill(pid, 0) alone missed.
        let deadline = Instant::now() + Duration::from_secs(30);
        while !pid_dead(child_pid) {
            if Instant::now() >= deadline {
                unsafe {
                    libc::kill(child_pid, libc::SIGKILL);
                }
                panic!("child {child_pid} orphaned after parent SIGKILL");
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn timeout_kills_process_group() {
        let dir = tempfile::tempdir().unwrap();
        let pidfile = dir.path().join("grandchild.pid");
        let mut cmd = sh(&format!(
            "(echo $$ > {}; sleep 30) & sleep 30",
            pidfile.display()
        ));
        // Generous timeout: the pidfile wait below proves the
        // grandchild spawned before the kill triggers, however
        // loaded the machine is (2s fired before the spawn
        // under parallel build load).
        cmd.timeout = Duration::from_secs(10);
        let (tx, rx) = std::sync::mpsc::channel();
        let runner = std::thread::spawn(move || {
            let _ = tx.send(run_bounded(cmd));
        });
        let grandchild = wait_pidfile(&pidfile);
        let result = rx
            .recv_timeout(Duration::from_secs(40))
            .expect("timeout runner never finished");
        runner.join().unwrap();
        assert!(matches!(result, Err(BoundedError::Timeout(_))));
        assert_pid_dead(grandchild, "timeout group kill");
    }

    #[test]
    fn cancel_mid_run_kills_process_group() {
        // Same shape as the timeout group-kill test: the
        // backgrounded grandchild outlives the leader if only
        // the leader were killed.
        let dir = tempfile::tempdir().unwrap();
        let pidfile = dir.path().join("grandchild.pid");
        let token = CancelToken::new();
        let mut cmd = sh(&format!(
            "(echo $$ > {}; sleep 30) & sleep 30",
            pidfile.display()
        ));
        cmd.timeout = Duration::from_secs(30);
        cmd.cancel = Some(token.clone());
        let started = Instant::now();
        let (tx, rx) = std::sync::mpsc::channel();
        let runner = std::thread::spawn(move || {
            let _ = tx.send(run_bounded(cmd));
        });
        let grandchild = wait_pidfile(&pidfile);
        token.cancel();
        let result = rx
            .recv_timeout(Duration::from_secs(30))
            .expect("cancelled runner never finished");
        runner.join().unwrap();
        assert!(
            matches!(result, Err(BoundedError::Cancelled)),
            "expected Cancelled, got {:?}",
            result.map(|_| ())
        );
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "cancel did not stop the child promptly: {:?}",
            started.elapsed()
        );
        assert_pid_dead(grandchild, "cancel group kill");
    }

    #[test]
    fn preset_cancel_spawns_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join("marker");
        let token = CancelToken::new();
        token.cancel();
        let mut cmd = sh(&format!("touch {}", marker.display()));
        cmd.cancel = Some(token);
        assert!(matches!(run_bounded(cmd), Err(BoundedError::Cancelled)));
        assert!(!marker.exists(), "pre-cancelled command still spawned");
    }

    #[test]
    fn cancel_waiting_for_git_permit() {
        use std::sync::Arc;
        // Concurrency 1 with the only permit held: the waiter
        // must leave the queue on cancel, promptly and without
        // leaving a waiter behind to block the lane.
        let limiter = Arc::new(GitLimiter::new((64, 1), 8));
        let held = limiter
            .acquire(
                GitPriority::Normal,
                Instant::now() + Duration::from_secs(30),
                None,
            )
            .unwrap();
        let token = CancelToken::new();
        let waiter_limiter = limiter.clone();
        let waiter_token = token.clone();
        let started = Instant::now();
        let waiter = std::thread::spawn(move || {
            waiter_limiter.acquire(
                GitPriority::Normal,
                Instant::now() + Duration::from_secs(30),
                Some(&waiter_token),
            )
        });
        wait_live_waiters(&limiter, 1);
        token.cancel();
        let result = waiter.join().unwrap();
        assert_eq!(result.err(), Some(GitAcquireError::Cancelled));
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "cancelled waiter queued on: {:?}",
            started.elapsed()
        );
        assert!(limiter.state.lock().unwrap().live_waiters == 0);
        drop(held);
        // The lane still works after the cancelled waiter left.
        drop(
            limiter
                .acquire(
                    GitPriority::Normal,
                    Instant::now() + Duration::from_secs(30),
                    None,
                )
                .unwrap(),
        );
    }

    #[test]
    fn cancel_on_drop_cancels_unless_disarmed() {
        let token = CancelToken::new();
        drop(CancelOnDrop::new(token.clone()));
        assert!(token.is_cancelled());
        let token = CancelToken::new();
        let mut guard = CancelOnDrop::new(token.clone());
        guard.disarm();
        drop(guard);
        assert!(!token.is_cancelled());
    }

    #[test]
    fn detached_grandchild_holding_pipe_returns_bounded() {
        // Parent exits at once; the backgrounded grandchild keeps
        // stdout open for 30s. Joining the drain would block for
        // all of it despite a 10s timeout.
        let started = Instant::now();
        let mut cmd = sh("echo hi; sleep 30 &");
        cmd.timeout = Duration::from_secs(10);
        let out = run_bounded(cmd).unwrap();
        assert!(out.status.success());
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "grandchild pipe stretched the call: {:?}",
            started.elapsed()
        );
        assert!(
            String::from_utf8_lossy(&out.stdout).contains("hi"),
            "output read before the drain deadline is kept: {:?}",
            String::from_utf8_lossy(&out.stdout)
        );
        assert!(out.stdout_truncated, "pre-EOF snapshot is truncated");
    }

    #[cfg(unix)]
    #[test]
    fn abandoned_drain_exits_and_clears_stored() {
        // Grandchild holds stdout open silently: after collect
        // abandons the drain, the thread must exit on its poll
        // tick (not park in a blocking read for 30s) and the
        // stored buffer must be released.
        let mut child = Command::new("sh")
            .args(["-c", "echo hi; sleep 30 &"])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let handle = drain_pipe(child.stdout.take().unwrap(), 1024);
        let shared = handle.shared.clone();
        let (stored, truncated) = handle.collect(Instant::now() + Duration::from_millis(500));
        assert!(String::from_utf8_lossy(&stored).contains("hi"));
        assert!(truncated);
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let guard = shared.lock().unwrap();
            if guard.abandoned && guard.stored.is_empty() {
                break;
            }
            drop(guard);
            assert!(Instant::now() < deadline, "drain not abandoned/cleared");
            std::thread::sleep(Duration::from_millis(50));
        }
        let _ = child.kill();
        let _ = child.wait();
    }

    #[test]
    fn setsid_grandchild_past_timeout_returns_bounded() {
        // setsid escapes the process-group kill; its pipe must not
        // stretch the timeout path either.
        let started = Instant::now();
        let mut cmd = sh("setsid sleep 30 & sleep 30");
        cmd.timeout = Duration::from_millis(300);
        assert!(matches!(run_bounded(cmd), Err(BoundedError::Timeout(_))));
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "timeout path blocked on drain join: {:?}",
            started.elapsed()
        );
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

    fn wait_live_waiters(limiter: &GitLimiter, want: usize) {
        // 30s deadline, not a fixed poll count (400x5ms
        // flaked under parallel build load).
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if limiter.state.lock().unwrap().live_waiters == want {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "live_waiters never reached {want}: {}",
                limiter.state.lock().unwrap().live_waiters
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn git_limiter_rate_concurrency_and_lane_order() {
        use std::sync::Arc;
        // Isolated limiter (never the process-global one):
        // sibling tests running real git commands share the
        // global limits, so configuring them here both raced
        // those tests and let their starts fill this test's
        // rate window. Concurrency 1: a normal-lane waiter
        // overtakes a queued background waiter when the
        // running permit releases. Queue order is proven by
        // live_waiters, not fixed sleeps.
        let limiter = Arc::new(GitLimiter::new((64, 1), 16));
        let held = limiter
            .acquire(
                GitPriority::Normal,
                Instant::now() + Duration::from_secs(30),
                None,
            )
            .unwrap();
        let (tx, rx) = std::sync::mpsc::channel::<&'static str>();
        let bg = {
            let limiter = limiter.clone();
            let tx = tx.clone();
            std::thread::spawn(move || {
                let _permit = limiter
                    .acquire(
                        GitPriority::Background,
                        Instant::now() + Duration::from_secs(30),
                        None,
                    )
                    .unwrap();
                tx.send("background").unwrap();
            })
        };
        wait_live_waiters(&limiter, 1);
        let normal = {
            let limiter = limiter.clone();
            std::thread::spawn(move || {
                let _permit = limiter
                    .acquire(
                        GitPriority::Normal,
                        Instant::now() + Duration::from_secs(30),
                        None,
                    )
                    .unwrap();
                tx.send("normal").unwrap();
            })
        };
        wait_live_waiters(&limiter, 2);
        drop(held);
        assert_eq!(rx.recv_timeout(Duration::from_secs(30)).unwrap(), "normal");
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(30)).unwrap(),
            "background"
        );
        bg.join().unwrap();
        normal.join().unwrap();
    }

    #[test]
    fn git_limiter_rate_window_waits_for_third_start() {
        use std::sync::Arc;
        // Rate 2/s on its own isolated limiter: the third
        // start waits for the window even though concurrency
        // is free (burst allowance, then wait). No global
        // configure, no draining sleep for a prior phase.
        let limiter = Arc::new(GitLimiter::new((2, 8), 16));
        let acquire = |limiter: &Arc<GitLimiter>| {
            limiter
                .acquire(
                    GitPriority::Normal,
                    Instant::now() + Duration::from_secs(30),
                    None,
                )
                .unwrap()
        };
        let started = Instant::now();
        drop(acquire(&limiter));
        drop(acquire(&limiter));
        drop(acquire(&limiter));
        assert!(
            started.elapsed() >= Duration::from_millis(800),
            "third start inside one second: {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn git_limit_clamp_never_zero_or_wrapped() {
        assert_eq!(clamp_git_limit(None, 64), 64);
        assert_eq!(clamp_git_limit(Some(0), 64), 1, "zero would deadlock");
        assert_eq!(clamp_git_limit(Some(8), 64), 8);
        assert_eq!(clamp_git_limit(Some(4096), 64), 4096);
        // 2^32 wrapped to 0 under the old `as u32` cast.
        assert_eq!(clamp_git_limit(Some(1 << 32), 64), 4096);
        assert_eq!(clamp_git_limit(Some(u64::MAX), 64), 4096);
    }

    #[test]
    fn git_limiter_acquire_deadline_and_waiter_cap() {
        use std::sync::Arc;
        // Concurrency 1, one waiter slot.
        let limiter = Arc::new(GitLimiter::new((64, 1), 1));
        let held = limiter
            .acquire(
                GitPriority::Normal,
                Instant::now() + Duration::from_secs(30),
                None,
            )
            .unwrap();
        // Deadline: a queued acquire gives up at its deadline
        // instead of waiting for the holder, and leaves no
        // waiter behind to block the lane.
        let started = Instant::now();
        let err = limiter.acquire(
            GitPriority::Normal,
            Instant::now() + Duration::from_millis(100),
            None,
        );
        assert_eq!(err.err(), Some(GitAcquireError::Timeout));
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "acquire ignored its deadline: {:?}",
            started.elapsed()
        );
        assert!(limiter.state.lock().unwrap().live_waiters == 0);

        // Waiter cap: with the single slot occupied, the next
        // command fails fast instead of queueing.
        let queued_limiter = limiter.clone();
        let queued = std::thread::spawn(move || {
            queued_limiter.acquire(
                GitPriority::Background,
                Instant::now() + Duration::from_secs(30),
                None,
            )
        });
        wait_live_waiters(&limiter, 1);
        let started = Instant::now();
        let err = limiter.acquire(
            GitPriority::Normal,
            Instant::now() + Duration::from_secs(30),
            None,
        );
        assert_eq!(err.err(), Some(GitAcquireError::QueueFull));
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "queue-full was not fail-fast: {:?}",
            started.elapsed()
        );
        drop(held);
        drop(queued.join().unwrap().unwrap());
    }

    #[test]
    fn git_limiter_fifo_within_lane_and_lane_priority() {
        use std::sync::Arc;
        // Concurrency 1, permit held while five waiters queue
        // in a known order across all three lanes. Release
        // must drain high, then normal FIFO, then background
        // FIFO — per-lane heads, nobody overtaken in-lane.
        let limiter = Arc::new(GitLimiter::new((64, 1), 16));
        let held = limiter
            .acquire(
                GitPriority::Normal,
                Instant::now() + Duration::from_secs(30),
                None,
            )
            .unwrap();
        let (tx, rx) = std::sync::mpsc::channel::<&'static str>();
        let mut joins = Vec::new();
        for (label, priority) in [
            ("background-1", GitPriority::Background),
            ("normal-1", GitPriority::Normal),
            ("background-2", GitPriority::Background),
            ("normal-2", GitPriority::Normal),
            ("high-1", GitPriority::High),
        ] {
            let waiter = limiter.clone();
            let tx = tx.clone();
            joins.push(std::thread::spawn(move || {
                let _permit = waiter
                    .acquire(priority, Instant::now() + Duration::from_secs(30), None)
                    .unwrap();
                tx.send(label).unwrap();
            }));
            wait_live_waiters(&limiter, joins.len());
        }
        drop(held);
        let order: Vec<&str> = (0..5)
            .map(|_| rx.recv_timeout(Duration::from_secs(30)).unwrap())
            .collect();
        assert_eq!(
            order,
            [
                "high-1",
                "normal-1",
                "normal-2",
                "background-1",
                "background-2"
            ]
        );
        for join in joins {
            join.join().unwrap();
        }
    }

    #[test]
    fn git_limiter_notifies_only_head_when_slot_opens() {
        use std::sync::Arc;
        // Concurrency 1: arrivals and a non-head cancel wake
        // nobody; releasing the permit wakes exactly the head;
        // the head consuming that slot wakes nobody else.
        let limiter = Arc::new(GitLimiter::new((64, 1), 16));
        let held = limiter
            .acquire(
                GitPriority::Normal,
                Instant::now() + Duration::from_secs(30),
                None,
            )
            .unwrap();
        let (tx, rx) = std::sync::mpsc::channel::<&'static str>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let head = {
            let waiter = limiter.clone();
            let tx = tx.clone();
            std::thread::spawn(move || {
                let _permit = waiter
                    .acquire(
                        GitPriority::Normal,
                        Instant::now() + Duration::from_secs(30),
                        None,
                    )
                    .unwrap();
                tx.send("head").unwrap();
                // Hold the slot until the test releases it.
                let _ = release_rx.recv();
            })
        };
        wait_live_waiters(&limiter, 1);
        let token = CancelToken::new();
        let middle = {
            let waiter = limiter.clone();
            let token = token.clone();
            std::thread::spawn(move || {
                waiter.acquire(
                    GitPriority::Normal,
                    Instant::now() + Duration::from_secs(30),
                    Some(&token),
                )
            })
        };
        wait_live_waiters(&limiter, 2);
        let tail = {
            let waiter = limiter.clone();
            let tx = tx.clone();
            std::thread::spawn(move || {
                let _permit = waiter
                    .acquire(
                        GitPriority::Normal,
                        Instant::now() + Duration::from_secs(30),
                        None,
                    )
                    .unwrap();
                tx.send("tail").unwrap();
            })
        };
        wait_live_waiters(&limiter, 3);
        assert_eq!(limiter.state.lock().unwrap().head_notifications, 0);

        // Non-head departure: nobody is woken.
        token.cancel();
        assert_eq!(
            middle.join().unwrap().err(),
            Some(GitAcquireError::Cancelled)
        );
        assert_eq!(limiter.state.lock().unwrap().head_notifications, 0);
        wait_live_waiters(&limiter, 2);

        // Slot opens: exactly one wakeup, to the head. The
        // head acquiring (consuming the slot) wakes nobody;
        // the tail stays queued behind it.
        drop(held);
        assert_eq!(rx.recv_timeout(Duration::from_secs(30)).unwrap(), "head");
        assert_eq!(limiter.state.lock().unwrap().head_notifications, 1);
        wait_live_waiters(&limiter, 1);

        // Releasing the head wakes exactly the tail.
        release_tx.send(()).unwrap();
        assert_eq!(rx.recv_timeout(Duration::from_secs(30)).unwrap(), "tail");
        assert_eq!(limiter.state.lock().unwrap().head_notifications, 2);
        head.join().unwrap();
        tail.join().unwrap();
    }

    #[test]
    fn git_limiter_head_cancel_wakes_next_to_arm_rate_timer() {
        use std::sync::Arc;
        // Rate 1/s, concurrency 1: the first start fills the
        // window, so the head queues rate-blocked and the
        // waiter behind it parks with no rate timer. Cancelling
        // the head must wake the next waiter to arm its timer;
        // without that wakeup it would sleep to its deadline
        // and time out instead of starting when the window opens.
        let limiter = Arc::new(GitLimiter::new((1, 1), 16));
        drop(
            limiter
                .acquire(
                    GitPriority::Normal,
                    Instant::now() + Duration::from_secs(30),
                    None,
                )
                .unwrap(),
        );
        let token = CancelToken::new();
        let head = {
            let waiter = limiter.clone();
            let token = token.clone();
            std::thread::spawn(move || {
                waiter.acquire(
                    GitPriority::Normal,
                    Instant::now() + Duration::from_secs(30),
                    Some(&token),
                )
            })
        };
        wait_live_waiters(&limiter, 1);
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        let next = {
            let waiter = limiter.clone();
            std::thread::spawn(move || {
                let _permit = waiter
                    .acquire(
                        GitPriority::Normal,
                        Instant::now() + Duration::from_secs(30),
                        None,
                    )
                    .unwrap();
                tx.send(()).unwrap();
            })
        };
        wait_live_waiters(&limiter, 2);
        token.cancel();
        assert_eq!(head.join().unwrap().err(), Some(GitAcquireError::Cancelled));
        assert_eq!(limiter.state.lock().unwrap().head_notifications, 1);
        rx.recv_timeout(Duration::from_secs(3))
            .expect("next waiter never woke for the rate window");
        next.join().unwrap();
    }

    #[test]
    fn git_env_stripped_and_config_neutralized() {
        // Inject via env_set, never process-global set_var: tests run
        // in parallel in one process, and a global GIT_DIR leaks into
        // sibling tests' git invocations (CI flake: file_observer
        // git add failed with "not a git repository: /tmp/evil").
        // run_bounded applies env_set before the git strip, so the
        // strip still has to win for this to pass.
        let mut cmd = BoundedCommand::new(
            "git",
            &[
                "config".to_string(),
                "--get".to_string(),
                "core.fsmonitor".to_string(),
            ],
        );
        cmd.cwd = Some(std::env::temp_dir());
        cmd.env_set = vec![
            ("GIT_DIR".to_string(), "/tmp/evil".to_string()),
            ("GIT_CONFIG_COUNT".to_string(), "1".to_string()),
            ("GIT_CONFIG_KEY_0".to_string(), "core.fsmonitor".to_string()),
            ("GIT_CONFIG_VALUE_0".to_string(), "/tmp/evil.sh".to_string()),
        ];
        let out = run_bounded(cmd).unwrap();
        // Neutralized value is empty: git prints just a newline
        // (or nothing), never the inherited evil path.
        assert!(
            !String::from_utf8_lossy(&out.stdout).contains("evil"),
            "inherited git config leaked: {:?}",
            String::from_utf8_lossy(&out.stdout)
        );
    }

    #[test]
    fn git_env_strip_covers_execution_config_and_discovery() {
        // Every inherited key that can redirect git's config
        // files, helper execution, transport, attributes, or
        // repository discovery is stripped for git/forge runs.
        for key in [
            "GIT_EXEC_PATH",
            "GIT_TEMPLATE_DIR",
            "GIT_CONFIG_GLOBAL",
            "GIT_CONFIG_SYSTEM",
            "GIT_CONFIG_NOSYSTEM",
            "GIT_PROXY_COMMAND",
            "GIT_SSH_VARIANT",
            "GIT_ATTR_SOURCE",
            "GIT_CEILING_DIRECTORIES",
            "GIT_DISCOVERY_ACROSS_FILESYSTEM",
            "GIT_PREFIX",
        ] {
            assert!(GIT_ENV_STRIP.contains(&key), "{key} not stripped");
        }
        // Behavioral: an injected exec path / global config must
        // not take effect (env_set is applied before the strip,
        // so the strip has to win).
        let dir = tempfile::tempdir().unwrap();
        let evil_config = dir.path().join("evil-gitconfig");
        std::fs::write(&evil_config, "[user]\n\tname = evil-marker\n").unwrap();
        let mut cmd = BoundedCommand::new(
            "git",
            &[
                "config".to_string(),
                "--get".to_string(),
                "user.name".to_string(),
            ],
        );
        cmd.cwd = Some(dir.path().to_path_buf());
        cmd.env_set = vec![
            (
                "GIT_CONFIG_GLOBAL".to_string(),
                evil_config.display().to_string(),
            ),
            (
                "GIT_CONFIG_SYSTEM".to_string(),
                evil_config.display().to_string(),
            ),
            ("GIT_CONFIG_NOSYSTEM".to_string(), "1".to_string()),
        ];
        let out = run_bounded(cmd).unwrap();
        assert!(
            !String::from_utf8_lossy(&out.stdout).contains("evil-marker"),
            "inherited GIT_CONFIG_GLOBAL/SYSTEM leaked: {:?}",
            String::from_utf8_lossy(&out.stdout)
        );
        let mut cmd = BoundedCommand::new("git", &["--exec-path".to_string()]);
        cmd.cwd = Some(dir.path().to_path_buf());
        cmd.env_set = vec![(
            "GIT_EXEC_PATH".to_string(),
            "/tmp/evil-exec-path".to_string(),
        )];
        let out = run_bounded(cmd).unwrap();
        assert!(
            !String::from_utf8_lossy(&out.stdout).contains("evil-exec-path"),
            "inherited GIT_EXEC_PATH leaked: {:?}",
            String::from_utf8_lossy(&out.stdout)
        );
    }

    #[test]
    fn trusted_resolution_rejects_dir_and_nonexec() {
        let dir = tempfile::tempdir().unwrap();
        let plain = dir.path().join("plain");
        std::fs::write(&plain, "x").unwrap();
        assert!(resolve_trusted_program(&plain.to_string_lossy()).is_none());
        assert!(resolve_trusted_program(&dir.path().to_string_lossy()).is_none());
        assert!(resolve_trusted_program("definitely-not-a-real-binary-xyz").is_none());
        if let Some(sh) = resolve_trusted_program("sh") {
            assert!(sh.is_absolute());
        }
    }

    #[test]
    fn run_bounded_fails_closed_on_untrusted_program() {
        // Bare name no trusted PATH entry provides: Spawn error,
        // never a bare-name fallback search (which could pick a
        // workspace/cwd shim the trusted resolution refused).
        let cmd = BoundedCommand::new("definitely-not-a-real-binary-xyz", &[]);
        match run_bounded(cmd) {
            Err(BoundedError::Spawn(e)) => {
                assert_eq!(e.kind(), std::io::ErrorKind::NotFound)
            }
            other => panic!("expected Spawn error, got {:?}", other.map(|_| ())),
        }
        // Slash path to a non-executable file fails the same way.
        let dir = tempfile::tempdir().unwrap();
        let plain = dir.path().join("plain");
        std::fs::write(&plain, "x").unwrap();
        let cmd = BoundedCommand::new(&plain.to_string_lossy(), &[]);
        assert!(matches!(run_bounded(cmd), Err(BoundedError::Spawn(_))));
    }

    #[test]
    fn sanitized_path_never_empty() {
        // Unset/empty/relative-only PATH yields the system
        // default on Unix, never an empty child PATH.
        #[cfg(unix)]
        {
            assert_eq!(sanitized_path_from(None), "/usr/bin:/bin");
            assert_eq!(
                sanitized_path_from(Some(std::ffi::OsStr::new(""))),
                "/usr/bin:/bin"
            );
            assert_eq!(
                sanitized_path_from(Some(std::ffi::OsStr::new(".:relative::"))),
                "/usr/bin:/bin"
            );
        }
        assert_eq!(
            sanitized_path_from(Some(std::ffi::OsStr::new("/opt/bin:.:/usr/bin"))),
            "/opt/bin:/usr/bin"
        );
        // A caller-supplied PATH in env_set is sanitized too.
        let mut cmd = sh("printenv PATH");
        cmd.env_set = vec![("PATH".to_string(), ".:/usr/bin:".to_string())];
        let out = run_bounded(cmd).unwrap();
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "/usr/bin");
        let mut cmd = sh("printenv PATH");
        cmd.env_set = vec![("PATH".to_string(), String::new())];
        let out = run_bounded(cmd).unwrap();
        #[cfg(unix)]
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "/usr/bin:/bin");
    }

    #[test]
    fn env_set_secret_stripped_unless_kept() {
        // env_set cannot reintroduce a secret the keep list did
        // not name; naming it in the keep list is the channel.
        let mut cmd = sh("printenv GH_TOKEN || echo absent");
        cmd.env_set = vec![("GH_TOKEN".to_string(), "planted".to_string())];
        let out = run_bounded(cmd).unwrap();
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "absent");
        let mut cmd = sh("printenv GH_TOKEN || echo absent");
        cmd.env_set = vec![("GH_TOKEN".to_string(), "planted".to_string())];
        cmd.keep_secret_keys = vec!["GH_TOKEN"];
        let out = run_bounded(cmd).unwrap();
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "planted");
    }

    #[test]
    fn secret_env_stripped_unless_kept() {
        // env_set plant, never process-global set_var (see
        // the note above): strip runs after env_set.
        let mut cmd = sh("printenv PASEO_PASSWORD || echo absent");
        cmd.env_set = vec![("PASEO_PASSWORD".to_string(), "planted".to_string())];
        let out = run_bounded(cmd).unwrap();
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "absent");
    }
}
