//! Workspace file observation, Linux slice (`docs/file-observation.md`).
//!
//! One observer task per active workspace. On Linux it watches
//! directories only (inotify, `.git` object/log/hook trees pruned,
//! git-metadata paths filtered through the kernel classifier) and
//! debounces bursts trailing-edge before refreshing the WorkspaceGit
//! snapshot; a snapshot is published only when it changed. Watch
//! setup failure, the watch cap, non-git roots, and non-Linux
//! platforms degrade to bounded polling (5s doubling to 60s while
//! unchanged, reset on change) instead of retaining watcher state.
//!
//! Git-ignore exclusions: the watcher prunes fully ignored
//! directory roots (`workspace_git::workspace_ignored_roots`, Git
//! owns ignore evaluation) so dependency/build trees cannot exhaust
//! the watch cap. The exclusion set is refreshed on every observer
//! wakeup — ignore-file edits and new-directory topology both wake
//! the loop — and a changed set restarts the native watcher with
//! the new pruning; events under a newly excluded root cannot
//! publish because publishing is snapshot-change-only and ignored
//! paths never change the snapshot.
//!
//! Rename topology: a directory moved out or deleted releases its
//! subtree watches (they otherwise follow the inode and eat the
//! watch cap); a moved/deleted workspace or git root restarts the
//! watcher on the recreated root, degrading to bounded polling
//! with native retry when the root is not back yet.
//!
//! Setup runs on a blocking thread, never the async loop: the
//! tree walk streams `read_dir` entries and installs each watch
//! as it goes, stopping as soon as the watch budget is exceeded
//! instead of collecting a directory's subdirectories first, so
//! a flat tree far over the cap degrades to polling after
//! scanning only enough entries to prove it. Each attempt carries
//! a generation and stop flag checked during the walk and again
//! before the reader thread is installed; shutdown (or a newer
//! attempt) bumps the generation and sets stop, so a stale setup
//! cannot install a watcher after `unsubscribe`, and any handle
//! installed in the race is joined before the barrier resolves.
//!
//! Setup carries a deadline (30s): an attempt that has not
//! installed its watcher by then is aborted like an
//! unsubscribe (generation bump, stop, join) and the
//! subscription degrades to polling on the recovery ladder
//! (30s doubling per consecutive timeout, capped at one
//! hour; an accepted subscription resets the streak).
//! Before a watcher is trusted, a one-shot canary file
//! inside each git directory must round-trip through the
//! subscription's event path; a canary that does not come
//! back treats the watcher as unavailable and degrades to
//! polling.
//!
//! Deferred from the full contract, documented in
//! `docs/file-observation.md`: macOS/Windows native inventory
//! and the 250k-entry inventory cap. `unsubscribe` is an awaited barrier here: once
//! it resolves the task has ended and no event can be published,
//! including when the root was renamed or removed. Callers that
//! hold a lane (workspace archive, observation replace) use the
//! bounded form instead: teardown first closes this observation's
//! publish gate synchronously, then waits only to a deadline for
//! the task join. A task abandoned behind hung git work (a refresh
//! is several sequential subprocesses, each with its own timeout)
//! therefore cannot publish after the bounded wait gives up, and
//! exits on its shutdown signal once the hung work returns.

use crate::events::CoreEvent;
#[cfg(target_os = "linux")]
use crate::workspace_git::workspace_git_dirs;
use crate::workspace_git::{
    workspace_git_status_waiter, workspace_ignored_roots, WorkspaceGitStatus,
};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

const DEBOUNCE: Duration = Duration::from_millis(300);
/// Max wait for a pending burst: continuous writes closer together
/// than the trailing debounce must not starve the refresh forever.
const DEBOUNCE_MAX_WAIT: Duration = Duration::from_secs(2);
const POLL_MIN: Duration = Duration::from_secs(5);
const POLL_MAX: Duration = Duration::from_secs(60);
/// Native watcher setup failure backoff: setup walks the tree
/// (up to the watch cap), so retrying it on every poll of a
/// changing workspace repeats that walk every few seconds.
/// Failures double the retry delay to this cap; success resets.
const NATIVE_RETRY_MIN: Duration = Duration::from_secs(5);
const NATIVE_RETRY_MAX: Duration = Duration::from_secs(60);

fn next_native_backoff(current: Duration) -> Duration {
    (current * 2).min(NATIVE_RETRY_MAX)
}

/// Setup deadline (docs/file-observation.md): a native setup
/// attempt that has not installed its watcher within this
/// window is aborted — an abandoned scan otherwise keeps
/// walking the tree — and the subscription degrades to
/// polling on the recovery ladder. The contract fixes the
/// ladder numbers but not the deadline; 30s matches the
/// ladder's first rung and is generous for a cap-bounded
/// walk.
const SETUP_TIMEOUT: Duration = Duration::from_secs(30);
/// Recovery-ladder first rung after a setup timeout
/// (docs/file-observation.md: 30 seconds doubling, each
/// consecutive timeout doubling again up to one hour).
const TIMEOUT_LADDER_BASE: Duration = Duration::from_secs(30);
const TIMEOUT_LADDER_MAX: Duration = Duration::from_secs(3600);

/// Delay before the next native attempt after `streak`
/// consecutive setup timeouts (streak 0 = first timeout):
/// the base doubles per consecutive timeout, capped at one
/// hour. Only an accepted subscription resets the streak.
fn next_timeout_delay(streak: u32, base: Duration) -> Duration {
    base.saturating_mul(1u32 << streak.min(16))
        .min(TIMEOUT_LADDER_MAX)
}

/// Native retry scheduling for one subscription: setup
/// failures back off 5s→60s, setup timeouts climb the
/// recovery ladder; a retry is due only when both clocks
/// have elapsed. An accepted subscription resets both.
struct NativeRetryState {
    backoff: Duration,
    retry_at: Option<tokio::time::Instant>,
    timeout_streak: u32,
    timeout_retry_at: Option<tokio::time::Instant>,
}

impl NativeRetryState {
    fn new() -> Self {
        NativeRetryState {
            backoff: NATIVE_RETRY_MIN,
            retry_at: None,
            timeout_streak: 0,
            timeout_retry_at: None,
        }
    }

    fn note_installed(&mut self) {
        self.backoff = NATIVE_RETRY_MIN;
        self.retry_at = None;
        self.timeout_streak = 0;
        self.timeout_retry_at = None;
    }

    fn note_failed(&mut self) {
        self.retry_at = Some(tokio::time::Instant::now() + self.backoff);
        self.backoff = next_native_backoff(self.backoff);
    }

    fn note_timed_out(&mut self, ladder_base: Duration) {
        self.timeout_retry_at = Some(
            tokio::time::Instant::now() + next_timeout_delay(self.timeout_streak, ladder_base),
        );
        self.timeout_streak += 1;
    }

    fn retry_due(&self) -> bool {
        let now = tokio::time::Instant::now();
        self.retry_at.is_none_or(|at| now >= at) && self.timeout_retry_at.is_none_or(|at| now >= at)
    }
}

/// Test/operator tuning for one subscription. Production
/// uses the contract constants; tests inject short
/// deadlines and a setup gate so timeout behavior is
/// deterministic without real sleeps.
#[derive(Clone)]
struct ObserverTuning {
    setup_timeout: Duration,
    timeout_ladder_base: Duration,
    setup_gate: Option<Arc<SetupGate>>,
    suppress_canary: bool,
}

impl Default for ObserverTuning {
    fn default() -> Self {
        ObserverTuning {
            setup_timeout: SETUP_TIMEOUT,
            timeout_ladder_base: TIMEOUT_LADDER_BASE,
            setup_gate: None,
            suppress_canary: false,
        }
    }
}

/// A latch the blocking setup waits on before walking
/// (tests only in practice): closed parks setup past its
/// deadline; the wait still honors the attempt stop flag.
struct SetupGate {
    open: AtomicBool,
}

impl SetupGate {
    fn wait(&self, stop: &AtomicBool) {
        while !self.open.load(Ordering::SeqCst) && !stop.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}
#[cfg(target_os = "linux")]
const MAX_WATCHES: usize = 8192;

/// Native watcher -> observer loop signal. `Restart` means the
/// watch topology is broken (root/git-root moved or deleted, queue
/// overflow, runtime watch failure): the reader thread exits after
/// delivering it and the loop rebuilds the watcher, or degrades to
/// polling with native retry when the root is not back yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Notify {
    Changed,
    Restart,
}

/// Aggregate health for one observation (docs/file-observation.md:
/// runtime metrics, no path lists or watcher handles). Linux
/// backend keeps no per-file inventory, so native tracked-file
/// counters are not modelled here.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ObservationHealth {
    pub native_active: bool,
    pub polling: bool,
    pub signals: u64,
    pub refreshes: u64,
    pub publishes: u64,
    pub restarts: u64,
    pub refresh_failures: u64,
    pub setup_timeouts: u64,
    pub canary_failures: u64,
}

#[derive(Default)]
struct HealthInner {
    native_active: AtomicBool,
    polling: AtomicBool,
    signals: AtomicU64,
    refreshes: AtomicU64,
    publishes: AtomicU64,
    restarts: AtomicU64,
    refresh_failures: AtomicU64,
    setup_timeouts: AtomicU64,
    canary_failures: AtomicU64,
}

impl HealthInner {
    fn snapshot(&self) -> ObservationHealth {
        ObservationHealth {
            native_active: self.native_active.load(Ordering::SeqCst),
            polling: self.polling.load(Ordering::SeqCst),
            signals: self.signals.load(Ordering::SeqCst),
            refreshes: self.refreshes.load(Ordering::SeqCst),
            publishes: self.publishes.load(Ordering::SeqCst),
            restarts: self.restarts.load(Ordering::SeqCst),
            refresh_failures: self.refresh_failures.load(Ordering::SeqCst),
            setup_timeouts: self.setup_timeouts.load(Ordering::SeqCst),
            canary_failures: self.canary_failures.load(Ordering::SeqCst),
        }
    }
    fn set_mode(&self, polling: bool) {
        self.polling.store(polling, Ordering::SeqCst);
        self.native_active.store(!polling, Ordering::SeqCst);
    }
}

/// Per-observation publish gate: the generation check that keeps
/// the unsubscribe barrier when the join wait is bounded. Teardown
/// marks the gate removed before waiting; every publish this
/// observation can make (observer loop, forgeWeb republish waiter)
/// goes through [`Self::publish`], which checks and publishes under
/// the same lock the mark takes, so a publish either lands before
/// the mark or not at all — never after a bounded unsubscribe has
/// given up on a task still stuck in hung git work. Publishing
/// never blocks and runs no callbacks, so holding the lock across
/// it cannot deadlock against teardown.
#[derive(Default)]
pub(crate) struct ObservationGate {
    removed: Mutex<bool>,
}

impl ObservationGate {
    fn mark_removed(&self) {
        *self.removed.lock().expect("observation gate") = true;
    }

    pub(crate) fn is_removed(&self) -> bool {
        *self.removed.lock().expect("observation gate")
    }

    /// Publish unless teardown has marked this observation
    /// removed. Returns whether the event was published.
    pub(crate) fn publish(&self, bus: &crate::events::EventBus, event: CoreEvent) -> bool {
        let removed = self.removed.lock().expect("observation gate");
        if *removed {
            return false;
        }
        bus.publish(event);
        true
    }
}

/// Waiter ids are unique per observation, not just per workspace:
/// replacing an observation must not let the old teardown cancel
/// the new observation's forgeWeb waiter (or vice versa).
static NEXT_OBSERVATION_ID: AtomicU64 = AtomicU64::new(1);

/// One live workspace observation. Dropping without `unsubscribe`
/// still stops the task and closes its publish gate, but only
/// `unsubscribe` waits for the task to end.
pub struct WorkspaceObservation {
    workspace_id: String,
    waiter_id: String,
    gate: Arc<ObservationGate>,
    shutdown: Option<oneshot::Sender<()>>,
    task: Option<tokio::task::JoinHandle<()>>,
    health: Arc<HealthInner>,
    /// `begin_teardown` already ran: a resumed stop re-joining
    /// this observation must not cancel forgeWeb waiters again
    /// (the bare-workspace-id cancel could hit a waiter's
    /// successor) or re-signal.
    teardown_begun: bool,
}

impl WorkspaceObservation {
    pub fn health(&self) -> ObservationHealth {
        self.health.snapshot()
    }

    pub(crate) fn workspace_id(&self) -> &str {
        &self.workspace_id
    }

    /// Close the publish gate and signal shutdown, synchronously:
    /// after this returns, no event from this observation can
    /// publish, whether or not the task has unwound yet. Also
    /// cancels forgeWeb waiters — this observation's own (unique
    /// id) and any registered under the bare workspace id by
    /// read paths, as before — so no republish lands after the
    /// barrier; a waiter registered later by an in-flight refresh
    /// is stopped by the gate in its callback instead.
    /// Idempotent: core stop begins teardown for every drained
    /// observation up front, then joins them in parallel, and a
    /// resumed stop re-joins the same observations after an
    /// aborted join — neither may repeat the waiter cancels.
    pub(crate) fn begin_teardown(&mut self) {
        if self.teardown_begun {
            return;
        }
        self.teardown_begun = true;
        self.gate.mark_removed();
        crate::forge_web::global().cancel_waiter(&self.waiter_id);
        crate::forge_web::global().cancel_waiter(&self.workspace_id);
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
    }

    /// Join the observer task after [`Self::begin_teardown`],
    /// borrowing the handle instead of taking it: dropping this
    /// future mid-join (an aborted stop) leaves the handle in
    /// place, so the resumed stop can join again instead of the
    /// task being detached by the abort. The handle is cleared
    /// only once the join actually settles. Callers bound the
    /// wait; past their deadline they drop the observation,
    /// which detaches the task behind its closed gate.
    pub(crate) async fn join_teardown(&mut self) {
        self.begin_teardown();
        if let Some(task) = self.task.as_mut() {
            let _ = std::pin::Pin::new(task).await;
            self.task = None;
        }
    }

    /// Assembled fake for core-stop tests: a caller-supplied
    /// task (hung, publish-attempting) and gate, planted in the
    /// core's observation map without a real watcher.
    #[cfg(test)]
    pub(crate) fn assembled_for_test(
        workspace_id: String,
        gate: Arc<ObservationGate>,
        shutdown: oneshot::Sender<()>,
        task: tokio::task::JoinHandle<()>,
    ) -> Self {
        let waiter_id = format!("{workspace_id}#test");
        WorkspaceObservation {
            workspace_id,
            waiter_id,
            gate,
            shutdown: Some(shutdown),
            task: Some(task),
            health: Arc::new(HealthInner::default()),
            teardown_begun: false,
        }
    }

    /// Awaited teardown barrier: after this resolves, no scan,
    /// queued event, native handle, or callback remains. Safe after
    /// the root was renamed or removed. The gate closes when this
    /// is called, not when the returned future is first polled, so
    /// wrapping it in a caller timeout cannot reopen a publish
    /// window; dropping the future detaches the task, which still
    /// exits on its shutdown signal.
    pub fn unsubscribe(mut self) -> impl std::future::Future<Output = ()> {
        self.begin_teardown();
        let task = self.task.take();
        async move {
            if let Some(task) = task {
                let _ = task.await;
            }
        }
    }

    /// Bounded teardown for lane-holding callers (workspace
    /// archive, observation replace): close the gate
    /// synchronously, then wait at most `deadline` for the task
    /// join. Returns `true` when the task joined. On `false` the
    /// task is abandoned — detached, never aborted, so it still
    /// joins its native watcher when the hung work returns — but
    /// the closed gate keeps the barrier: it cannot publish, and
    /// it rechecks the gate after each long await and exits
    /// instead of starting another refresh.
    pub fn unsubscribe_bounded(
        mut self,
        deadline: Duration,
    ) -> impl std::future::Future<Output = bool> {
        self.begin_teardown();
        let task = self.task.take();
        async move {
            match task {
                Some(task) => tokio::time::timeout(deadline, task).await.is_ok(),
                None => true,
            }
        }
    }
}

impl Drop for WorkspaceObservation {
    fn drop(&mut self) {
        self.begin_teardown();
        // Detach, do not abort: aborting the loop task at an await
        // point would skip the stop-flag store and watcher join at
        // the end of `observe_loop`, leaking the native reader
        // thread and its inotify fd. The shutdown signal ends the
        // loop, which joins the watcher itself; only `unsubscribe`
        // waits for that to finish.
        let _ = self.task.take();
    }
}

/// Subscribe one workspace root. The initial snapshot is the
/// baseline and is not published (consumers read initial state
/// after subscribing); later changes publish
/// `CoreEvent::WorkspaceGitStatus` only when the snapshot changed.
pub fn observe_workspace(
    workspace_id: String,
    cwd: String,
    bus: crate::events::EventBus,
) -> WorkspaceObservation {
    observe_workspace_with_ready(workspace_id, cwd, bus, None)
}

/// Same as [`observe_workspace`], plus a ready signal fired once the
/// baseline snapshot and watcher setup (including the setup re-read)
/// are complete. Tests await it instead of sleeping a fixed baseline
/// delay, which races setup on a loaded CI runner: a write landing
/// before the baseline is swallowed by it and the test times out.
pub(crate) fn observe_workspace_with_ready(
    workspace_id: String,
    cwd: String,
    bus: crate::events::EventBus,
    ready: Option<oneshot::Sender<()>>,
) -> WorkspaceObservation {
    observe_workspace_tuned(workspace_id, cwd, bus, ready, ObserverTuning::default())
}

fn observe_workspace_tuned(
    workspace_id: String,
    cwd: String,
    bus: crate::events::EventBus,
    ready: Option<oneshot::Sender<()>>,
    tuning: ObserverTuning,
) -> WorkspaceObservation {
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let health = Arc::new(HealthInner::default());
    let gate = Arc::new(ObservationGate::default());
    let waiter_id = format!(
        "{}#{}",
        workspace_id,
        NEXT_OBSERVATION_ID.fetch_add(1, Ordering::SeqCst)
    );
    let task = tokio::spawn(observe_loop(
        workspace_id.clone(),
        waiter_id.clone(),
        gate.clone(),
        cwd,
        bus,
        shutdown_rx,
        ready,
        health.clone(),
        tuning,
    ));
    WorkspaceObservation {
        workspace_id,
        waiter_id,
        gate,
        shutdown: Some(shutdown_tx),
        task: Some(task),
        health,
        teardown_begun: false,
    }
}

async fn refresh(
    workspace_id: &str,
    waiter_id: &str,
    gate: &Arc<ObservationGate>,
    cwd: &str,
    bus: &crate::events::EventBus,
) -> Option<WorkspaceGitStatus> {
    let id = workspace_id.to_string();
    let waiter_id = waiter_id.to_string();
    let gate = gate.clone();
    let cwd = cwd.to_string();
    let bus = bus.clone();
    tokio::task::spawn_blocking(move || {
        // Watcher-triggered refreshes are background-lane git work.
        crate::subprocess::with_git_priority(crate::subprocess::GitPriority::Background, || {
            // A pending forgeWeb reference lookup republishes the
            // enriched snapshot when it settles, even without a
            // file change in between. The waiter carries this
            // observation's gate: one registered by a refresh that
            // was still in flight when teardown cancelled waiters
            // must not publish after the barrier.
            let waiter = crate::orchestrator::forge_web_republish_waiter_gated(
                bus,
                id.clone(),
                cwd.clone(),
                Some((waiter_id, gate)),
            );
            workspace_git_status_waiter(Some(id), &cwd, Some(waiter)).ok()
        })
    })
    .await
    .ok()
    .flatten()
}

/// Resolve git dirs on the watcher-setup blocking thread (see
/// `start_native_watcher`): the `git rev-parse` subprocess and the
/// tree walk it feeds are one blocking unit, raced as a whole
/// against shutdown instead of awaiting each step in the loop.
#[cfg(target_os = "linux")]
fn git_dirs_blocking(cwd: &str) -> Option<(PathBuf, PathBuf)> {
    crate::subprocess::with_git_priority(crate::subprocess::GitPriority::Background, || {
        workspace_git_dirs(cwd)
    })
}

async fn ignored_roots(cwd: &str) -> Vec<PathBuf> {
    let cwd = cwd.to_string();
    tokio::task::spawn_blocking(move || {
        crate::subprocess::with_git_priority(crate::subprocess::GitPriority::Background, || {
            workspace_ignored_roots(&cwd)
        })
    })
    .await
    .unwrap_or_default()
}

/// Record `status` as the last published snapshot; returns true
/// when it changed and should publish. The baseline is seeded
/// without publishing by assigning `last` directly, never through
/// this helper.
fn note_snapshot(last: &mut Option<WorkspaceGitStatus>, status: &WorkspaceGitStatus) -> bool {
    if last.as_ref() == Some(status) {
        return false;
    }
    *last = Some(status.clone());
    true
}

#[allow(clippy::too_many_arguments)]
async fn observe_loop(
    workspace_id: String,
    waiter_id: String,
    gate: Arc<ObservationGate>,
    cwd: String,
    bus: crate::events::EventBus,
    mut shutdown: oneshot::Receiver<()>,
    ready: Option<oneshot::Sender<()>>,
    health: Arc<HealthInner>,
    tuning: ObserverTuning,
) {
    // The gate is rechecked after every long await (git refresh,
    // exclusion scan, watcher join): shutdown is only selected on
    // at the top of the loop, so without the recheck a task
    // abandoned by a bounded unsubscribe would start another
    // refresh — and could publish — after the barrier instead of
    // exiting as soon as the hung work returns.
    let mut last = refresh(&workspace_id, &waiter_id, &gate, &cwd, &bus).await;
    if gate.is_removed() {
        return;
    }
    let is_git = last.as_ref().map(|s| s.is_git_repository).unwrap_or(false);

    // Native watcher where available; `None` means degraded polling.
    let (notify_tx, mut notify_rx) = mpsc::channel::<Notify>(1);
    let mut exclusions = if is_git {
        ignored_roots(&cwd).await
    } else {
        Vec::new()
    };
    if gate.is_removed() {
        return;
    }
    // One generation counter for the whole subscription: every
    // native attempt captures the next value, and shutdown or
    // superseding an attempt bumps it, so a setup still walking
    // on its blocking thread is stale the moment it is replaced
    // or unsubscribed and can no longer install its reader.
    let generation = Arc::new(AtomicU64::new(0));
    let mut stop = Arc::new(AtomicBool::new(false));
    let mut retry = NativeRetryState::new();
    let mut watcher = if is_git {
        let expected = generation.fetch_add(1, Ordering::SeqCst) + 1;
        match start_native_watcher(
            cwd.clone(),
            exclusions.clone(),
            notify_tx.clone(),
            stop.clone(),
            generation.clone(),
            expected,
            &mut shutdown,
            &tuning,
            &health,
        )
        .await
        {
            NativeSetup::Watcher(watcher) => {
                if watcher.is_some() {
                    retry.note_installed();
                } else {
                    retry.note_failed();
                }
                watcher
            }
            NativeSetup::TimedOut => {
                health.setup_timeouts.fetch_add(1, Ordering::SeqCst);
                retry.note_timed_out(tuning.timeout_ladder_base);
                None
            }
            // Unsubscribed during setup: the stale attempt was
            // stopped and joined inside the helper; nothing was
            // installed and nothing may publish after this.
            NativeSetup::Shutdown => return,
        }
    } else {
        None
    };
    let mut polling = watcher.is_none();
    health.set_mode(polling);
    let mut poll_gap = POLL_MIN;

    // Setup race: the baseline was read before the watcher existed,
    // so a change landing during watcher setup produced no event
    // and would stay invisible until the next change. Re-read once
    // setup completes (docs/file-observation.md: WorkspaceGit
    // re-reads after observation setup) and publish if it moved.
    // Polling needs no re-read: its first tick compares against the
    // baseline the same way.
    if !polling {
        if let Some(status) = refresh(&workspace_id, &waiter_id, &gate, &cwd, &bus).await {
            if note_snapshot(&mut last, &status)
                && gate.publish(
                    &bus,
                    CoreEvent::WorkspaceGitStatus {
                        workspace_id: workspace_id.clone(),
                        status,
                    },
                )
            {
                health.publishes.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    if let Some(ready) = ready {
        let _ = ready.send(());
    }

    loop {
        let signal = if polling {
            tokio::select! {
                _ = &mut shutdown => break,
                _ = tokio::time::sleep(poll_gap) => Notify::Changed,
            }
        } else {
            tokio::select! {
                _ = &mut shutdown => break,
                msg = notify_rx.recv() => match msg {
                    Some(signal) => signal,
                    None => break,
                },
            }
        };
        // A restart signal rebuilds the watcher before anything
        // else: running the exclusion refresh first could fail on a
        // vanished root and strand the subscription in polling
        // without ever processing the restart.
        health.signals.fetch_add(1, Ordering::SeqCst);
        let mut restarted = false;
        if signal == Notify::Restart {
            health.restarts.fetch_add(1, Ordering::SeqCst);
            restarted = true;
            generation.fetch_add(1, Ordering::SeqCst);
            stop.store(true, Ordering::SeqCst);
            if let Some(old) = watcher.take() {
                let _ = tokio::task::spawn_blocking(move || {
                    let _ = old.join();
                })
                .await;
            }
            // The old reader has exited; drain its stale signals so
            // they cannot wake the new watcher generation.
            while notify_rx.try_recv().is_ok() {}
            exclusions = ignored_roots(&cwd).await;
            stop = Arc::new(AtomicBool::new(false));
            let expected = generation.fetch_add(1, Ordering::SeqCst) + 1;
            watcher = match start_native_watcher(
                cwd.clone(),
                exclusions.clone(),
                notify_tx.clone(),
                stop.clone(),
                generation.clone(),
                expected,
                &mut shutdown,
                &tuning,
                &health,
            )
            .await
            {
                NativeSetup::Watcher(watcher) => {
                    if watcher.is_some() {
                        retry.note_installed();
                    } else {
                        retry.note_failed();
                    }
                    watcher
                }
                NativeSetup::TimedOut => {
                    health.setup_timeouts.fetch_add(1, Ordering::SeqCst);
                    retry.note_timed_out(tuning.timeout_ladder_base);
                    None
                }
                NativeSetup::Shutdown => break,
            };
            // Root not recreated yet (or cap/error/timeout):
            // bounded polling retries native once a poll sees a
            // git repository and the retry clocks elapse.
            polling = watcher.is_none();
            health.set_mode(polling);
            poll_gap = POLL_MIN;
        }
        if gate.is_removed() {
            break;
        }
        // Refresh git-ignore exclusions on wakeup (ignore-file edits
        // and new directories both land here); a changed set restarts
        // the native watcher so pruning matches current ignore rules.
        if !restarted && watcher.is_some() {
            let current = ignored_roots(&cwd).await;
            if current != exclusions {
                exclusions = current;
                generation.fetch_add(1, Ordering::SeqCst);
                stop.store(true, Ordering::SeqCst);
                if let Some(old) = watcher.take() {
                    let _ = tokio::task::spawn_blocking(move || {
                        let _ = old.join();
                    })
                    .await;
                }
                // Drain the old generation's queued signals so
                // they cannot wake the new watcher.
                while notify_rx.try_recv().is_ok() {}
                stop = Arc::new(AtomicBool::new(false));
                let expected = generation.fetch_add(1, Ordering::SeqCst) + 1;
                watcher = match start_native_watcher(
                    cwd.clone(),
                    exclusions.clone(),
                    notify_tx.clone(),
                    stop.clone(),
                    generation.clone(),
                    expected,
                    &mut shutdown,
                    &tuning,
                    &health,
                )
                .await
                {
                    NativeSetup::Watcher(watcher) => {
                        if watcher.is_some() {
                            retry.note_installed();
                        } else {
                            retry.note_failed();
                        }
                        watcher
                    }
                    NativeSetup::TimedOut => {
                        health.setup_timeouts.fetch_add(1, Ordering::SeqCst);
                        retry.note_timed_out(tuning.timeout_ladder_base);
                        None
                    }
                    NativeSetup::Shutdown => break,
                };
                if watcher.is_none() {
                    // Restart failed (cap/error/timeout): degrade
                    // to bounded polling rather than retaining a
                    // half-pruned watcher; the polling path
                    // retries native once a poll sees a git
                    // repository and the retry clocks elapse.
                    polling = true;
                    health.set_mode(polling);
                    poll_gap = POLL_MIN;
                    while notify_rx.try_recv().is_ok() {}
                }
            }
        }
        if gate.is_removed() {
            break;
        }
        health.refreshes.fetch_add(1, Ordering::SeqCst);
        let Some(status) = refresh(&workspace_id, &waiter_id, &gate, &cwd, &bus).await else {
            health.refresh_failures.fetch_add(1, Ordering::SeqCst);
            if gate.is_removed() {
                break;
            }
            // Root disappeared mid-flight: keep the last snapshot,
            // stay subscribed, teardown remains safe.
            if polling {
                poll_gap = (poll_gap * 2).min(POLL_MAX);
            }
            continue;
        };
        // Teardown landed while the refresh was in hung git work:
        // publish nothing, install no watcher, exit to the join
        // below. The gate would suppress the publish anyway; this
        // keeps the abandoned task from doing more work first.
        if gate.is_removed() {
            break;
        }
        // Polling-to-native retry: a root that was not a git
        // repository at subscribe time (or whose watcher setup
        // failed) gets a native watcher once a poll sees a git
        // repository, instead of polling for the whole
        // subscription. A failed retry stays on polling cadence.
        if !restarted && polling && status.is_git_repository && retry.retry_due() {
            exclusions = ignored_roots(&cwd).await;
            stop = Arc::new(AtomicBool::new(false));
            let expected = generation.fetch_add(1, Ordering::SeqCst) + 1;
            watcher = match start_native_watcher(
                cwd.clone(),
                exclusions.clone(),
                notify_tx.clone(),
                stop.clone(),
                generation.clone(),
                expected,
                &mut shutdown,
                &tuning,
                &health,
            )
            .await
            {
                NativeSetup::Watcher(watcher) => {
                    if watcher.is_some() {
                        retry.note_installed();
                    } else {
                        retry.note_failed();
                    }
                    watcher
                }
                NativeSetup::TimedOut => {
                    health.setup_timeouts.fetch_add(1, Ordering::SeqCst);
                    retry.note_timed_out(tuning.timeout_ladder_base);
                    None
                }
                NativeSetup::Shutdown => break,
            };
            polling = watcher.is_none();
            health.set_mode(polling);
        }
        if !note_snapshot(&mut last, &status) {
            if polling {
                poll_gap = (poll_gap * 2).min(POLL_MAX);
            }
            continue;
        }
        poll_gap = POLL_MIN;
        if gate.publish(
            &bus,
            CoreEvent::WorkspaceGitStatus {
                workspace_id: workspace_id.clone(),
                status,
            },
        ) {
            health.publishes.fetch_add(1, Ordering::SeqCst);
        }
    }

    generation.fetch_add(1, Ordering::SeqCst);
    stop.store(true, Ordering::SeqCst);
    if let Some(watcher) = watcher {
        // The blocking reader polls the stop flag and exits on its
        // own; joining here makes unsubscribe a real barrier for
        // the native handle too.
        let _ = tokio::task::spawn_blocking(move || {
            let _ = watcher.join();
        })
        .await;
    }
}

/// Outcome of one native setup attempt. `Watcher(None)` is the
/// degraded-polling outcome (cap, setup error, non-Linux, or a
/// panicked setup thread); `Shutdown` means unsubscribe won the
/// race and the caller must tear down instead of installing.
enum NativeSetup {
    Watcher(Option<std::thread::JoinHandle<()>>),
    /// The attempt missed its setup deadline and was aborted
    /// (generation bumped, stop set, installed handle
    /// joined); the subscription degrades to polling on the
    /// recovery ladder.
    TimedOut,
    Shutdown,
}

/// Run one native setup attempt on a blocking thread, raced
/// against shutdown. The walk itself is synchronous filesystem
/// work over up to the watch cap; running it in the async loop
/// stalled the runtime worker and delayed unsubscribe behind
/// the whole walk. On shutdown the attempt is made stale
/// (generation bump + stop) before waiting for it, so its walk
/// aborts at the next entry and its install check fails; a
/// reader installed in the narrow race before the bump is
/// joined here, so no native handle outlives the barrier.
#[allow(clippy::too_many_arguments)]
async fn start_native_watcher(
    cwd: String,
    exclusions: Vec<PathBuf>,
    notify: mpsc::Sender<Notify>,
    stop: Arc<AtomicBool>,
    generation: Arc<AtomicU64>,
    expected: u64,
    shutdown: &mut oneshot::Receiver<()>,
    tuning: &ObserverTuning,
    health: &Arc<HealthInner>,
) -> NativeSetup {
    let setup_stop = stop.clone();
    let setup_generation = generation.clone();
    let setup_tuning = tuning.clone();
    let setup_health = health.clone();
    let task = tokio::task::spawn_blocking(move || {
        setup_native_watcher_blocking(
            &cwd,
            exclusions,
            notify,
            setup_stop,
            setup_generation,
            expected,
            &setup_tuning,
            &setup_health,
        )
    });
    await_native_setup(task, &stop, &generation, shutdown, tuning.setup_timeout).await
}

/// Race a spawned setup task against shutdown. Split from
/// `start_native_watcher` so tests can drive the race with a
/// controlled blocking closure instead of filesystem timing.
async fn await_native_setup(
    mut task: tokio::task::JoinHandle<Option<std::thread::JoinHandle<()>>>,
    stop: &Arc<AtomicBool>,
    generation: &Arc<AtomicU64>,
    shutdown: &mut oneshot::Receiver<()>,
    deadline: Duration,
) -> NativeSetup {
    // Abort unwinding shared by shutdown and the setup
    // deadline: make the attempt stale, then wait for its
    // walk to notice. The walk checks stop/generation per
    // entry and again before installing its reader, so this
    // wait is the abort unwinding, not the rest of the tree.
    // A handle installed before the bump is joined, never
    // dropped detached.
    async fn abort_setup(
        task: tokio::task::JoinHandle<Option<std::thread::JoinHandle<()>>>,
        stop: &Arc<AtomicBool>,
        generation: &Arc<AtomicU64>,
    ) {
        generation.fetch_add(1, Ordering::SeqCst);
        stop.store(true, Ordering::SeqCst);
        if let Ok(Some(installed)) = task.await {
            let _ = tokio::task::spawn_blocking(move || {
                let _ = installed.join();
            })
            .await;
        }
    }
    tokio::select! {
        // Shutdown first: if both are ready, the subscription is
        // ending and the setup result must not be installed.
        biased;
        _ = shutdown => {
            abort_setup(task, stop, generation).await;
            NativeSetup::Shutdown
        }
        result = &mut task => {
            // A panicked setup thread degrades to polling like
            // any other setup failure, never a dead loop.
            NativeSetup::Watcher(result.ok().flatten())
        }
        // Setup deadline (docs/file-observation.md): abort the
        // attempt instead of letting an abandoned scan keep
        // walking; the caller degrades to polling on the
        // recovery ladder.
        _ = tokio::time::sleep(deadline) => {
            abort_setup(task, stop, generation).await;
            NativeSetup::TimedOut
        }
    }
}

/// The blocking half of setup: resolve git dirs and walk the
/// tree, aborting as soon as the attempt goes stale. `None`
/// degrades to bounded polling.
#[cfg(target_os = "linux")]
#[allow(clippy::too_many_arguments)]
fn setup_native_watcher_blocking(
    cwd: &str,
    exclusions: Vec<PathBuf>,
    notify: mpsc::Sender<Notify>,
    stop: Arc<AtomicBool>,
    generation: Arc<AtomicU64>,
    expected: u64,
    tuning: &ObserverTuning,
    health: &Arc<HealthInner>,
) -> Option<std::thread::JoinHandle<()>> {
    if let Some(gate) = &tuning.setup_gate {
        gate.wait(&stop);
    }
    if stop.load(Ordering::SeqCst) || generation.load(Ordering::SeqCst) != expected {
        return None;
    }
    let git_dirs = git_dirs_blocking(cwd);
    linux::start(
        PathBuf::from(cwd),
        git_dirs,
        exclusions,
        notify,
        stop,
        generation,
        expected,
        tuning.suppress_canary,
        health,
    )
}

#[cfg(not(target_os = "linux"))]
fn setup_native_watcher_blocking(
    _cwd: &str,
    _exclusions: Vec<PathBuf>,
    _notify: mpsc::Sender<Notify>,
    _stop: Arc<AtomicBool>,
    _generation: Arc<AtomicU64>,
    _expected: u64,
    _tuning: &ObserverTuning,
    _health: &Arc<HealthInner>,
) -> Option<std::thread::JoinHandle<()>> {
    None
}

#[cfg(target_os = "linux")]
mod linux {
    use super::{Notify, Path, PathBuf, DEBOUNCE, DEBOUNCE_MAX_WAIT, MAX_WATCHES};
    use agents_git::git_metadata_event_rules::{
        classify_git_metadata_path, get_pruned_git_metadata_paths, GitMetadataEffect,
        GitMetadataScope,
    };
    use std::collections::{HashMap, HashSet};
    use std::ffi::{CString, OsStr};
    use std::os::unix::ffi::OsStrExt;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};
    use tokio::sync::mpsc;

    const MASK: u32 = libc::IN_MODIFY
        | libc::IN_CREATE
        | libc::IN_DELETE
        | libc::IN_MOVED_FROM
        | libc::IN_MOVED_TO
        | libc::IN_ATTRIB
        | libc::IN_DELETE_SELF
        | libc::IN_MOVE_SELF;

    /// Which classifier scope a watched git root belongs to. A plain
    /// repository's git dir is also its common dir (`Both`).
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Scope {
        Worktree,
        Common,
        Both,
    }

    /// Why adding a watch failed. `Churn` is a directory that
    /// vanished before its queued event was processed (routine in
    /// builds); `Cap`/`Fatal` mean the topology cannot be kept
    /// complete and the watcher must restart (degrading to polling
    /// when the restart hits the same wall); `Stale` is this
    /// attempt's generation superseded or stopped (unsubscribe /
    /// replacement), so the walk aborts and nothing installs.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum AddError {
        Cap,
        Churn,
        Fatal,
        Stale,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Action {
        None,
        Pending,
        Restart,
    }

    struct Watcher {
        fd: i32,
        /// watch descriptor -> directory path
        dirs: HashMap<i32, PathBuf>,
        /// directory path -> watch descriptor index, so
        /// `add_watch` membership is O(1) instead of scanning
        /// every watched dir per add (O(n^2) setup at the cap).
        dir_index: HashMap<PathBuf, i32>,
        /// parent dir -> watched child dirs, so subtree removal
        /// is O(subtree), not O(all watches) per delete event.
        children: HashMap<PathBuf, HashSet<PathBuf>>,
        /// Cached pruned git-metadata rel paths per scope
        /// (sorted; binary-searched), built once at start.
        pruned_cache: [Vec<String>; 3],
        /// Watch descriptors of the workspace root and git roots:
        /// losing one breaks the topology, not just a subtree.
        top_wds: HashSet<i32>,
        /// Count of `IN_IGNORED` events still owed for watches this
        /// watcher removed itself. A queued `IN_IGNORED` must not
        /// delete a newer mapping that reused the same descriptor.
        tombstones: HashMap<i32, u32>,
        max_watches: usize,
        root: PathBuf,
        /// Git metadata roots outside (or inside) the working tree:
        /// `(git_dir, Worktree)`, `(common_dir, Common)`, deduped to
        /// `Both` for a plain repository. Linked worktrees and
        /// submodules keep HEAD/index/refs here, not under `root`.
        git_roots: Vec<(PathBuf, Scope)>,
        /// Fully git-ignored directory roots: never watched, events
        /// below them never relevant. A set: membership is checked
        /// per ancestor of a path, not per exclusion root.
        exclusions: HashSet<PathBuf>,
        /// This attempt's stop flag and generation: checked per
        /// streamed entry during setup (and runtime subtree
        /// scans) and again before the reader installs, so a
        /// superseded or unsubscribed attempt aborts instead of
        /// finishing its walk or leaking a watcher.
        stop: Arc<AtomicBool>,
        generation: Arc<AtomicU64>,
        expected_generation: u64,
        /// Entries streamed by `add_tree`, for tests proving an
        /// over-cap tree is abandoned early instead of scanned.
        #[cfg(test)]
        scanned_entries: usize,
    }

    impl Watcher {
        fn stale(&self) -> bool {
            self.stop.load(Ordering::SeqCst)
                || self.generation.load(Ordering::SeqCst) != self.expected_generation
        }

        fn excluded(&self, path: &Path) -> bool {
            path.ancestors()
                .any(|ancestor| self.exclusions.contains(ancestor))
        }

        /// Drop one wd mapping and its index entry.
        fn forget_dir(&mut self, wd: i32) {
            if let Some(dir) = self.dirs.remove(&wd) {
                if self.dir_index.get(&dir) == Some(&wd) {
                    self.dir_index.remove(&dir);
                }
                if let Some(parent) = dir.parent() {
                    if let Some(siblings) = self.children.get_mut(parent) {
                        siblings.remove(&dir);
                    }
                }
            }
        }

        fn add_watch(&mut self, dir: &Path) -> Result<i32, AddError> {
            let already = self.dir_index.contains_key(dir);
            if !already && self.dirs.len() >= self.max_watches {
                return Err(AddError::Cap);
            }
            let c_path = CString::new(dir.as_os_str().as_bytes()).map_err(|_| AddError::Fatal)?;
            let wd = unsafe { libc::inotify_add_watch(self.fd, c_path.as_ptr(), MASK) };
            if wd < 0 {
                return Err(match std::io::Error::last_os_error().raw_os_error() {
                    Some(libc::ENOENT) | Some(libc::ENOTDIR) => AddError::Churn,
                    Some(libc::ENOSPC) => AddError::Cap,
                    _ => AddError::Fatal,
                });
            }
            if let Some(old) = self.dirs.insert(wd, dir.to_path_buf()) {
                if old.as_path() != dir && self.dir_index.get(&old) == Some(&wd) {
                    self.dir_index.remove(&old);
                }
            }
            self.dir_index.insert(dir.to_path_buf(), wd);
            if let Some(parent) = dir.parent() {
                self.children
                    .entry(parent.to_path_buf())
                    .or_default()
                    .insert(dir.to_path_buf());
            }
            Ok(wd)
        }

        /// Watch `dir` and every subdirectory below it, returning
        /// the top watch descriptor. `scope` is `None` for the
        /// working tree (git roots and ignored trees pruned) and
        /// the classifier scope for a git metadata root (kernel
        /// pruned paths skipped). A subdirectory that vanished
        /// mid-scan is churn and skipped; cap/permission failures
        /// propagate.
        fn add_tree(&mut self, dir: &Path, scope: Option<Scope>) -> Result<i32, AddError> {
            // Iterative walk: directory depth is filesystem data,
            // not call stack — a tree nested near PATH_MAX must
            // not overflow the watcher thread. Error semantics:
            // churn subdirectories are skipped, cap/permission
            // failures propagate, a stale attempt aborts.
            //
            // Entries stream one at a time and each subdirectory
            // is watched as it is seen. Collecting a directory's
            // subdirectories first made memory and scan time
            // unbounded in that directory's fan-out: a flat tree
            // with far more subdirectories than the watch cap
            // was fully collected before the cap was ever
            // checked. Streaming stops at the first subdirectory
            // over budget, so setup work and memory stay bounded
            // by the cap (the stack only holds watched dirs).
            // Sibling descent order is stack order, not read_dir
            // order; the installed watch set is the same, and an
            // over-cap walk degrades whole, never partial.
            if self.stale() {
                return Err(AddError::Stale);
            }
            let top_wd = self.add_watch(dir)?;
            let mut stack: Vec<PathBuf> = vec![dir.to_path_buf()];
            while let Some(current) = stack.pop() {
                if self.stale() {
                    return Err(AddError::Stale);
                }
                let entries = match std::fs::read_dir(&current) {
                    Ok(entries) => entries,
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => {
                        return Err(AddError::Fatal)
                    }
                    Err(_) => continue,
                };
                for entry in entries {
                    if self.stale() {
                        return Err(AddError::Stale);
                    }
                    #[cfg(test)]
                    {
                        self.scanned_entries += 1;
                    }
                    // An entry that vanished mid-scan is churn,
                    // same as a subdirectory add hitting ENOENT.
                    let Ok(entry) = entry else { continue };
                    let path = entry.path();
                    let is_dir = entry.file_type().map(|t| t.is_dir()).unwrap_or(false);
                    if is_dir && !self.pruned(&path, scope) {
                        match self.add_watch(&path) {
                            Ok(_) => stack.push(path),
                            Err(AddError::Churn) => {}
                            // Cap included: budget exhausted, stop
                            // streaming this directory (and the
                            // whole walk) instead of scanning the
                            // remaining fan-out.
                            Err(err) => return Err(err),
                        }
                    }
                }
            }
            Ok(top_wd)
        }

        /// Release every watch at or below `path`. Inotify watches
        /// follow the inode, so a directory moved out of the tree
        /// would otherwise keep consuming the watch cap and report
        /// events under its old path.
        fn remove_subtree(&mut self, path: &Path) {
            // O(subtree) via the children index; scanning every
            // watch per delete made bulk deletes quadratic.
            let mut stack = vec![path.to_path_buf()];
            let mut wds = Vec::new();
            while let Some(dir) = stack.pop() {
                if let Some(wd) = self.dir_index.get(&dir) {
                    wds.push(*wd);
                }
                if let Some(kids) = self.children.remove(&dir) {
                    stack.extend(kids);
                }
            }
            for wd in wds {
                self.forget_dir(wd);
                self.top_wds.remove(&wd);
                // The kernel queues IN_IGNORED for a removed watch
                // whether rm_watch succeeds or the watch was
                // already gone (EINVAL); count it either way so the
                // queued event cannot delete a reused descriptor's
                // newer mapping.
                *self.tombstones.entry(wd).or_insert(0) += 1;
                unsafe { libc::inotify_rm_watch(self.fd, wd) };
            }
        }

        fn contains_top_root(&self, path: &Path) -> bool {
            self.top_wds.iter().any(|wd| {
                self.dirs
                    .get(wd)
                    .map(|dir| dir.as_path() == path || dir.starts_with(path))
                    .unwrap_or(false)
            })
        }

        /// One inotify event. Topology repair is scoped: moved-in
        /// directories scan only their subtree, moved-out/deleted
        /// directories release theirs, and losing a top root (or
        /// the event queue overflowing, or a runtime watch failing
        /// for cap/permission reasons) restarts the watcher.
        fn handle_event(&mut self, mask: u32, wd: i32, name: &OsStr) -> Action {
            if mask & libc::IN_Q_OVERFLOW != 0 {
                // Events were lost; a snapshot refresh cannot repair
                // watches that were never installed.
                return Action::Restart;
            }
            if mask & libc::IN_IGNORED != 0 {
                if let Some(count) = self.tombstones.get_mut(&wd) {
                    if *count > 0 {
                        *count -= 1;
                        if *count == 0 {
                            // Last queued IN_IGNORED consumed:
                            // drop the entry instead of pinning
                            // a zero-count tombstone per wd ever
                            // removed (loop 59 L3).
                            self.tombstones.remove(&wd);
                        }
                        return Action::None;
                    }
                }
                self.forget_dir(wd);
                if self.top_wds.remove(&wd) {
                    return Action::Restart;
                }
                return Action::None;
            }
            let Some(dir) = self.dirs.get(&wd).cloned() else {
                return Action::None;
            };
            let path = if name.is_empty() {
                dir.clone()
            } else {
                dir.join(name)
            };
            if mask & (libc::IN_MOVE_SELF | libc::IN_DELETE_SELF | libc::IN_UNMOUNT) != 0 {
                if self.top_wds.contains(&wd) {
                    return Action::Restart;
                }
                if self.tombstones.get(&wd).copied().unwrap_or(0) > 0 {
                    // Stale self-event from a subtree already
                    // cleaned up via its parent's MOVED_FROM.
                    return Action::None;
                }
                self.remove_subtree(&dir);
                return Action::Pending;
            }
            if mask & (libc::IN_MOVED_FROM | libc::IN_DELETE) != 0 && mask & libc::IN_ISDIR != 0 {
                if self.contains_top_root(&path) {
                    return Action::Restart;
                }
                self.remove_subtree(&path);
                return Action::Pending;
            }
            if mask & (libc::IN_CREATE | libc::IN_MOVED_TO) != 0 && mask & libc::IN_ISDIR != 0 {
                let scope = self.git_scope(&path).map(|(_, scope)| scope);
                if !self.pruned(&path, scope) {
                    match self.add_tree(&path, scope) {
                        // Stale: this watcher is being replaced or
                        // torn down; the reader loop exits on the
                        // stop flag instead of restarting.
                        Ok(_) | Err(AddError::Churn) | Err(AddError::Stale) => {}
                        Err(AddError::Cap) | Err(AddError::Fatal) => return Action::Restart,
                    }
                }
            }
            if self.relevant(&path) {
                Action::Pending
            } else {
                Action::None
            }
        }

        fn pruned(&self, path: &Path, scope: Option<Scope>) -> bool {
            match scope {
                None => {
                    if self.excluded(path) {
                        return true;
                    }
                    // Git roots get their own scoped watch tree.
                    let could_be_git_root = self
                        .git_roots
                        .iter()
                        .any(|(root, _)| root.file_name() == path.file_name());
                    let canon = if could_be_git_root {
                        std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
                    } else {
                        path.to_path_buf()
                    };
                    if could_be_git_root && self.git_roots.iter().any(|(root, _)| *root == canon) {
                        return true;
                    }
                    // Fallback when git dirs could not be resolved:
                    // keep the historical `.git` subtree pruning.
                    if self.git_roots.is_empty() {
                        if let Ok(rel) = path.strip_prefix(&self.root) {
                            let rel = rel.to_string_lossy().replace('\\', "/");
                            return matches!(
                                rel.as_str(),
                                ".git/objects" | ".git/logs" | ".git/hooks" | ".git/worktrees"
                            );
                        }
                    }
                    false
                }
                Some(scope) => {
                    let Some((git_root, _)) = self
                        .git_roots
                        .iter()
                        .filter(|(root, _)| path.starts_with(root))
                        .max_by_key(|(root, _)| root.as_os_str().len())
                    else {
                        return true;
                    };
                    let Ok(rel) = path.strip_prefix(git_root) else {
                        return true;
                    };
                    let rel = rel.to_string_lossy().replace('\\', "/");
                    self.pruned_cache[match scope {
                        Scope::Worktree => 0,
                        Scope::Common => 1,
                        Scope::Both => 2,
                    }]
                    .binary_search(&rel)
                    .is_ok()
                }
            }
        }

        /// Scope of the git root containing `path`, longest prefix
        /// wins (a worktree git dir lives inside the common dir).
        fn git_scope(&self, path: &Path) -> Option<(PathBuf, Scope)> {
            self.git_roots
                .iter()
                .filter(|(root, _)| path.starts_with(root))
                .max_by_key(|(root, _)| root.as_os_str().len())
                .cloned()
        }

        /// Is this event relevant to the git snapshot? Working-tree
        /// events always are (outside ignored trees); git-metadata
        /// events go through the kernel classifier under their own
        /// scope so lock files and object churn stay silent.
        fn relevant(&self, path: &Path) -> bool {
            if let Some((git_root, scope)) = self.git_scope(path) {
                let Ok(rel) = path.strip_prefix(&git_root) else {
                    return true;
                };
                let rel = rel.to_string_lossy().replace('\\', "/");
                if rel.is_empty() {
                    return false;
                }
                let scopes: &[GitMetadataScope] = match scope {
                    Scope::Worktree => &[GitMetadataScope::Worktree],
                    Scope::Common => &[GitMetadataScope::Common],
                    Scope::Both => &[GitMetadataScope::Worktree, GitMetadataScope::Common],
                };
                return scopes.iter().any(|scope| {
                    classify_git_metadata_path(scope.clone(), &rel) != GitMetadataEffect::Ignore
                });
            }
            if self.excluded(path) {
                return false;
            }
            // Unresolved git dirs: historical `.git/` handling.
            if let Ok(rel) = path.strip_prefix(&self.root) {
                let rel = rel.to_string_lossy().replace('\\', "/");
                if let Some(meta) = rel.strip_prefix(".git/") {
                    return [GitMetadataScope::Worktree, GitMetadataScope::Common]
                        .iter()
                        .any(|scope| {
                            classify_git_metadata_path(scope.clone(), meta)
                                != GitMetadataEffect::Ignore
                        });
                }
                return rel != ".git";
            }
            true
        }
    }

    fn pruned_rel_paths(scope: Scope) -> Vec<String> {
        let mut paths = Vec::new();
        if matches!(scope, Scope::Worktree | Scope::Both) {
            paths.extend(get_pruned_git_metadata_paths(GitMetadataScope::Worktree));
        }
        if matches!(scope, Scope::Common | Scope::Both) {
            paths.extend(get_pruned_git_metadata_paths(GitMetadataScope::Common));
        }
        paths.sort();
        paths.dedup();
        paths
    }

    #[allow(clippy::too_many_arguments)]
    pub fn start(
        root: PathBuf,
        git_dirs: Option<(PathBuf, PathBuf)>,
        exclusions: Vec<PathBuf>,
        notify: mpsc::Sender<Notify>,
        stop: Arc<AtomicBool>,
        generation: Arc<AtomicU64>,
        expected_generation: u64,
        suppress_canary: bool,
        health: &super::HealthInner,
    ) -> Option<std::thread::JoinHandle<()>> {
        let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
        if fd < 0 {
            return None;
        }
        let git_roots = match git_dirs {
            Some((git_dir, common_dir)) if git_dir == common_dir => {
                vec![(git_dir, Scope::Both)]
            }
            Some((git_dir, common_dir)) => {
                vec![(git_dir, Scope::Worktree), (common_dir, Scope::Common)]
            }
            None => Vec::new(),
        };
        let mut watcher = Watcher {
            fd,
            dirs: HashMap::new(),
            dir_index: HashMap::new(),
            children: HashMap::new(),
            pruned_cache: [
                pruned_rel_paths(Scope::Worktree),
                pruned_rel_paths(Scope::Common),
                pruned_rel_paths(Scope::Both),
            ],
            top_wds: HashSet::new(),
            tombstones: HashMap::new(),
            max_watches: MAX_WATCHES,
            root: root.clone(),
            git_roots,
            exclusions: exclusions.into_iter().collect(),
            stop: stop.clone(),
            generation,
            expected_generation,
            #[cfg(test)]
            scanned_entries: 0,
        };
        let mut ok = match watcher.add_tree(&root, None) {
            Ok(top_wd) => {
                watcher.top_wds.insert(top_wd);
                true
            }
            Err(_) => false,
        };
        if ok {
            for (git_root, scope) in watcher.git_roots.clone() {
                // A git root inside the working tree was pruned from
                // the working-tree walk; watch it scoped here. Any
                // root failing (cap/error) degrades to polling.
                match watcher.add_tree(&git_root, Some(scope)) {
                    Ok(top_wd) => {
                        watcher.top_wds.insert(top_wd);
                    }
                    Err(_) => {
                        ok = false;
                        break;
                    }
                }
            }
        }
        // Git-directory canary (docs/file-observation.md):
        // verify each repository metadata root actually
        // delivers events before trusting the watcher. A
        // canary that does not round-trip means the watcher
        // is unavailable: degrade to polling like any setup
        // failure instead of silently missing git changes.
        if ok && !watcher.stale() {
            for (git_root, _scope) in watcher.git_roots.clone() {
                if !verify_canary(&watcher, &git_root, suppress_canary) {
                    health.canary_failures.fetch_add(1, Ordering::SeqCst);
                    ok = false;
                    break;
                }
            }
        }
        // Install check: an attempt made stale during the walk
        // (unsubscribe or a newer generation) must not spawn its
        // reader after the barrier, even if the walk itself
        // finished. The caller joins a handle installed in the
        // remaining race, and `run` rechecks stop before polling.
        if !ok || watcher.stale() {
            unsafe { libc::close(fd) };
            return None;
        }
        Some(std::thread::spawn(move || {
            run(watcher, notify, stop);
        }))
    }

    /// How long the canary event may take to round-trip
    /// before the watcher counts as unavailable.
    const CANARY_TIMEOUT: Duration = Duration::from_secs(2);

    /// One-shot canary: write a uniquely named file inside
    /// the git directory and require its event back on the
    /// git root's watch descriptor. The file is removed on
    /// every path and queued canary events are drained, so
    /// the canary itself never reaches the reader loop (and
    /// snapshot-change-only publishing would silence it
    /// anyway). `suppress` simulates a lost event for tests.
    fn verify_canary(watcher: &Watcher, git_root: &Path, suppress: bool) -> bool {
        use std::sync::atomic::AtomicU64 as Counter;
        static CANARY_COUNTER: Counter = Counter::new(0);
        let Some(&top_wd) = watcher.dir_index.get(git_root) else {
            return false;
        };
        let name = format!(
            ".agents-canary-{}-{}",
            std::process::id(),
            CANARY_COUNTER.fetch_add(1, Ordering::SeqCst)
        );
        let canary_path = git_root.join(&name);
        let created = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&canary_path);
        if created.is_err() {
            return false;
        }
        drop(created);
        let mut round_tripped = false;
        if !suppress {
            let deadline = Instant::now() + CANARY_TIMEOUT;
            let mut buf = vec![0u8; 64 * 1024];
            while Instant::now() < deadline && !watcher.stale() {
                let mut pfd = libc::pollfd {
                    fd: watcher.fd,
                    events: libc::POLLIN,
                    revents: 0,
                };
                let ready = unsafe { libc::poll(&mut pfd, 1, 50) };
                if ready <= 0 {
                    continue;
                }
                let n = unsafe {
                    libc::read(watcher.fd, buf.as_mut_ptr() as *mut libc::c_void, buf.len())
                };
                if n <= 0 {
                    continue;
                }
                let mut offset = 0usize;
                let total = n as usize;
                while offset + 16 <= total {
                    let wd = i32::from_ne_bytes(buf[offset..offset + 4].try_into().unwrap());
                    let name_len =
                        u32::from_ne_bytes(buf[offset + 12..offset + 16].try_into().unwrap())
                            as usize;
                    if wd == top_wd && name_len > 0 {
                        let raw = &buf[offset + 16..offset + 16 + name_len];
                        let end = raw.iter().position(|b| *b == 0).unwrap_or(raw.len());
                        if &raw[..end] == name.as_bytes() {
                            round_tripped = true;
                        }
                    }
                    offset += 16 + name_len;
                }
                if round_tripped {
                    break;
                }
            }
        }
        let _ = std::fs::remove_file(&canary_path);
        // Drain queued canary events (create/delete) so the
        // reader loop never sees them: give the delete event
        // a brief window to queue, then read to EAGAIN.
        let mut pfd = libc::pollfd {
            fd: watcher.fd,
            events: libc::POLLIN,
            revents: 0,
        };
        unsafe { libc::poll(&mut pfd, 1, 20) };
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            let n =
                unsafe { libc::read(watcher.fd, buf.as_mut_ptr() as *mut libc::c_void, buf.len()) };
            if n <= 0 {
                break;
            }
        }
        round_tripped
    }

    fn mark_pending(pending: &mut Option<(Instant, Instant)>) {
        let now = Instant::now();
        match pending {
            Some((_, last)) => *last = now,
            None => *pending = Some((now, now)),
        }
    }

    pub(crate) fn debounce_due(first: Instant, last: Instant, now: Instant) -> bool {
        now.duration_since(last) >= DEBOUNCE || now.duration_since(first) >= DEBOUNCE_MAX_WAIT
    }

    fn run(mut watcher: Watcher, notify: mpsc::Sender<Notify>, stop: Arc<AtomicBool>) {
        let mut buf = vec![0u8; 64 * 1024];
        // (first, last) relevant-event instants of the pending burst.
        let mut pending: Option<(Instant, Instant)> = None;
        while !stop.load(Ordering::SeqCst) {
            let mut pfd = libc::pollfd {
                fd: watcher.fd,
                events: libc::POLLIN,
                revents: 0,
            };
            let ready = unsafe { libc::poll(&mut pfd, 1, 100) };
            if ready > 0 {
                let n = unsafe {
                    libc::read(watcher.fd, buf.as_mut_ptr() as *mut libc::c_void, buf.len())
                };
                if n > 0 {
                    let mut offset = 0usize;
                    let total = n as usize;
                    while offset + 16 <= total {
                        let wd = i32::from_ne_bytes(buf[offset..offset + 4].try_into().unwrap());
                        let mask =
                            u32::from_ne_bytes(buf[offset + 4..offset + 8].try_into().unwrap());
                        let name_len =
                            u32::from_ne_bytes(buf[offset + 12..offset + 16].try_into().unwrap())
                                as usize;
                        // Keep raw bytes: a non-UTF8 directory
                        // name must reconstruct its real path,
                        // not a U+FFFD lookalike.
                        let name: &OsStr = if name_len > 0 {
                            let raw = &buf[offset + 16..offset + 16 + name_len];
                            let end = raw.iter().position(|b| *b == 0).unwrap_or(raw.len());
                            OsStr::from_bytes(&raw[..end])
                        } else {
                            OsStr::new("")
                        };
                        offset += 16 + name_len;
                        match watcher.handle_event(mask, wd, name) {
                            Action::None => {}
                            Action::Pending => mark_pending(&mut pending),
                            Action::Restart => {
                                // Deliver reliably: a coalesced
                                // Changed must not swallow the
                                // restart. The stop flag bounds the
                                // wait when the loop is shutting down
                                // and nobody is receiving.
                                loop {
                                    match notify.try_send(Notify::Restart) {
                                        Ok(()) => break,
                                        Err(mpsc::error::TrySendError::Full(_)) => {
                                            if stop.load(Ordering::SeqCst) {
                                                break;
                                            }
                                            std::thread::sleep(Duration::from_millis(10));
                                        }
                                        Err(mpsc::error::TrySendError::Closed(_)) => break,
                                    }
                                }
                                unsafe { libc::close(watcher.fd) };
                                return;
                            }
                        }
                    }
                }
            }
            // Trailing debounce with a max wait: one refresh per
            // burst, but a burst that never goes quiet still
            // refreshes every DEBOUNCE_MAX_WAIT.
            if let Some((first, last)) = pending {
                if debounce_due(first, last, Instant::now()) {
                    pending = None;
                    let _ = notify.try_send(Notify::Changed);
                }
            }
            let _ = Duration::from_millis(1);
        }
        unsafe { libc::close(watcher.fd) };
    }
    #[cfg(test)]
    mod tests {
        use super::*;

        fn watcher(root: &Path, max_watches: usize) -> Watcher {
            let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
            assert!(fd >= 0);
            Watcher {
                fd,
                dirs: HashMap::new(),
                dir_index: HashMap::new(),
                children: HashMap::new(),
                pruned_cache: [Vec::new(), Vec::new(), Vec::new()],
                top_wds: HashSet::new(),
                tombstones: HashMap::new(),
                max_watches,
                root: root.to_path_buf(),
                git_roots: Vec::new(),
                exclusions: HashSet::new(),
                stop: Arc::new(AtomicBool::new(false)),
                generation: Arc::new(AtomicU64::new(1)),
                expected_generation: 1,
                scanned_entries: 0,
            }
        }

        fn wd_of(watcher: &Watcher, path: &Path) -> i32 {
            *watcher
                .dirs
                .iter()
                .find(|(_, dir)| dir.as_path() == path)
                .map(|(wd, _)| wd)
                .unwrap()
        }

        #[test]
        fn remove_subtree_frees_watches_and_tombstone_spares_reused_wd() {
            let dir = tempfile::tempdir().unwrap();
            std::fs::create_dir_all(dir.path().join("sub/nested")).unwrap();
            let mut watcher = watcher(dir.path(), MAX_WATCHES);
            let top = watcher.add_tree(dir.path(), None).unwrap();
            watcher.top_wds.insert(top);
            assert_eq!(watcher.dirs.len(), 3);

            let sub = dir.path().join("sub");
            let sub_wd = wd_of(&watcher, &sub);
            watcher.remove_subtree(&sub);
            assert_eq!(watcher.dirs.len(), 1);
            // Index stays in sync with the wd map.
            assert_eq!(watcher.dir_index.len(), 1);
            assert!(watcher.dir_index.contains_key(dir.path()));
            assert!(!watcher.dir_index.contains_key(&sub));

            // A newer mapping reusing the descriptor survives the
            // queued IN_IGNORED from the removal; the next one (the
            // new watch's own removal) deletes it.
            watcher.dirs.insert(sub_wd, dir.path().join("elsewhere"));
            assert_eq!(
                watcher.handle_event(libc::IN_IGNORED, sub_wd, OsStr::new("")),
                Action::None
            );
            assert!(watcher.dirs.contains_key(&sub_wd));
            assert_eq!(
                watcher.handle_event(libc::IN_IGNORED, sub_wd, OsStr::new("")),
                Action::None
            );
            assert!(!watcher.dirs.contains_key(&sub_wd));
            unsafe { libc::close(watcher.fd) };
        }

        #[test]
        fn tombstone_entry_removed_when_count_reaches_zero() {
            // Loop 59 L3: tombstone entries must not linger at
            // count 0 forever — each watch/unwatch cycle would
            // otherwise pin one map entry for the watcher's life.
            let dir = tempfile::tempdir().unwrap();
            std::fs::create_dir_all(dir.path().join("sub/nested")).unwrap();
            let mut watcher = watcher(dir.path(), MAX_WATCHES);
            let top = watcher.add_tree(dir.path(), None).unwrap();
            watcher.top_wds.insert(top);
            let sub = dir.path().join("sub");
            let nested = sub.join("nested");
            let sub_wd = wd_of(&watcher, &sub);
            let nested_wd = wd_of(&watcher, &nested);
            watcher.remove_subtree(&sub);
            assert_eq!(watcher.tombstones.len(), 2);
            // The kernel's queued IN_IGNORED for each removed
            // watch consumes its tombstone; at zero the entry
            // itself goes away.
            for wd in [sub_wd, nested_wd] {
                assert_eq!(
                    watcher.handle_event(libc::IN_IGNORED, wd, OsStr::new("")),
                    Action::None
                );
            }
            assert!(
                watcher.tombstones.is_empty(),
                "tombstones at count 0 retained: {:?}",
                watcher.tombstones
            );
            unsafe { libc::close(watcher.fd) };
        }

        #[test]
        fn excluded_matches_ancestors_via_set() {
            let dir = tempfile::tempdir().unwrap();
            let mut watcher = watcher(dir.path(), MAX_WATCHES);
            watcher.exclusions.insert(dir.path().join("ignored"));
            assert!(watcher.excluded(&dir.path().join("ignored")));
            assert!(watcher.excluded(&dir.path().join("ignored/deep/file")));
            assert!(!watcher.excluded(&dir.path().join("ignored2/file")));
            assert!(!watcher.excluded(dir.path()));
            unsafe { libc::close(watcher.fd) };
        }

        #[test]
        fn cap_freed_by_move_out_and_create_over_cap_restarts() {
            let dir = tempfile::tempdir().unwrap();
            for name in ["a", "b"] {
                std::fs::create_dir_all(dir.path().join(name)).unwrap();
            }
            let mut watcher = watcher(dir.path(), 3);
            let top = watcher.add_tree(dir.path(), None).unwrap();
            watcher.top_wds.insert(top);
            assert_eq!(watcher.dirs.len(), 3);

            // Creating another directory over the cap restarts
            // instead of silently leaving it unwatched.
            std::fs::create_dir_all(dir.path().join("d")).unwrap();
            assert_eq!(
                watcher.handle_event(libc::IN_CREATE | libc::IN_ISDIR, top, OsStr::new("d")),
                Action::Restart
            );

            // Moving a subtree out frees cap for the new directory.
            assert_eq!(
                watcher.handle_event(libc::IN_MOVED_FROM | libc::IN_ISDIR, top, OsStr::new("a")),
                Action::Pending
            );
            assert_eq!(watcher.dirs.len(), 2);
            assert_eq!(
                watcher.handle_event(libc::IN_CREATE | libc::IN_ISDIR, top, OsStr::new("d")),
                Action::Pending
            );
            assert_eq!(watcher.dirs.len(), 3);
            unsafe { libc::close(watcher.fd) };
        }

        #[test]
        fn top_root_self_move_restarts_and_stale_self_event_ignored() {
            let dir = tempfile::tempdir().unwrap();
            std::fs::create_dir_all(dir.path().join("sub")).unwrap();
            let mut watcher = watcher(dir.path(), MAX_WATCHES);
            let top = watcher.add_tree(dir.path(), None).unwrap();
            watcher.top_wds.insert(top);
            assert_eq!(
                watcher.handle_event(libc::IN_MOVE_SELF, top, OsStr::new("")),
                Action::Restart
            );

            // Rename within the tree: MOVED_FROM cleans the subtree,
            // the later MOVE_SELF for the same descriptor is stale.
            let sub_wd = wd_of(&watcher, &dir.path().join("sub"));
            assert_eq!(
                watcher.handle_event(libc::IN_MOVED_FROM | libc::IN_ISDIR, top, OsStr::new("sub")),
                Action::Pending
            );
            assert_eq!(
                watcher.handle_event(libc::IN_MOVE_SELF, sub_wd, OsStr::new("")),
                Action::None
            );
            unsafe { libc::close(watcher.fd) };
        }

        #[test]
        fn non_utf8_dir_create_and_move_out_use_real_path() {
            let dir = tempfile::tempdir().unwrap();
            let mut watcher = watcher(dir.path(), MAX_WATCHES);
            let top = watcher.add_tree(dir.path(), None).unwrap();
            watcher.top_wds.insert(top);
            let name = OsStr::from_bytes(&[0xff, b'd']);
            std::fs::create_dir(dir.path().join(name)).unwrap();
            assert_eq!(
                watcher.handle_event(libc::IN_CREATE | libc::IN_ISDIR, top, name),
                Action::Pending
            );
            assert!(watcher.dir_index.contains_key(&dir.path().join(name)));
            assert_eq!(
                watcher.handle_event(libc::IN_MOVED_FROM | libc::IN_ISDIR, top, name),
                Action::Pending
            );
            assert!(!watcher.dir_index.contains_key(&dir.path().join(name)));
            assert_eq!(watcher.dirs.len(), 1);
            unsafe { libc::close(watcher.fd) };
        }

        #[test]
        fn add_tree_streams_and_stops_at_watch_budget() {
            // Flat fan-out far over the budget: collecting the
            // root's subdirectories before checking the cap would
            // scan (and allocate for) every one of them. Streaming
            // must stop at the first subdirectory over budget.
            let dir = tempfile::tempdir().unwrap();
            for i in 0..4096 {
                std::fs::create_dir(dir.path().join(format!("d{i:04}"))).unwrap();
            }
            let mut watcher = watcher(dir.path(), 8);
            assert_eq!(watcher.add_tree(dir.path(), None), Err(AddError::Cap));
            assert_eq!(watcher.dirs.len(), 8, "watches bounded by the budget");
            assert!(
                watcher.scanned_entries <= 16,
                "walk stopped early, scanned {} of 4096 entries",
                watcher.scanned_entries
            );
            unsafe { libc::close(watcher.fd) };
        }

        #[test]
        fn stale_attempt_aborts_walk_and_cannot_install() {
            let dir = tempfile::tempdir().unwrap();
            std::fs::create_dir_all(dir.path().join("sub")).unwrap();

            // Stop set before the walk: nothing is watched.
            let mut stopped_watcher = watcher(dir.path(), MAX_WATCHES);
            stopped_watcher.stop.store(true, Ordering::SeqCst);
            assert_eq!(
                stopped_watcher.add_tree(dir.path(), None),
                Err(AddError::Stale)
            );
            assert!(stopped_watcher.dirs.is_empty());
            assert_eq!(stopped_watcher.scanned_entries, 0);
            unsafe { libc::close(stopped_watcher.fd) };

            // Generation superseded before the walk: same abort.
            let mut superseded_watcher = watcher(dir.path(), MAX_WATCHES);
            superseded_watcher.generation.store(2, Ordering::SeqCst);
            assert_eq!(
                superseded_watcher.add_tree(dir.path(), None),
                Err(AddError::Stale)
            );
            assert!(superseded_watcher.dirs.is_empty());
            unsafe { libc::close(superseded_watcher.fd) };

            // A stale attempt reaching `start` installs no reader
            // (degrades to polling), whether staleness came from
            // the stop flag or a generation bump.
            let (notify_tx, _notify_rx) = mpsc::channel::<Notify>(1);
            let stopped = start(
                dir.path().to_path_buf(),
                None,
                Vec::new(),
                notify_tx.clone(),
                Arc::new(AtomicBool::new(true)),
                Arc::new(AtomicU64::new(1)),
                1,
                false,
                &super::super::HealthInner::default(),
            );
            assert!(stopped.is_none(), "stopped attempt must not install");
            let superseded = start(
                dir.path().to_path_buf(),
                None,
                Vec::new(),
                notify_tx,
                Arc::new(AtomicBool::new(false)),
                Arc::new(AtomicU64::new(2)),
                1,
                false,
                &super::super::HealthInner::default(),
            );
            assert!(superseded.is_none(), "superseded attempt must not install");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::EventBus;

    #[test]
    fn timeout_ladder_doubles_to_one_hour_cap() {
        // docs/file-observation.md: a timed-out directory
        // retries on the recovery ladder (30s doubling to
        // five minutes), each consecutive timeout doubling
        // again up to one hour.
        let delays: Vec<Duration> = (0..9)
            .map(|streak| next_timeout_delay(streak, TIMEOUT_LADDER_BASE))
            .collect();
        assert_eq!(
            delays,
            [
                Duration::from_secs(30),
                Duration::from_secs(60),
                Duration::from_secs(120),
                Duration::from_secs(240),
                Duration::from_secs(480),
                Duration::from_secs(960),
                Duration::from_secs(1920),
                Duration::from_secs(3600),
                Duration::from_secs(3600),
            ]
        );
    }

    #[tokio::test]
    async fn setup_timeout_aborts_attempt_and_reports_timed_out() {
        // The blocking setup parks until its stop flag is set
        // (only the deadline or shutdown can set it), then
        // returns a reader handle as if it installed in the
        // race. The deadline must abort the attempt exactly
        // like shutdown — stop + generation bump + join — and
        // report TimedOut, promptly at the deadline.
        let stop = Arc::new(AtomicBool::new(false));
        let generation = Arc::new(AtomicU64::new(1));
        let (_shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
        let (started_tx, started_rx) = std::sync::mpsc::channel::<()>();
        let setup_stop = stop.clone();
        let reader_finished = Arc::new(AtomicBool::new(false));
        let reader_flag = reader_finished.clone();
        let task = tokio::task::spawn_blocking(move || {
            let _ = started_tx.send(());
            while !setup_stop.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(1));
            }
            Some(std::thread::spawn(move || {
                reader_flag.store(true, Ordering::SeqCst);
            }))
        });
        let helper_stop = stop.clone();
        let helper_generation = generation.clone();
        let helper = tokio::spawn(async move {
            await_native_setup(
                task,
                &helper_stop,
                &helper_generation,
                &mut shutdown_rx,
                Duration::from_millis(50),
            )
            .await
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match started_rx.try_recv() {
                    Ok(()) => break,
                    Err(std::sync::mpsc::TryRecvError::Empty) => {
                        tokio::time::sleep(Duration::from_millis(1)).await
                    }
                    Err(err) => panic!("setup never started: {err}"),
                }
            }
        })
        .await
        .expect("setup in flight");
        let outcome = tokio::time::timeout(Duration::from_secs(5), helper)
            .await
            .expect("setup deadline resolves the attempt")
            .expect("helper task alive");
        assert!(matches!(outcome, NativeSetup::TimedOut), "deadline outcome");
        assert!(stop.load(Ordering::SeqCst), "attempt stopped at deadline");
        assert_eq!(generation.load(Ordering::SeqCst), 2, "attempt stale");
        assert!(
            reader_finished.load(Ordering::SeqCst),
            "handle installed in the race was joined before TimedOut"
        );
    }

    #[tokio::test]
    async fn observer_setup_timeout_degrades_then_recovers_on_ladder() {
        // Real git repo, setup gated shut past a short
        // injected deadline: subscribe resolves degraded
        // (polling, one setup timeout), then the ladder retry
        // installs the native watcher once the gate opens and
        // the streak resets.
        let dir = tempfile::tempdir().unwrap();
        git(dir.path(), &["init", "-b", "main"]);
        std::fs::write(dir.path().join("tracked.txt"), "one\n").unwrap();
        git(dir.path(), &["add", "tracked.txt"]);
        git(dir.path(), &["commit", "-m", "init"]);

        let gate = Arc::new(SetupGate {
            open: AtomicBool::new(false),
        });
        // The deadline is generous on purpose: the closed
        // gate holds attempt 1 past any deadline
        // deterministically, while attempt 2 runs real setup
        // (git subprocess + walk + canary) whose wall time
        // stretches under parallel test load and must not
        // race a tight injected deadline.
        let tuning = ObserverTuning {
            setup_timeout: Duration::from_secs(5),
            timeout_ladder_base: Duration::from_millis(100),
            setup_gate: Some(gate.clone()),
            suppress_canary: false,
        };
        let bus = EventBus::new();
        let mut rx = bus.subscribe();
        let cwd = dir.path().to_string_lossy().into_owned();
        let (ready_tx, ready_rx) = oneshot::channel::<()>();
        let observation =
            observe_workspace_tuned("ws-timeout".into(), cwd, bus, Some(ready_tx), tuning);
        tokio::time::timeout(Duration::from_secs(30), ready_rx)
            .await
            .expect("subscribe resolves degraded at the setup deadline")
            .expect("observer task alive");
        let health = observation.health();
        assert!(health.polling, "timed-out setup degrades: {health:?}");
        assert!(!health.native_active, "{health:?}");
        assert_eq!(health.setup_timeouts, 1, "{health:?}");

        // Open the gate: the ladder retry (100ms base) must
        // install the native watcher, and an accepted
        // subscription resets the streak (no second timeout).
        // The wait is a hang-guard, not a latency assertion:
        // the retry rides the 5s polling cadence plus git
        // subprocess refreshes, which stretch under parallel
        // test load; ladder timing itself is pinned by
        // `timeout_ladder_doubles_to_one_hour_cap`.
        gate.open.store(true, Ordering::SeqCst);
        tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                let health = observation.health();
                if health.native_active {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("ladder retry installs native watcher");
        let health = observation.health();
        assert!(
            health.setup_timeouts >= 1,
            "the gated attempt timed out: {health:?}"
        );

        // Native again: a change publishes on debounce time.
        std::fs::write(dir.path().join("tracked.txt"), "two\n").unwrap();
        let status = next_status(&mut rx).await;
        assert_eq!(status.modified_files, 1);
        observation.unsubscribe().await;
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn observer_canary_failure_degrades_to_polling() {
        // docs/file-observation.md: the git-directory canary
        // must round-trip through the subscription callback;
        // when it does not, the watcher is unavailable and
        // the subscription enters degraded polling. The
        // canary file is cleaned up either way.
        let dir = tempfile::tempdir().unwrap();
        git(dir.path(), &["init", "-b", "main"]);
        std::fs::write(dir.path().join("tracked.txt"), "one\n").unwrap();
        git(dir.path(), &["add", "tracked.txt"]);
        git(dir.path(), &["commit", "-m", "init"]);

        let tuning = ObserverTuning {
            suppress_canary: true,
            ..ObserverTuning::default()
        };
        let bus = EventBus::new();
        let cwd = dir.path().to_string_lossy().into_owned();
        let (ready_tx, ready_rx) = oneshot::channel::<()>();
        let observation =
            observe_workspace_tuned("ws-canary".into(), cwd, bus, Some(ready_tx), tuning);
        tokio::time::timeout(Duration::from_secs(10), ready_rx)
            .await
            .expect("observer ready within timeout")
            .expect("observer task alive");
        let health = observation.health();
        assert!(health.polling, "broken canary degrades: {health:?}");
        assert!(!health.native_active, "{health:?}");
        assert!(health.canary_failures >= 1, "{health:?}");
        assert!(
            canary_files(dir.path()).is_empty(),
            "canary cleaned up after failure: {:?}",
            canary_files(dir.path())
        );
        observation.unsubscribe().await;
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn observer_canary_success_keeps_native_and_cleans_up() {
        let dir = tempfile::tempdir().unwrap();
        git(dir.path(), &["init", "-b", "main"]);
        std::fs::write(dir.path().join("tracked.txt"), "one\n").unwrap();
        git(dir.path(), &["add", "tracked.txt"]);
        git(dir.path(), &["commit", "-m", "init"]);

        let bus = EventBus::new();
        let mut rx = bus.subscribe();
        let cwd = dir.path().to_string_lossy().into_owned();
        let observation = subscribe_ready("ws-canary-ok", cwd, bus).await;
        let health = observation.health();
        assert!(health.native_active, "canary round-trips: {health:?}");
        assert_eq!(health.canary_failures, 0, "{health:?}");
        assert!(
            canary_files(dir.path()).is_empty(),
            "canary removed after success: {:?}",
            canary_files(dir.path())
        );
        // The canary itself published nothing; a real change
        // still publishes on debounce time.
        assert!(rx.try_recv().is_err(), "canary must not publish");
        std::fs::write(dir.path().join("tracked.txt"), "two\n").unwrap();
        let status = next_status(&mut rx).await;
        assert_eq!(status.modified_files, 1);
        observation.unsubscribe().await;
    }

    fn canary_files(root: &Path) -> Vec<PathBuf> {
        let git_dir = root.join(".git");
        let mut found = Vec::new();
        if let Ok(entries) = std::fs::read_dir(&git_dir) {
            for entry in entries.flatten() {
                if entry
                    .file_name()
                    .to_string_lossy()
                    .starts_with(".agents-canary-")
                {
                    found.push(entry.path());
                }
            }
        }
        found
    }

    #[test]
    fn native_setup_backoff_doubles_to_cap() {
        let mut backoff = NATIVE_RETRY_MIN;
        let mut seen = vec![backoff];
        for _ in 0..5 {
            backoff = next_native_backoff(backoff);
            seen.push(backoff);
        }
        assert_eq!(
            seen,
            [
                Duration::from_secs(5),
                Duration::from_secs(10),
                Duration::from_secs(20),
                Duration::from_secs(40),
                Duration::from_secs(60),
                Duration::from_secs(60),
            ]
        );
    }

    #[tokio::test]
    async fn bounded_unsubscribe_abandons_hung_task_but_gate_keeps_barrier() {
        // The archive/replace lane must not wait out a hung-git
        // refresh (several sequential subprocess timeouts), but
        // abandoning the join must not reopen publishing: the
        // gate closes synchronously at teardown, so the task's
        // late publish attempt after it finally unwinds is
        // suppressed.
        let bus = EventBus::new();
        let mut rx = bus.subscribe();
        let gate = Arc::new(ObservationGate::default());
        assert!(gate.publish(
            &bus,
            CoreEvent::AgentState {
                agent_id: "before".into()
            }
        ));
        assert!(matches!(
            rx.recv().await.unwrap(),
            CoreEvent::AgentState { .. }
        ));

        let release = Arc::new(tokio::sync::Notify::new());
        let finished = Arc::new(AtomicBool::new(false));
        let task = {
            let release = release.clone();
            let finished = finished.clone();
            let gate = gate.clone();
            let bus = bus.clone();
            tokio::spawn(async move {
                // Stuck in refresh: ignores shutdown until released,
                // then tries to publish its stale snapshot.
                release.notified().await;
                gate.publish(
                    &bus,
                    CoreEvent::AgentState {
                        agent_id: "after".into(),
                    },
                );
                finished.store(true, Ordering::SeqCst);
            })
        };
        let (shutdown_tx, _shutdown_rx) = oneshot::channel::<()>();
        let observation = WorkspaceObservation {
            workspace_id: "ws-hung".into(),
            waiter_id: "ws-hung#test".into(),
            gate: gate.clone(),
            shutdown: Some(shutdown_tx),
            task: Some(task),
            health: Arc::new(HealthInner::default()),
            teardown_begun: false,
        };
        let started = std::time::Instant::now();
        let joined = observation
            .unsubscribe_bounded(Duration::from_millis(50))
            .await;
        assert!(!joined, "hung task is abandoned, not joined");
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "bounded wait returned at the deadline, not the task's pace"
        );
        assert!(gate.is_removed(), "gate closed before the wait");
        assert!(!gate.publish(
            &bus,
            CoreEvent::AgentState {
                agent_id: "late".into()
            }
        ));

        release.notify_one();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !finished.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("abandoned task unwinds once released");
        assert!(
            rx.try_recv().is_err(),
            "no event published after bounded unsubscribe"
        );

        // A task that ends promptly still joins inside the bound.
        let (shutdown_tx, _shutdown_rx) = oneshot::channel::<()>();
        let observation = WorkspaceObservation {
            workspace_id: "ws-prompt".into(),
            waiter_id: "ws-prompt#test".into(),
            gate: Arc::new(ObservationGate::default()),
            shutdown: Some(shutdown_tx),
            task: Some(tokio::spawn(async {})),
            health: Arc::new(HealthInner::default()),
            teardown_begun: false,
        };
        assert!(
            observation
                .unsubscribe_bounded(Duration::from_secs(5))
                .await,
            "prompt task joins"
        );
    }

    #[tokio::test]
    async fn forge_waiter_for_removed_observation_cannot_publish() {
        // A forgeWeb waiter registered by a refresh still in
        // flight when teardown cancelled waiters settles after the
        // barrier; its callback must not republish. A live
        // observation's waiter still does.
        let dir = tempfile::tempdir().unwrap();
        git(dir.path(), &["init", "-b", "main"]);
        let cwd = dir.path().to_string_lossy().into_owned();
        let bus = EventBus::new();
        let mut rx = bus.subscribe();

        let gate = Arc::new(ObservationGate::default());
        let (waiter_id, waiter) = crate::orchestrator::forge_web_republish_waiter_gated(
            bus.clone(),
            "ws-1".into(),
            cwd.clone(),
            Some(("ws-1#test".into(), gate.clone())),
        );
        assert_eq!(waiter_id, "ws-1#test", "unique per-observation id");
        gate.mark_removed();
        waiter();
        assert!(
            rx.try_recv().is_err(),
            "removed observation's waiter published"
        );

        let live_gate = Arc::new(ObservationGate::default());
        let (_waiter_id, waiter) = crate::orchestrator::forge_web_republish_waiter_gated(
            bus.clone(),
            "ws-1".into(),
            cwd,
            Some(("ws-1#live".into(), live_gate)),
        );
        waiter();
        let status = next_status(&mut rx).await;
        assert_eq!(status.workspace_id.as_deref(), Some("ws-1"));
    }

    #[tokio::test]
    async fn native_setup_shutdown_makes_attempt_stale_and_joins_installed_handle() {
        // Deterministic shutdown-during-setup: the blocking setup
        // signals it is walking, then waits for the stop flag
        // only unsubscribe can set, and finally returns a reader
        // handle as if it installed in the race before noticing.
        // The helper must make the attempt stale (stop +
        // generation bump), join that handle, and only then
        // report Shutdown — nothing installs past the barrier.
        let stop = Arc::new(AtomicBool::new(false));
        let generation = Arc::new(AtomicU64::new(1));
        let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
        let (started_tx, started_rx) = std::sync::mpsc::channel::<()>();
        let setup_stop = stop.clone();
        let reader_finished = Arc::new(AtomicBool::new(false));
        let reader_flag = reader_finished.clone();
        let task = tokio::task::spawn_blocking(move || {
            let _ = started_tx.send(());
            while !setup_stop.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(1));
            }
            Some(std::thread::spawn(move || {
                reader_flag.store(true, Ordering::SeqCst);
            }))
        });
        let helper_stop = stop.clone();
        let helper_generation = generation.clone();
        let helper = tokio::spawn(async move {
            await_native_setup(
                task,
                &helper_stop,
                &helper_generation,
                &mut shutdown_rx,
                SETUP_TIMEOUT,
            )
            .await
        });
        // Wait until setup is actually in flight, then unsubscribe.
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match started_rx.try_recv() {
                    Ok(()) => break,
                    Err(std::sync::mpsc::TryRecvError::Empty) => {
                        tokio::time::sleep(Duration::from_millis(1)).await
                    }
                    Err(err) => panic!("setup never started: {err}"),
                }
            }
        })
        .await
        .expect("setup in flight");
        let _ = shutdown_tx.send(());
        let outcome = tokio::time::timeout(Duration::from_secs(5), helper)
            .await
            .expect("shutdown during setup resolves promptly")
            .expect("helper task alive");
        assert!(matches!(outcome, NativeSetup::Shutdown));
        assert!(stop.load(Ordering::SeqCst), "attempt stopped");
        assert_eq!(generation.load(Ordering::SeqCst), 2, "attempt stale");
        assert!(
            reader_finished.load(Ordering::SeqCst),
            "handle installed in the race was joined before Shutdown"
        );

        // A setup that finishes first degrades to polling on
        // `None` instead of reporting shutdown.
        let stop = Arc::new(AtomicBool::new(false));
        let generation = Arc::new(AtomicU64::new(1));
        let (_shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
        let task = tokio::task::spawn_blocking(|| None);
        let outcome =
            await_native_setup(task, &stop, &generation, &mut shutdown_rx, SETUP_TIMEOUT).await;
        assert!(matches!(outcome, NativeSetup::Watcher(None)));
        assert!(!stop.load(Ordering::SeqCst));
        assert_eq!(generation.load(Ordering::SeqCst), 1);
    }

    fn git(dir: &Path, args: &[&str]) {
        let status = std::process::Command::new("git")
            .args(args)
            .current_dir(dir)
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.invalid")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.invalid")
            // Never inherit repo-redirecting GIT_* from the test
            // process environment (parallel tests / CI env).
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .env_remove("GIT_COMMON_DIR")
            .env_remove("GIT_INDEX_FILE")
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?} failed");
    }

    async fn next_status(rx: &mut crate::events::EventReceiver) -> WorkspaceGitStatus {
        next_status_where(rx, |_| true).await
    }

    /// Wait for a status satisfying `pred`, skipping intermediate
    /// snapshots (rename/move sequences can publish several).
    async fn next_status_where(
        rx: &mut crate::events::EventReceiver,
        pred: impl Fn(&WorkspaceGitStatus) -> bool,
    ) -> WorkspaceGitStatus {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match rx.recv().await.unwrap() {
                    CoreEvent::WorkspaceGitStatus { status, .. } if pred(&status) => return status,
                    _ => continue,
                }
            }
        })
        .await
        .expect("workspace git status event within timeout")
    }

    /// Subscribe and await baseline+watcher setup instead of sleeping.
    async fn subscribe_ready(id: &str, cwd: String, bus: EventBus) -> WorkspaceObservation {
        let (ready_tx, ready_rx) = oneshot::channel::<()>();
        let observation = observe_workspace_with_ready(id.into(), cwd, bus, Some(ready_tx));
        tokio::time::timeout(Duration::from_secs(10), ready_rx)
            .await
            .expect("observer ready within timeout")
            .expect("observer task alive");
        observation
    }

    /// Assert no status publishes for longer than the debounce window
    /// plus margin, so a late event cannot leak into the next assert.
    async fn assert_no_status(rx: &mut crate::events::EventReceiver, why: &str) {
        let deadline = tokio::time::Instant::now() + DEBOUNCE + Duration::from_millis(700);
        loop {
            match tokio::time::timeout_at(deadline, rx.recv()).await {
                Err(_) => return,
                Ok(Ok(CoreEvent::WorkspaceGitStatus { status, .. })) => {
                    panic!("{why}: unexpected status {status:?}")
                }
                Ok(Ok(_)) => continue,
                // Bus dropped (e.g. after unsubscribe): nothing can
                // publish anymore, which is the asserted outcome.
                Ok(Err(_)) => return,
            }
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn debounce_flushes_on_max_wait_during_continuous_writes() {
        use super::linux::debounce_due;
        let first = std::time::Instant::now();
        // Quiet for the trailing window: due.
        assert!(debounce_due(
            first,
            first,
            first + Duration::from_millis(300)
        ));
        // Still writing, inside both windows: not due.
        assert!(!debounce_due(
            first,
            first + Duration::from_millis(900),
            first + Duration::from_millis(1000)
        ));
        // Continuous writes past the max wait: due even though the
        // trailing window never went quiet.
        assert!(debounce_due(
            first,
            first + Duration::from_millis(1950),
            first + Duration::from_millis(2000)
        ));
    }

    #[test]
    fn note_snapshot_publishes_only_on_change() {
        let dir = tempfile::tempdir().unwrap();
        git(dir.path(), &["init", "-b", "main"]);
        let cwd = dir.path().to_string_lossy().into_owned();
        let baseline =
            crate::workspace_git::workspace_git_status_for(Some("ws".into()), &cwd).unwrap();
        let mut last = Some(baseline.clone());
        assert!(!note_snapshot(&mut last, &baseline));
        std::fs::write(dir.path().join("new.txt"), "x").unwrap();
        let changed =
            crate::workspace_git::workspace_git_status_for(Some("ws".into()), &cwd).unwrap();
        assert!(note_snapshot(&mut last, &changed));
        assert!(!note_snapshot(&mut last, &changed));
    }

    #[tokio::test]
    async fn observer_publishes_on_change_and_unsubscribe_is_barrier() {
        let dir = tempfile::tempdir().unwrap();
        git(dir.path(), &["init", "-b", "main"]);
        std::fs::write(dir.path().join("tracked.txt"), "one\n").unwrap();
        git(dir.path(), &["add", "tracked.txt"]);
        git(dir.path(), &["commit", "-m", "init"]);

        let bus = EventBus::new();
        let mut rx = bus.subscribe();
        let cwd = dir.path().to_string_lossy().into_owned();
        let observation = subscribe_ready("ws-1", cwd, bus).await;
        assert!(rx.try_recv().is_err(), "baseline must not publish");

        std::fs::write(dir.path().join("tracked.txt"), "two\n").unwrap();
        let status = next_status(&mut rx).await;
        assert_eq!(status.modified_files, 1);
        assert!(!status.clean);
        let health = observation.health();
        assert!(health.signals >= 1, "{health:?}");
        assert!(health.refreshes >= 1, "{health:?}");
        assert!(health.publishes >= 1, "{health:?}");
        assert_eq!(health.native_active, !health.polling);

        // Unsubscribe is a barrier: later changes publish nothing,
        // even after the root is removed.
        observation.unsubscribe().await;
        std::fs::write(dir.path().join("tracked.txt"), "three\n").unwrap();
        assert_no_status(&mut rx, "no event after unsubscribe").await;
    }

    #[tokio::test]
    async fn observer_ignores_git_ignored_trees_and_refreshes_exclusions() {
        let dir = tempfile::tempdir().unwrap();
        git(dir.path(), &["init", "-b", "main"]);
        std::fs::write(dir.path().join(".gitignore"), "node_modules/\n").unwrap();
        std::fs::write(dir.path().join("tracked.txt"), "one\n").unwrap();
        std::fs::create_dir_all(dir.path().join("node_modules/pkg")).unwrap();
        std::fs::write(dir.path().join("node_modules/pkg/index.js"), "x").unwrap();
        git(dir.path(), &["add", ".gitignore", "tracked.txt"]);
        git(dir.path(), &["commit", "-m", "init"]);

        let bus = EventBus::new();
        let mut rx = bus.subscribe();
        let cwd = dir.path().to_string_lossy().into_owned();
        let observation = subscribe_ready("ws-ignore", cwd, bus).await;
        assert!(rx.try_recv().is_err(), "baseline must not publish");

        // Writes inside the ignored tree publish nothing.
        std::fs::write(dir.path().join("node_modules/pkg/index.js"), "y").unwrap();
        std::fs::write(dir.path().join("node_modules/new-file.js"), "z").unwrap();
        assert_no_status(&mut rx, "ignored tree must stay silent").await;

        // A newly ignored directory created after subscribe is pruned
        // on the exclusion refresh its creation triggers.
        std::fs::write(dir.path().join(".gitignore"), "node_modules/\nbuild/\n").unwrap();
        let status = next_status(&mut rx).await;
        assert_eq!(status.modified_files, 1, ".gitignore edit publishes");
        std::fs::create_dir_all(dir.path().join("build/out")).unwrap();
        std::fs::write(dir.path().join("build/out/app.js"), "x").unwrap();
        // build/ is ignored; only the still-uncommitted .gitignore
        // change is in the snapshot, already published above.
        assert_no_status(&mut rx, "newly ignored tree must stay silent").await;

        // Tracked changes still publish after exclusion refreshes.
        std::fs::write(dir.path().join("tracked.txt"), "two\n").unwrap();
        let status = next_status(&mut rx).await;
        assert_eq!(status.modified_files, 2);

        observation.unsubscribe().await;
    }

    #[tokio::test]
    async fn observer_sees_external_gitdir_changes_in_linked_worktree() {
        // Linked worktree: HEAD/index live in
        // `<main>/.git/worktrees/<name>`, outside the observed root.
        // A checkout by another process touches only that external
        // gitdir (plus the working tree files it rewrites); staging
        // touches only the external index. Both must publish.
        let dir = tempfile::tempdir().unwrap();
        let main = dir.path().join("main");
        std::fs::create_dir_all(&main).unwrap();
        git(&main, &["init", "-b", "main"]);
        std::fs::write(main.join("tracked.txt"), "one\n").unwrap();
        git(&main, &["add", "tracked.txt"]);
        git(&main, &["commit", "-m", "init"]);
        let linked = dir.path().join("linked");
        git(
            &main,
            &["worktree", "add", "-b", "feature", linked.to_str().unwrap()],
        );

        let bus = EventBus::new();
        let mut rx = bus.subscribe();
        let cwd = linked.to_string_lossy().into_owned();
        let observation = subscribe_ready("ws-linked", cwd, bus).await;
        assert!(rx.try_recv().is_err(), "baseline must not publish");

        // External checkout: HEAD moves in the external gitdir.
        git(&linked, &["checkout", "-b", "topic"]);
        let status = next_status(&mut rx).await;
        assert_eq!(status.branch.as_deref(), Some("topic"));

        // External stage + commit: index/HEAD/ref all live in the
        // external gitdir/common dir; the snapshot goes clean.
        std::fs::write(linked.join("tracked.txt"), "two\n").unwrap();
        let status = next_status(&mut rx).await;
        assert_eq!(status.modified_files, 1);
        git(&linked, &["add", "tracked.txt"]);
        git(&linked, &["commit", "-m", "two"]);
        let status = next_status(&mut rx).await;
        assert!(status.clean, "committed externally: {status:?}");

        observation.unsubscribe().await;
    }

    #[tokio::test]
    async fn observer_retries_native_after_git_init() {
        // Non-git root at subscribe: degraded polling. After
        // `git init`, a poll must upgrade to the native watcher, so
        // the next change publishes on debounce time, not poll time.
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("tracked.txt"), "one\n").unwrap();
        let bus = EventBus::new();
        let mut rx = bus.subscribe();
        let cwd = dir.path().to_string_lossy().into_owned();
        let observation = subscribe_ready("ws-retry", cwd, bus).await;
        assert!(rx.try_recv().is_err(), "baseline must not publish");

        git(dir.path(), &["init", "-b", "main"]);
        git(dir.path(), &["add", "tracked.txt"]);
        git(dir.path(), &["commit", "-m", "init"]);
        // First poll (5s) sees the repository and publishes.
        let status = next_status(&mut rx).await;
        assert!(status.is_git_repository);

        let started = std::time::Instant::now();
        std::fs::write(dir.path().join("tracked.txt"), "two\n").unwrap();
        let status = next_status(&mut rx).await;
        assert_eq!(status.modified_files, 1);
        assert!(
            started.elapsed() < Duration::from_secs(4),
            "native watcher should publish on debounce, took {:?}",
            started.elapsed()
        );
        observation.unsubscribe().await;
    }

    #[tokio::test]
    async fn observer_recovers_after_root_rename_and_recreate() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        std::fs::create_dir_all(&ws).unwrap();
        git(&ws, &["init", "-b", "main"]);
        std::fs::write(ws.join("tracked.txt"), "one\n").unwrap();
        git(&ws, &["add", "tracked.txt"]);
        git(&ws, &["commit", "-m", "init"]);

        let bus = EventBus::new();
        let mut rx = bus.subscribe();
        let cwd = ws.to_string_lossy().into_owned();
        let observation = subscribe_ready("ws-rename", cwd, bus).await;
        assert!(rx.try_recv().is_err(), "baseline must not publish");

        // Rename the root away and recreate it as a fresh repository
        // at the same path. The old watcher follows the old inode;
        // the restart signal must rebuild it on the new root (or
        // degrade to polling and retry native).
        let old = dir.path().join("ws-old");
        std::fs::rename(&ws, &old).unwrap();
        std::fs::create_dir_all(&ws).unwrap();
        git(&ws, &["init", "-b", "main"]);
        std::fs::write(ws.join("tracked.txt"), "one\n").unwrap();
        git(&ws, &["add", "tracked.txt"]);
        git(&ws, &["commit", "-m", "init"]);

        std::fs::write(ws.join("tracked.txt"), "two\n").unwrap();
        let status = next_status(&mut rx).await;
        assert_eq!(status.modified_files, 1, "recreated root publishes");

        // The renamed-away tree is no longer watched.
        std::fs::write(old.join("tracked.txt"), "three\n").unwrap();
        assert_no_status(&mut rx, "old root must stay silent").await;

        // Native again: the next change publishes on debounce time.
        // Snapshot may already be modified=1; commit first so the
        // next edit is a fresh change. Timer starts after the commit
        // so git process time on a loaded runner is not counted.
        std::fs::write(ws.join("tracked.txt"), "four\n").unwrap();
        git(&ws, &["add", "tracked.txt"]);
        git(&ws, &["commit", "-m", "four"]);
        let started = std::time::Instant::now();
        let status = next_status_where(&mut rx, |s| s.clean).await;
        assert!(status.clean, "committed in recreated root: {status:?}");
        assert!(
            started.elapsed() < Duration::from_secs(4),
            "native watcher should publish on debounce, took {:?}",
            started.elapsed()
        );
        observation.unsubscribe().await;
    }

    #[tokio::test]
    async fn observer_move_out_and_back_in_subtree() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        std::fs::create_dir_all(ws.join("sub")).unwrap();
        git(&ws, &["init", "-b", "main"]);
        std::fs::write(ws.join("sub/tracked.txt"), "one\n").unwrap();
        git(&ws, &["add", "sub/tracked.txt"]);
        git(&ws, &["commit", "-m", "init"]);

        let bus = EventBus::new();
        let mut rx = bus.subscribe();
        let cwd = ws.to_string_lossy().into_owned();
        let observation = subscribe_ready("ws-move", cwd, bus).await;
        assert!(rx.try_recv().is_err(), "baseline must not publish");

        let outside = dir.path().join("sub-out");
        std::fs::rename(ws.join("sub"), &outside).unwrap();
        let status = next_status(&mut rx).await;
        assert!(!status.clean, "moved-out subtree publishes deletion");

        std::fs::write(outside.join("tracked.txt"), "two\n").unwrap();
        // A new file too: deletion and edit both count as
        // modified=1, so the untracked file is what makes the
        // moved-back snapshot differ from the moved-out one.
        std::fs::write(outside.join("new.txt"), "new\n").unwrap();
        assert_no_status(&mut rx, "outside tree must stay silent").await;

        std::fs::rename(&outside, ws.join("sub")).unwrap();
        let status = next_status(&mut rx).await;
        assert_eq!(status.modified_files, 1, "moved back in, edited file");
        assert_eq!(status.untracked_files, 1);

        git(&ws, &["add", "sub"]);
        git(&ws, &["commit", "-m", "two"]);
        let status = next_status(&mut rx).await;
        assert!(status.clean, "committed after move back: {status:?}");
        observation.unsubscribe().await;
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn observer_over_watch_cap_degrades_to_polling_and_unsubscribes_promptly() {
        // Flat fan-out over the real cap: setup must stream, hit
        // the budget, and degrade to polling early instead of
        // collecting every subdirectory in the async loop.
        let dir = tempfile::tempdir().unwrap();
        git(dir.path(), &["init", "-b", "main"]);
        std::fs::write(dir.path().join("tracked.txt"), "one\n").unwrap();
        git(dir.path(), &["add", "tracked.txt"]);
        git(dir.path(), &["commit", "-m", "init"]);
        for i in 0..(MAX_WATCHES + 512) {
            std::fs::create_dir(dir.path().join(format!("d{i:05}"))).unwrap();
        }

        let bus = EventBus::new();
        let mut rx = bus.subscribe();
        let cwd = dir.path().to_string_lossy().into_owned();
        let observation = subscribe_ready("ws-over-cap", cwd.clone(), bus.clone()).await;
        let health = observation.health();
        assert!(health.polling, "over-cap tree degrades: {health:?}");
        assert!(!health.native_active, "{health:?}");
        tokio::time::timeout(Duration::from_secs(5), observation.unsubscribe())
            .await
            .expect("unsubscribe after early degrade");

        // Unsubscribing without waiting for setup also resolves:
        // shutdown races the blocking setup and makes it stale.
        let observation = observe_workspace("ws-over-cap-2".into(), cwd, bus);
        tokio::time::timeout(Duration::from_secs(10), observation.unsubscribe())
            .await
            .expect("unsubscribe during over-cap setup");
        std::fs::write(dir.path().join("tracked.txt"), "two\n").unwrap();
        assert_no_status(&mut rx, "no event after unsubscribe").await;
    }

    #[tokio::test]
    async fn observer_unsubscribe_after_root_removed() {
        let dir = tempfile::tempdir().unwrap();
        git(dir.path(), &["init", "-b", "main"]);
        let bus = EventBus::new();
        let cwd = dir.path().to_string_lossy().into_owned();
        let observation = subscribe_ready("ws-2", cwd, bus).await;
        std::fs::remove_dir_all(dir.path()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), observation.unsubscribe())
            .await
            .expect("unsubscribe after root removal");
    }
}
