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
//! Deferred from the full contract, documented in
//! `docs/file-observation.md`: macOS/Windows native inventory, the
//! git-directory canary, health metrics, and the setup-timeout
//! recovery ladder. `unsubscribe` is an awaited barrier here: once
//! it resolves the task has ended and no event can be published,
//! including when the root was renamed or removed.

use crate::events::CoreEvent;
use crate::workspace_git::{
    workspace_git_dirs, workspace_git_status_for, workspace_ignored_roots, WorkspaceGitStatus,
};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

const DEBOUNCE: Duration = Duration::from_millis(300);
/// Max wait for a pending burst: continuous writes closer together
/// than the trailing debounce must not starve the refresh forever.
const DEBOUNCE_MAX_WAIT: Duration = Duration::from_secs(2);
const POLL_MIN: Duration = Duration::from_secs(5);
const POLL_MAX: Duration = Duration::from_secs(60);
#[cfg(target_os = "linux")]
const MAX_WATCHES: usize = 8192;

/// One live workspace observation. Dropping without `unsubscribe`
/// still stops the task, but only `unsubscribe` is the barrier.
pub struct WorkspaceObservation {
    shutdown: Option<oneshot::Sender<()>>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl WorkspaceObservation {
    /// Awaited teardown barrier: after this resolves, no scan,
    /// queued event, native handle, or callback remains. Safe after
    /// the root was renamed or removed.
    pub async fn unsubscribe(mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for WorkspaceObservation {
    fn drop(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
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
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let task = tokio::spawn(observe_loop(workspace_id, cwd, bus, shutdown_rx));
    WorkspaceObservation {
        shutdown: Some(shutdown_tx),
        task: Some(task),
    }
}

async fn refresh(workspace_id: &str, cwd: &str) -> Option<WorkspaceGitStatus> {
    let id = workspace_id.to_string();
    let cwd = cwd.to_string();
    tokio::task::spawn_blocking(move || workspace_git_status_for(Some(id), &cwd).ok())
        .await
        .ok()
        .flatten()
}

async fn git_dirs(cwd: &str) -> Option<(PathBuf, PathBuf)> {
    let cwd = cwd.to_string();
    tokio::task::spawn_blocking(move || workspace_git_dirs(&cwd))
        .await
        .ok()
        .flatten()
}

async fn ignored_roots(cwd: &str) -> Vec<PathBuf> {
    let cwd = cwd.to_string();
    tokio::task::spawn_blocking(move || workspace_ignored_roots(&cwd))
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

/// Degraded polling after a watcher restart failure: same cadence
/// and publish rule as the polling path in `observe_loop`.
async fn break_to_polling(
    workspace_id: &str,
    cwd: &str,
    bus: &crate::events::EventBus,
    shutdown: &mut oneshot::Receiver<()>,
    mut last: Option<WorkspaceGitStatus>,
) {
    let mut poll_gap = POLL_MIN;
    loop {
        tokio::select! {
            _ = &mut *shutdown => break,
            _ = tokio::time::sleep(poll_gap) => {}
        }
        let Some(status) = refresh(workspace_id, cwd).await else {
            poll_gap = (poll_gap * 2).min(POLL_MAX);
            continue;
        };
        if last.as_ref() == Some(&status) {
            poll_gap = (poll_gap * 2).min(POLL_MAX);
            continue;
        }
        poll_gap = POLL_MIN;
        last = Some(status.clone());
        bus.publish(CoreEvent::WorkspaceGitStatus {
            workspace_id: workspace_id.to_string(),
            status,
        });
    }
}

async fn observe_loop(
    workspace_id: String,
    cwd: String,
    bus: crate::events::EventBus,
    mut shutdown: oneshot::Receiver<()>,
) {
    let mut last = refresh(&workspace_id, &cwd).await;
    let is_git = last.as_ref().map(|s| s.is_git_repository).unwrap_or(false);

    // Native watcher where available; `None` means degraded polling.
    let (notify_tx, mut notify_rx) = mpsc::channel::<()>(1);
    let mut exclusions = if is_git {
        ignored_roots(&cwd).await
    } else {
        Vec::new()
    };
    let mut stop = Arc::new(AtomicBool::new(false));
    let mut watcher = if is_git {
        start_native_watcher(
            PathBuf::from(&cwd),
            git_dirs(&cwd).await,
            exclusions.clone(),
            notify_tx.clone(),
            stop.clone(),
        )
    } else {
        None
    };
    let mut polling = watcher.is_none();
    let mut poll_gap = POLL_MIN;

    // Setup race: the baseline was read before the watcher existed,
    // so a change landing during watcher setup produced no event
    // and would stay invisible until the next change. Re-read once
    // setup completes (docs/file-observation.md: WorkspaceGit
    // re-reads after observation setup) and publish if it moved.
    // Polling needs no re-read: its first tick compares against the
    // baseline the same way.
    if !polling {
        if let Some(status) = refresh(&workspace_id, &cwd).await {
            if note_snapshot(&mut last, &status) {
                bus.publish(CoreEvent::WorkspaceGitStatus {
                    workspace_id: workspace_id.clone(),
                    status,
                });
            }
        }
    }

    loop {
        let changed = if polling {
            tokio::select! {
                _ = &mut shutdown => break,
                _ = tokio::time::sleep(poll_gap) => true,
            }
        } else {
            tokio::select! {
                _ = &mut shutdown => break,
                msg = notify_rx.recv() => msg.is_some(),
            }
        };
        if !changed {
            break;
        }
        // Refresh git-ignore exclusions on wakeup (ignore-file edits
        // and new directories both land here); a changed set restarts
        // the native watcher so pruning matches current ignore rules.
        if watcher.is_some() {
            let current = ignored_roots(&cwd).await;
            if current != exclusions {
                exclusions = current;
                stop.store(true, Ordering::SeqCst);
                if let Some(old) = watcher.take() {
                    let _ = tokio::task::spawn_blocking(move || {
                        let _ = old.join();
                    })
                    .await;
                }
                stop = Arc::new(AtomicBool::new(false));
                watcher = start_native_watcher(
                    PathBuf::from(&cwd),
                    git_dirs(&cwd).await,
                    exclusions.clone(),
                    notify_tx.clone(),
                    stop.clone(),
                );
                if watcher.is_none() {
                    // Restart failed (cap/error): degrade to polling
                    // for the rest of this subscription rather than
                    // retaining a half-pruned watcher.
                    break_to_polling(&workspace_id, &cwd, &bus, &mut shutdown, last).await;
                    return;
                }
            }
        }
        let Some(status) = refresh(&workspace_id, &cwd).await else {
            // Root disappeared mid-flight: keep the last snapshot,
            // stay subscribed, teardown remains safe.
            if polling {
                poll_gap = (poll_gap * 2).min(POLL_MAX);
            }
            continue;
        };
        // Polling-to-native retry: a root that was not a git
        // repository at subscribe time (or whose watcher setup
        // failed) gets a native watcher once a poll sees a git
        // repository, instead of polling for the whole
        // subscription. A failed retry stays on polling cadence.
        if polling && status.is_git_repository {
            exclusions = ignored_roots(&cwd).await;
            stop = Arc::new(AtomicBool::new(false));
            watcher = start_native_watcher(
                PathBuf::from(&cwd),
                git_dirs(&cwd).await,
                exclusions.clone(),
                notify_tx.clone(),
                stop.clone(),
            );
            polling = watcher.is_none();
        }
        if !note_snapshot(&mut last, &status) {
            if polling {
                poll_gap = (poll_gap * 2).min(POLL_MAX);
            }
            continue;
        }
        poll_gap = POLL_MIN;
        bus.publish(CoreEvent::WorkspaceGitStatus {
            workspace_id: workspace_id.clone(),
            status,
        });
    }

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

#[cfg(target_os = "linux")]
fn start_native_watcher(
    root: PathBuf,
    git_dirs: Option<(PathBuf, PathBuf)>,
    exclusions: Vec<PathBuf>,
    notify: mpsc::Sender<()>,
    stop: Arc<AtomicBool>,
) -> Option<std::thread::JoinHandle<()>> {
    linux::start(root, git_dirs, exclusions, notify, stop)
}

#[cfg(not(target_os = "linux"))]
fn start_native_watcher(
    _root: PathBuf,
    _git_dirs: Option<(PathBuf, PathBuf)>,
    _exclusions: Vec<PathBuf>,
    _notify: mpsc::Sender<()>,
    _stop: Arc<AtomicBool>,
) -> Option<std::thread::JoinHandle<()>> {
    None
}

#[cfg(target_os = "linux")]
mod linux {
    use super::{Path, PathBuf, DEBOUNCE, DEBOUNCE_MAX_WAIT, MAX_WATCHES};
    use agents_kernel_git::git_metadata_event_rules::{
        classify_git_metadata_path, get_pruned_git_metadata_paths, GitMetadataEffect,
        GitMetadataScope,
    };
    use std::collections::HashMap;
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    use std::sync::atomic::{AtomicBool, Ordering};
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

    struct Watcher {
        fd: i32,
        /// watch descriptor -> directory path
        dirs: HashMap<i32, PathBuf>,
        root: PathBuf,
        /// Git metadata roots outside (or inside) the working tree:
        /// `(git_dir, Worktree)`, `(common_dir, Common)`, deduped to
        /// `Both` for a plain repository. Linked worktrees and
        /// submodules keep HEAD/index/refs here, not under `root`.
        git_roots: Vec<(PathBuf, Scope)>,
        /// Fully git-ignored directory roots: never watched, events
        /// below them never relevant.
        exclusions: Vec<PathBuf>,
    }

    impl Watcher {
        fn excluded(&self, path: &Path) -> bool {
            self.exclusions.iter().any(|root| path.starts_with(root))
        }

        fn add_watch(&mut self, dir: &Path) -> bool {
            if self.dirs.len() >= MAX_WATCHES {
                return false;
            }
            let Ok(c_path) = CString::new(dir.as_os_str().as_bytes()) else {
                return false;
            };
            let wd = unsafe { libc::inotify_add_watch(self.fd, c_path.as_ptr(), MASK) };
            if wd < 0 {
                return false;
            }
            self.dirs.insert(wd, dir.to_path_buf());
            true
        }

        /// Watch `dir` and every subdirectory below it. `scope` is
        /// `None` for the working tree (git roots and ignored trees
        /// pruned) and the classifier scope for a git metadata root
        /// (kernel pruned paths skipped). Returns false when the cap
        /// is hit or a watch fails.
        fn add_tree(&mut self, dir: &Path, scope: Option<Scope>) -> bool {
            if !self.add_watch(dir) {
                return false;
            }
            let Ok(entries) = std::fs::read_dir(dir) else {
                return true; // vanished mid-scan: churn, not failure
            };
            for entry in entries.flatten() {
                let path = entry.path();
                let is_dir = entry.file_type().map(|t| t.is_dir()).unwrap_or(false);
                if !is_dir || self.pruned(&path, scope) {
                    continue;
                }
                if !self.add_tree(&path, scope) {
                    return false;
                }
            }
            true
        }

        fn pruned(&self, path: &Path, scope: Option<Scope>) -> bool {
            match scope {
                None => {
                    if self.excluded(path) {
                        return true;
                    }
                    // Git roots get their own scoped watch tree.
                    let canon = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
                    if self.git_roots.iter().any(|(root, _)| *root == canon) {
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
                    pruned_rel_paths(scope).iter().any(|p| *p == rel)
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

    pub fn start(
        root: PathBuf,
        git_dirs: Option<(PathBuf, PathBuf)>,
        exclusions: Vec<PathBuf>,
        notify: mpsc::Sender<()>,
        stop: Arc<AtomicBool>,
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
            root: root.clone(),
            git_roots,
            exclusions,
        };
        let mut ok = watcher.add_tree(&root, None);
        if ok {
            for (git_root, scope) in watcher.git_roots.clone() {
                // A git root inside the working tree was pruned from
                // the working-tree walk; watch it scoped here. Any
                // root failing (cap/error) degrades to polling.
                if !watcher.add_tree(&git_root, Some(scope)) {
                    ok = false;
                    break;
                }
            }
        }
        if !ok {
            unsafe { libc::close(fd) };
            return None;
        }
        Some(std::thread::spawn(move || {
            run(watcher, notify, stop);
        }))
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

    fn run(mut watcher: Watcher, notify: mpsc::Sender<()>, stop: Arc<AtomicBool>) {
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
                        let name = if name_len > 0 {
                            let raw = &buf[offset + 16..offset + 16 + name_len];
                            let end = raw.iter().position(|b| *b == 0).unwrap_or(raw.len());
                            String::from_utf8_lossy(&raw[..end]).into_owned()
                        } else {
                            String::new()
                        };
                        offset += 16 + name_len;
                        if mask & libc::IN_Q_OVERFLOW != 0 {
                            mark_pending(&mut pending);
                            continue;
                        }
                        let Some(dir) = watcher.dirs.get(&wd).cloned() else {
                            continue;
                        };
                        let path = if name.is_empty() {
                            dir.clone()
                        } else {
                            dir.join(&name)
                        };
                        // New/moved-in directories get watches for
                        // their subtree (scoped topology repair).
                        if mask & (libc::IN_CREATE | libc::IN_MOVED_TO) != 0
                            && mask & libc::IN_ISDIR != 0
                        {
                            let scope = watcher.git_scope(&path).map(|(_, scope)| scope);
                            if !watcher.pruned(&path, scope) {
                                let _ = watcher.add_tree(&path, scope);
                            }
                        }
                        if watcher.relevant(&path) {
                            mark_pending(&mut pending);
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
                    let _ = notify.try_send(());
                }
            }
            let _ = Duration::from_millis(1);
        }
        unsafe { libc::close(watcher.fd) };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::EventBus;

    fn git(dir: &Path, args: &[&str]) {
        let status = std::process::Command::new("git")
            .args(args)
            .current_dir(dir)
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.invalid")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.invalid")
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?} failed");
    }

    async fn next_status(
        rx: &mut tokio::sync::broadcast::Receiver<CoreEvent>,
    ) -> WorkspaceGitStatus {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match rx.recv().await.unwrap() {
                    CoreEvent::WorkspaceGitStatus { status, .. } => return status,
                    _ => continue,
                }
            }
        })
        .await
        .expect("workspace git status event within timeout")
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
        let observation = observe_workspace("ws-1".into(), cwd, bus);
        // Give the baseline snapshot a moment; it must not publish.
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert!(rx.try_recv().is_err(), "baseline must not publish");

        std::fs::write(dir.path().join("tracked.txt"), "two\n").unwrap();
        let status = next_status(&mut rx).await;
        assert_eq!(status.modified_files, 1);
        assert!(!status.clean);

        // Unsubscribe is a barrier: later changes publish nothing,
        // even after the root is removed.
        observation.unsubscribe().await;
        std::fs::write(dir.path().join("tracked.txt"), "three\n").unwrap();
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert!(rx.try_recv().is_err(), "no event after unsubscribe");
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
        let observation = observe_workspace("ws-ignore".into(), cwd, bus);
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert!(rx.try_recv().is_err(), "baseline must not publish");

        // Writes inside the ignored tree publish nothing.
        std::fs::write(dir.path().join("node_modules/pkg/index.js"), "y").unwrap();
        std::fs::write(dir.path().join("node_modules/new-file.js"), "z").unwrap();
        tokio::time::sleep(Duration::from_millis(800)).await;
        assert!(rx.try_recv().is_err(), "ignored tree must stay silent");

        // A newly ignored directory created after subscribe is pruned
        // on the exclusion refresh its creation triggers.
        std::fs::write(dir.path().join(".gitignore"), "node_modules/\nbuild/\n").unwrap();
        let status = next_status(&mut rx).await;
        assert_eq!(status.modified_files, 1, ".gitignore edit publishes");
        std::fs::create_dir_all(dir.path().join("build/out")).unwrap();
        std::fs::write(dir.path().join("build/out/app.js"), "x").unwrap();
        tokio::time::sleep(Duration::from_millis(800)).await;
        // build/ is ignored; only the still-uncommitted .gitignore
        // change is in the snapshot, already published above.
        assert!(
            rx.try_recv().is_err(),
            "newly ignored tree must stay silent"
        );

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
        let observation = observe_workspace("ws-linked".into(), cwd, bus);
        tokio::time::sleep(Duration::from_millis(400)).await;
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
        let observation = observe_workspace("ws-retry".into(), cwd, bus);
        tokio::time::sleep(Duration::from_millis(400)).await;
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
    async fn observer_unsubscribe_after_root_removed() {
        let dir = tempfile::tempdir().unwrap();
        git(dir.path(), &["init", "-b", "main"]);
        let bus = EventBus::new();
        let cwd = dir.path().to_string_lossy().into_owned();
        let observation = observe_workspace("ws-2".into(), cwd, bus);
        tokio::time::sleep(Duration::from_millis(200)).await;
        std::fs::remove_dir_all(dir.path()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), observation.unsubscribe())
            .await
            .expect("unsubscribe after root removal");
    }
}
