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
//! Deferred from the full contract, documented in
//! `docs/file-observation.md`: macOS/Windows native inventory,
//! `updateIgnore` barriers and git-ignore exclusion refresh, the
//! git-directory canary, health metrics, and the setup-timeout
//! recovery ladder. `unsubscribe` is an awaited barrier here: once
//! it resolves the task has ended and no event can be published,
//! including when the root was renamed or removed.

use crate::events::CoreEvent;
use crate::workspace_git::{workspace_git_status_for, WorkspaceGitStatus};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

const DEBOUNCE: Duration = Duration::from_millis(300);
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
        if let Some(task) = self.task.take() {
            task.abort();
        }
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
    let stop = Arc::new(AtomicBool::new(false));
    let watcher = if is_git {
        start_native_watcher(PathBuf::from(&cwd), notify_tx, stop.clone())
    } else {
        None
    };
    let polling = watcher.is_none();
    let mut poll_gap = POLL_MIN;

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
        let Some(status) = refresh(&workspace_id, &cwd).await else {
            // Root disappeared mid-flight: keep the last snapshot,
            // stay subscribed, teardown remains safe.
            if polling {
                poll_gap = (poll_gap * 2).min(POLL_MAX);
            }
            continue;
        };
        if last.as_ref() == Some(&status) {
            if polling {
                poll_gap = (poll_gap * 2).min(POLL_MAX);
            }
            continue;
        }
        poll_gap = POLL_MIN;
        last = Some(status.clone());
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
    notify: mpsc::Sender<()>,
    stop: Arc<AtomicBool>,
) -> Option<std::thread::JoinHandle<()>> {
    linux::start(root, notify, stop)
}

#[cfg(not(target_os = "linux"))]
fn start_native_watcher(
    _root: PathBuf,
    _notify: mpsc::Sender<()>,
    _stop: Arc<AtomicBool>,
) -> Option<std::thread::JoinHandle<()>> {
    None
}

#[cfg(target_os = "linux")]
mod linux {
    use super::{Path, PathBuf, DEBOUNCE, MAX_WATCHES};
    use agents_kernel_git::git_metadata_event_rules::{
        classify_git_metadata_path, GitMetadataEffect, GitMetadataScope,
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

    struct Watcher {
        fd: i32,
        /// watch descriptor -> directory path
        dirs: HashMap<i32, PathBuf>,
        root: PathBuf,
    }

    impl Watcher {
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

        /// Watch `dir` and every subdirectory below it, pruning the
        /// git object/log/hook/worktree-administration trees.
        /// Returns false when the cap is hit or a watch fails.
        fn add_tree(&mut self, dir: &Path) -> bool {
            if !self.add_watch(dir) {
                return false;
            }
            let Ok(entries) = std::fs::read_dir(dir) else {
                return true; // vanished mid-scan: churn, not failure
            };
            for entry in entries.flatten() {
                let path = entry.path();
                let is_dir = entry.file_type().map(|t| t.is_dir()).unwrap_or(false);
                if !is_dir || pruned(&self.root, &path) {
                    continue;
                }
                if !self.add_tree(&path) {
                    return false;
                }
            }
            true
        }
    }

    /// Directories never watched: git internals the classifier
    /// ignores wholesale. `.git` itself and its ref dirs stay
    /// watched so HEAD/index/ref changes are observed.
    fn pruned(root: &Path, path: &Path) -> bool {
        let Ok(rel) = path.strip_prefix(root) else {
            return true;
        };
        let rel = rel.to_string_lossy().replace('\\', "/");
        matches!(
            rel.as_str(),
            ".git/objects" | ".git/logs" | ".git/hooks" | ".git/worktrees"
        )
    }

    /// Is this event relevant to the git snapshot? Working-tree
    /// events always are; git-metadata events go through the kernel
    /// classifier so lock files and object churn stay silent.
    fn relevant(root: &Path, path: &Path) -> bool {
        let Ok(rel) = path.strip_prefix(root) else {
            return true;
        };
        let rel = rel.to_string_lossy().replace('\\', "/");
        if let Some(meta) = rel.strip_prefix(".git/") {
            let effect = classify_git_metadata_path(GitMetadataScope::Worktree, meta);
            if effect != GitMetadataEffect::Ignore {
                return true;
            }
            let effect = classify_git_metadata_path(GitMetadataScope::Common, meta);
            return effect != GitMetadataEffect::Ignore;
        }
        rel != ".git"
    }

    pub fn start(
        root: PathBuf,
        notify: mpsc::Sender<()>,
        stop: Arc<AtomicBool>,
    ) -> Option<std::thread::JoinHandle<()>> {
        let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
        if fd < 0 {
            return None;
        }
        let mut watcher = Watcher {
            fd,
            dirs: HashMap::new(),
            root: root.clone(),
        };
        if !watcher.add_tree(&root) {
            unsafe { libc::close(fd) };
            return None;
        }
        Some(std::thread::spawn(move || {
            run(watcher, notify, stop);
        }))
    }

    fn run(mut watcher: Watcher, notify: mpsc::Sender<()>, stop: Arc<AtomicBool>) {
        let mut buf = vec![0u8; 64 * 1024];
        let mut pending_since: Option<Instant> = None;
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
                            pending_since = Some(Instant::now());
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
                            && !pruned(&watcher.root, &path)
                        {
                            let _ = watcher.add_tree(&path);
                        }
                        if relevant(&watcher.root, &path) {
                            pending_since = Some(Instant::now());
                        }
                    }
                }
            }
            // Trailing debounce: one refresh per burst.
            if let Some(since) = pending_since {
                if since.elapsed() >= DEBOUNCE {
                    pending_since = None;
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
