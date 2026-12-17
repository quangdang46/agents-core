//! Advisory exclusive file locking (`flock`) and the locked
//! read-modify-write JSON update built on it.
//!
//! Two consumers share this primitive:
//!
//! * The daemon home lock (`paseo.pid`): one daemon per home. The
//!   lock is taken non-blocking before primary start and held for
//!   the process lifetime, so a second daemon refuses before it can
//!   run recovery against, or rotate the local credential of, the
//!   running daemon. The file's *contents* (`{pid, startedAt}`) are
//!   diagnostic only — the flock is the authority, so a stale pid
//!   file left by a crashed daemon never blocks a restart: process
//!   death releases the lock.
//! * Reload-per-operation JSON stores (`daemon-auth.json`,
//!   `hosts.json`) shared between the daemon and CLI processes:
//!   [`update_json_atomic`] holds an exclusive flock on a sibling
//!   `<file>.lock` across reload → mutate → atomic rename, so
//!   concurrent writers in different processes cannot lose each
//!   other's entries. The lock file itself is never renamed or
//!   deleted (deleting it would let two processes lock different
//!   inodes); readers take no lock because the rename means they
//!   always see a complete old or new file.
//!
//! Platform fallback: `flock` is Unix-only here. On non-Unix
//! targets [`FileLock::try_acquire`] always succeeds and
//! [`update_json_atomic`] degrades to reload → mutate → rename
//! with no cross-process exclusion (callers' in-process mutexes
//! still serialize one process, and the pid file is still
//! written); the listening-socket bind is then the only
//! second-daemon guard. This is a documented limitation, not a
//! silent one: no lock is claimed where none is held.

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// A held exclusive advisory lock on `path`. Dropping the guard
/// closes the file, which releases the flock.
pub struct FileLock {
    file: File,
    path: PathBuf,
}

impl std::fmt::Debug for FileLock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileLock")
            .field("path", &self.path)
            .finish()
    }
}

impl FileLock {
    /// Try to take the exclusive lock on `path` without blocking,
    /// creating the file (mode `0600` on Unix) and any missing
    /// parent components (mode `0700`; a symlinked immediate
    /// parent is refused, pre-existing parents are never
    /// chmodded) if needed.
    /// `Ok(None)` means another open file description (in this or
    /// another process) already holds it. Existing contents are
    /// left untouched until the holder calls
    /// [`FileLock::write_contents`], so a refused contender never
    /// clobbers the holder's pid record.
    pub fn try_acquire(path: &Path) -> io::Result<Option<FileLock>> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                crate::private_dir::ensure_private_parents(parent)?;
            }
        }
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true).truncate(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            // Owner-only from creation: the pid record and
            // store lock files sit beside private state.
            options.mode(0o600);
            // A planted FIFO at the lock path must refuse fast,
            // not block the open (or flock a pipe).
            options.custom_flags(libc::O_NONBLOCK);
        }
        let file = options.open(path)?;
        crate::regular_file::ensure_regular_file(&file, path)?;
        #[cfg(unix)]
        {
            use std::os::unix::io::AsRawFd;
            // SAFETY: `file` owns a valid fd for the call; flock
            // with LOCK_EX|LOCK_NB either takes the lock or fails
            // with EWOULDBLOCK without side effects.
            loop {
                let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
                if rc == 0 {
                    break;
                }
                let error = io::Error::last_os_error();
                match error.kind() {
                    io::ErrorKind::WouldBlock => return Ok(None),
                    // A signal interrupted the syscall before it
                    // decided anything; that is not contention.
                    io::ErrorKind::Interrupted => continue,
                    _ => return Err(error),
                }
            }
        }
        Ok(Some(FileLock {
            file,
            path: path.to_path_buf(),
        }))
    }

    /// Take the exclusive lock, retrying until `wait` elapses.
    /// Bounded on purpose: a wedged holder surfaces as a
    /// `TimedOut` error naming the lock file instead of hanging
    /// the caller (a CLI pair/host command, an auth RPC) forever.
    pub fn acquire(path: &Path, wait: Duration) -> io::Result<FileLock> {
        let deadline = Instant::now() + wait;
        let mut delay = Duration::from_millis(1);
        loop {
            if let Some(lock) = Self::try_acquire(path)? {
                return Ok(lock);
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!(
                        "timed out after {wait:?} waiting for file lock {}",
                        path.display()
                    ),
                ));
            }
            std::thread::sleep(delay.min(deadline - now));
            delay = (delay * 2).min(Duration::from_millis(25));
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Replace the lock file's contents (the daemon's
    /// `{pid, startedAt}` record) and sync them, while holding
    /// the lock. Only the holder writes, so contenders reading
    /// the file to name the holder see a complete record.
    pub fn write_contents(&mut self, contents: &[u8]) -> io::Result<()> {
        self.file.seek(SeekFrom::Start(0))?;
        self.file.set_len(0)?;
        self.file.write_all(contents)?;
        self.file.sync_all()
    }
}

/// The sibling lock path for a store file: `hosts.json` locks on
/// `hosts.json.lock` in the same directory.
pub fn lock_path_for(path: &Path) -> PathBuf {
    let mut name = path
        .file_name()
        .map(|name| name.to_os_string())
        .unwrap_or_default();
    name.push(".lock");
    path.with_file_name(name)
}

fn read_capped(path: &Path, cap: u64) -> io::Result<String> {
    // Regular-file open: this read runs while holding the
    // flock, so a FIFO at the store path would wedge the
    // mutation — and every later one queued on the lock.
    let file = crate::regular_file::open_regular_file(path)?;
    let mut bytes = Vec::new();
    file.take(cap + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > cap {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{} exceeds {cap} byte limit", path.display()),
        ));
    }
    String::from_utf8(bytes).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

/// Probe whether another holder exclusively locks `path`,
/// without creating the file or taking the lock (taking it
/// even briefly could make a starting daemon refuse). Missing
/// file = not locked. Non-Unix: always false (documented
/// flock limitation).
pub fn is_exclusively_locked(path: &Path) -> io::Result<bool> {
    #[cfg(unix)]
    {
        use std::os::unix::io::AsRawFd;
        let file = match crate::regular_file::open_regular_file(path) {
            Ok(f) => f,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(e),
        };
        loop {
            // SAFETY: valid fd; LOCK_SH|LOCK_NB fails with
            // EWOULDBLOCK iff an exclusive lock is held.
            let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_SH | libc::LOCK_NB) };
            if rc == 0 {
                unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_UN) };
                return Ok(false);
            }
            let error = io::Error::last_os_error();
            match error.kind() {
                io::ErrorKind::WouldBlock => return Ok(true),
                io::ErrorKind::Interrupted => continue,
                _ => return Err(error),
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(false)
    }
}

/// Locked read-modify-write for a JSON store file shared across
/// processes.
///
/// Holds the exclusive flock on the sibling `<file>.lock`
/// (bounded wait, see [`FileLock::acquire`]) across the whole
/// cycle: reload the current file (a missing file starts from
/// `default`; an oversized or unparsable file is an error, never
/// silently reset), run `mutate`, and — only when `mutate`
/// reports the value dirty — write it back pretty-printed via
/// the private atomic rename (mode `0600` on Unix), still under
/// the lock. A `mutate` error or a clean (not dirty) result
/// writes nothing. Reloading inside the lock is the point: the
/// mutation always applies to the latest committed state, so
/// concurrent daemon/CLI writers cannot lose each other's
/// entries the way load-then-rename without a lock does.
///
/// `mutate` runs under the lock, so it must stay short: no
/// network, no password hashing, no waiting on other processes.
pub fn update_json_atomic<T, R, E, F>(
    path: &Path,
    max_bytes: u64,
    wait: Duration,
    default: T,
    mutate: F,
) -> Result<R, E>
where
    T: serde::Serialize + serde::de::DeserializeOwned,
    E: From<io::Error>,
    F: FnOnce(&mut T) -> Result<(R, bool), E>,
{
    let _lock = FileLock::acquire(&lock_path_for(path), wait)?;
    let mut value = match read_capped(path, max_bytes) {
        Ok(text) => serde_json::from_str(&text).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{} is corrupt: {e}", path.display()),
            )
        })?,
        Err(e) if e.kind() == io::ErrorKind::NotFound => default,
        Err(e) => return Err(e.into()),
    };
    let (result, dirty) = mutate(&mut value)?;
    if dirty {
        let text = serde_json::to_string_pretty(&value)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        // Never write a document the capped reader would refuse:
        // an oversize config/auth/hosts file bricks every later
        // read (and restart falls back to defaults).
        if text.len() as u64 > max_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "{} would exceed the {max_bytes}-byte state cap",
                    path.display()
                ),
            )
            .into());
        }
        crate::atomic_file::write_file_atomic_private(path, text.as_bytes())?;
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};
    use std::fs;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "agents-fs-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn second_lock_refused_until_release_then_succeeds() {
        let dir = temp_dir("lock");
        let path = dir.join("paseo.pid");
        let mut first = FileLock::try_acquire(&path).unwrap().unwrap();
        first.write_contents(b"{\"pid\":1}").unwrap();
        // A second open file description conflicts even in-process.
        #[cfg(unix)]
        {
            assert!(FileLock::try_acquire(&path).unwrap().is_none());
            // Bounded wait gives up instead of hanging.
            let err = FileLock::acquire(&path, Duration::from_millis(50)).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::TimedOut);
            // The refused contender did not clobber the record.
            assert_eq!(fs::read(&path).unwrap(), b"{\"pid\":1}");
        }
        drop(first);
        // Stale contents do not block: the flock, not the pid
        // record, is the authority.
        let mut second = FileLock::try_acquire(&path).unwrap().unwrap();
        second.write_contents(b"{\"pid\":2}").unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"{\"pid\":2}");
        drop(second);
        let _ = fs::remove_dir_all(dir);
    }

    #[cfg(unix)]
    #[test]
    fn lock_creates_private_parents_and_file_and_refuses_symlinked_parent() {
        use std::os::unix::fs::PermissionsExt;
        let mode = |p: &Path| fs::metadata(p).unwrap().permissions().mode() & 0o777;
        let base = temp_dir("lock-parents");
        // Fresh nested path: missing parents 0700, file 0600.
        let path = base.join("a").join("b").join("store.json.lock");
        let lock = FileLock::try_acquire(&path).unwrap().unwrap();
        assert_eq!(mode(&base.join("a")), 0o700);
        assert_eq!(mode(&base.join("a").join("b")), 0o700);
        assert_eq!(mode(&path), 0o600);
        drop(lock);
        // Pre-existing loose parent is never chmodded.
        let loose = base.join("loose");
        fs::create_dir_all(&loose).unwrap();
        fs::set_permissions(&loose, fs::Permissions::from_mode(0o755)).unwrap();
        let loose_path = loose.join("store.json.lock");
        let lock = FileLock::try_acquire(&loose_path).unwrap().unwrap();
        assert_eq!(mode(&loose), 0o755);
        assert_eq!(mode(&loose_path), 0o600);
        drop(lock);
        // Symlinked immediate parent: refused, target untouched.
        let target = base.join("shared");
        fs::create_dir_all(&target).unwrap();
        fs::set_permissions(&target, fs::Permissions::from_mode(0o755)).unwrap();
        let link = base.join("link");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        let err = FileLock::try_acquire(&link.join("store.json.lock")).unwrap_err();
        assert!(err.to_string().contains("symlink"), "{err}");
        assert!(!target.join("store.json.lock").exists());
        assert_eq!(mode(&target), 0o755);
        let _ = fs::remove_dir_all(base);
    }

    #[derive(Debug, Default, Serialize, Deserialize)]
    struct Store {
        entries: Vec<String>,
    }

    #[test]
    fn update_json_atomic_reloads_and_skips_clean_writes() {
        let dir = temp_dir("update");
        let path = dir.join("store.json");
        let add = |entry: &str| {
            update_json_atomic::<Store, (), io::Error, _>(
                &path,
                1 << 20,
                Duration::from_secs(5),
                Store::default(),
                |store| {
                    store.entries.push(entry.to_string());
                    Ok(((), true))
                },
            )
        };
        add("a").unwrap();
        add("b").unwrap();
        let text = fs::read_to_string(&path).unwrap();
        assert!(text.contains("\"a\"") && text.contains("\"b\""), "{text}");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        // Not dirty: file untouched. Error: file untouched.
        let before = fs::read(&path).unwrap();
        update_json_atomic::<Store, (), io::Error, _>(
            &path,
            1 << 20,
            Duration::from_secs(5),
            Store::default(),
            |_store| Ok(((), false)),
        )
        .unwrap();
        assert_eq!(fs::read(&path).unwrap(), before);
        let err = update_json_atomic::<Store, (), io::Error, _>(
            &path,
            1 << 20,
            Duration::from_secs(5),
            Store::default(),
            |_store| Err(io::Error::other("nope")),
        )
        .unwrap_err();
        assert_eq!(err.to_string(), "nope");
        assert_eq!(fs::read(&path).unwrap(), before);
        // Corrupt contents are an error, never a silent reset.
        fs::write(&path, "not json").unwrap();
        assert!(add("c").is_err());
        assert_eq!(fs::read_to_string(&path).unwrap(), "not json");
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn concurrent_updates_lose_no_entries() {
        let dir = temp_dir("concurrent");
        let path = dir.join("store.json");
        let done = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for i in 0..16 {
                let path = &path;
                let done = &done;
                scope.spawn(move || {
                    update_json_atomic::<Store, (), io::Error, _>(
                        path,
                        1 << 20,
                        Duration::from_secs(10),
                        Store::default(),
                        |store| {
                            store.entries.push(format!("entry-{i}"));
                            Ok(((), true))
                        },
                    )
                    .unwrap();
                    done.fetch_add(1, Ordering::SeqCst);
                });
            }
        });
        assert_eq!(done.load(Ordering::SeqCst), 16);
        let store: Store = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(store.entries.len(), 16, "{:?}", store.entries);
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn update_json_atomic_refuses_oversize_write() {
        let dir = temp_dir("oversize");
        let path = dir.join("store.json");
        let err = update_json_atomic::<Store, (), io::Error, _>(
            &path,
            64,
            Duration::from_secs(5),
            Store::default(),
            |store| {
                store.entries.push("x".repeat(200));
                Ok(((), true))
            },
        )
        .unwrap_err();
        assert!(err.to_string().contains("state cap"), "{err}");
        assert!(!path.exists(), "oversize document must not be written");
        let _ = fs::remove_dir_all(dir);
    }

    #[cfg(unix)]
    #[test]
    fn fifo_at_store_or_lock_path_errors_instead_of_hanging() {
        // Every open here would block forever on a plain
        // `File::open` of the FIFO; run on a thread with a
        // timeout so a regression fails instead of wedging CI.
        let dir = temp_dir("fifo");
        let store = dir.join("store.json");
        let fifo = dir.join("pipe");
        for path in [&store, &fifo] {
            let c_path = std::ffi::CString::new(path.to_string_lossy().as_bytes()).unwrap();
            assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0);
        }
        let (tx, rx) = std::sync::mpsc::channel();
        let store_owned = store.clone();
        let fifo_owned = fifo.clone();
        std::thread::spawn(move || {
            // Locked update reading a FIFO store (under flock).
            let update = update_json_atomic::<Store, (), io::Error, _>(
                &store_owned,
                1 << 20,
                Duration::from_secs(5),
                Store::default(),
                |_store| Ok(((), true)),
            );
            // Lock acquisition and probe on a FIFO lock path.
            let lock = FileLock::try_acquire(&fifo_owned);
            let probe = is_exclusively_locked(&fifo_owned);
            let _ = tx.send((update.is_err(), lock.is_err(), probe.is_err()));
        });
        let (update_err, lock_err, probe_err) = rx
            .recv_timeout(Duration::from_secs(10))
            .expect("FIFO opens must error, not hang");
        assert!(update_err && lock_err && probe_err);
        // The FIFO was not replaced or written through.
        assert!(!fs::metadata(&store).unwrap().is_file());
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn probe_reports_held_free_and_missing_without_creating() {
        let dir = temp_dir("probe");
        let path = dir.join("paseo.pid");
        assert!(!is_exclusively_locked(&path).unwrap());
        assert!(!path.exists(), "probe must not create the file");
        let lock = FileLock::try_acquire(&path).unwrap().unwrap();
        assert!(is_exclusively_locked(&path).unwrap());
        drop(lock);
        assert!(!is_exclusively_locked(&path).unwrap());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
