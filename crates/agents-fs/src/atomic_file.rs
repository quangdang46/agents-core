//! Port of `packages/daemon-files/src/atomic-file.ts` (`writeFileAtomic` /
//! `writeJsonFileAtomic`), the temp-file + rename persistence primitive used
//! by agent storage, schedules, watches, and receipts.
//!
//! Semantics mirrored from TS:
//! - Parent directories are created recursively.
//! - Data is written to a hidden temp file in the same directory
//!   (`.<name>.<pid>.<millis>.<uuid>.tmp`) and renamed over the target.
//! - On any failure the temp file is removed best-effort and the error is
//!   returned; the previous target contents are preserved.
//! - On Windows, rename failures with `EPERM`/`EACCES`/`EBUSY` retry with
//!   exponential backoff (10ms doubling, capped at 100ms) inside a 1000ms
//!   budget. The budget clock is injectable via [`ReplaceRuntime`] so tests
//!   can drive the exact TS vectors deterministically.
//!
//! No napi binding: this is daemon-file IO, not protocol surface. The Rust
//! core will call it directly once it owns storage.

use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Operations seam mirroring TS `AtomicFileRuntime`, so tests can inject a
/// fake clock/sleeper/rename and assert the retry schedule without sleeping.
pub trait ReplaceRuntime {
    fn platform(&self) -> Platform;
    fn rename(&self, source: &Path, destination: &Path) -> io::Result<()>;
    fn now_ms(&self) -> f64;
    fn sleep_ms(&self, milliseconds: f64);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Platform {
    Win32,
    Other,
}

impl Platform {
    pub fn current() -> Self {
        if cfg!(windows) {
            Platform::Win32
        } else {
            Platform::Other
        }
    }
}

/// Production runtime backed by `std::fs` and a monotonic clock.
pub struct SystemRuntime;

impl ReplaceRuntime for SystemRuntime {
    fn platform(&self) -> Platform {
        Platform::current()
    }

    fn rename(&self, source: &Path, destination: &Path) -> io::Result<()> {
        fs::rename(source, destination)
    }

    fn now_ms(&self) -> f64 {
        // `Instant` has no epoch; track elapsed via a process-wide base is
        // unnecessary here — only differences within one replace matter.
        // Use a thread-local anchor set on first call.
        thread_local! {
            static BASE: std::cell::OnceCell<Instant> = const { std::cell::OnceCell::new() };
        }
        BASE.with(|base| {
            let anchor = base.get_or_init(Instant::now);
            anchor.elapsed().as_secs_f64() * 1000.0
        })
    }

    fn sleep_ms(&self, milliseconds: f64) {
        if milliseconds > 0.0 {
            std::thread::sleep(Duration::from_secs_f64(milliseconds / 1000.0));
        }
    }
}

/// Error codes TS retries on Windows (`EPERM`, `EACCES`, `EBUSY`).
fn is_retryable_windows_error(error: &io::Error) -> bool {
    // std::io::ErrorKind has no EPERM/EACCES distinction on all platforms;
    // match the raw OS error where available, plus PermissionDenied which
    // covers EACCES/EPERM on Windows, and AddrInUse-style sharing violations
    // surface as PermissionDenied too. EBUSY has no std kind; check raw code.
    match error.raw_os_error() {
        // Windows: ERROR_ACCESS_DENIED=5, ERROR_SHARING_VIOLATION=32,
        // ERROR_LOCK_VIOLATION=33 (EBUSY analogue), ERROR_INVALID_FUNCTION...
        Some(5) | Some(32) | Some(33) => true,
        // POSIX equivalents when running tests on non-Windows hosts with a
        // win32-platform fake: EPERM=1, EACCES=13, EBUSY=16.
        Some(1) | Some(13) | Some(16) => true,
        _ => error.kind() == io::ErrorKind::PermissionDenied,
    }
}

/// Mirror of TS `replaceFile`: rename with bounded Windows retry.
pub fn replace_file(
    source: &Path,
    destination: &Path,
    runtime: &dyn ReplaceRuntime,
) -> io::Result<()> {
    let deadline = runtime.now_ms() + 1000.0;
    let mut delay = 10.0_f64;
    loop {
        match runtime.rename(source, destination) {
            Ok(()) => return Ok(()),
            Err(error) => {
                if runtime.platform() != Platform::Win32 || !is_retryable_windows_error(&error) {
                    return Err(error);
                }
                let remaining = deadline - runtime.now_ms();
                if remaining <= 0.0 {
                    return Err(error);
                }
                runtime.sleep_ms(delay.min(remaining));
                if runtime.now_ms() >= deadline {
                    return Err(error);
                }
                delay = (delay * 2.0).min(100.0);
            }
        }
    }
}

fn temp_path_for(file_path: &Path) -> PathBuf {
    let directory = file_path.parent().unwrap_or_else(|| Path::new("."));
    let file_name = file_path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    let unique = format!(
        "{}.{:x}",
        std::process::id(),
        // std-only uniqueness: pid + millis + address entropy. Collisions
        // are impossible in practice within one directory write burst
        // because the filename also carries the target basename; use a
        // counter to keep it monotonic.
        {
            use std::sync::atomic::{AtomicU64, Ordering};
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let n = COUNTER.fetch_add(1, Ordering::Relaxed);
            (millis as u64) ^ (n.wrapping_mul(0x9E37_79B9_7F4A_7C15))
        }
    );
    directory.join(format!(".{file_name}.{unique}.tmp"))
}

/// Create the temp file with `create_new` on both the private
/// and plain paths: a colliding name (another writer's temp,
/// or a pre-planted file/symlink at a guessed name) is never
/// truncated or followed — a fresh name is tried instead,
/// bounded so a hostile directory cannot loop the writer.
/// Only a temp this call created is ever returned (and thus
/// ever cleaned up by the caller).
fn create_temp_file_with(
    private: bool,
    mut next_path: impl FnMut() -> PathBuf,
) -> io::Result<(PathBuf, fs::File)> {
    let mut last_error = None;
    for _ in 0..16 {
        let temp_path = next_path();
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        if private {
            use std::os::unix::fs::OpenOptionsExt;
            // Owner-only before any secret bytes land in it.
            options.mode(0o600);
        }
        match options.open(&temp_path) {
            Ok(file) => return Ok((temp_path, file)),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                last_error = Some(error);
            }
            Err(error) => return Err(error),
        }
    }
    Err(last_error.unwrap_or_else(|| {
        io::Error::new(io::ErrorKind::AlreadyExists, "temp file name collision")
    }))
}

fn write_file_atomic_inner(
    file_path: &Path,
    data: &[u8],
    runtime: &dyn ReplaceRuntime,
    private: bool,
) -> io::Result<()> {
    if let Some(parent) = file_path.parent() {
        if !parent.as_os_str().is_empty() {
            if private {
                // Missing components are created 0700 and a
                // symlinked immediate parent is refused;
                // pre-existing parents are never chmodded.
                crate::private_dir::ensure_private_parents(parent)?;
            } else {
                fs::create_dir_all(parent)?;
            }
        }
    }
    // Creation failure (including exhausted collision retries)
    // created nothing of ours: no cleanup, and a colliding
    // pre-existing file is left exactly as found.
    let (temp_path, mut file) = create_temp_file_with(private, || temp_path_for(file_path))?;
    let result = (|| -> io::Result<()> {
        file.write_all(data)?;
        // Fsync before rename so a crash cannot expose a
        // truncated file as the new contents.
        file.sync_all()?;
        drop(file);
        #[cfg(unix)]
        if private {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&temp_path, fs::Permissions::from_mode(0o600))?;
        }
        replace_file(&temp_path, file_path, runtime)?;
        // Sync the parent directory so the rename itself survives
        // power loss; without it an acknowledged revoke/config
        // write can revert to the previous file.
        sync_parent_dir(file_path)?;
        Ok(())
    })();
    if result.is_err() {
        // Only our own temp: `temp_path` is the file this call
        // created with `create_new` above.
        let _ = fs::remove_file(&temp_path);
    }
    result
}

/// Fsync the directory containing `path` so a directory-entry
/// change (rename into it, deletion from it) survives power
/// loss. Unix only: other platforms have no portable directory
/// fsync, and the rename/delete itself is still performed.
pub fn sync_parent_dir(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        fs::File::open(parent)?.sync_all()?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

/// Rename and fsync both parent directories (source and
/// destination may differ): without it an acknowledged move
/// (quarantine, skill install, plugin checkout, legacy db
/// migration) can resurrect at the old path or vanish from
/// the new one after power loss.
pub fn rename_durable(from: &Path, to: &Path) -> io::Result<()> {
    fs::rename(from, to)?;
    sync_parent_dir(to)?;
    if from.parent() != to.parent() {
        sync_parent_dir(from)?;
    }
    Ok(())
}

/// Delete a durable state file and fsync its parent directory,
/// mirroring the atomic-write rename sync: without it an
/// acknowledged delete (registry record, schedule, credential,
/// marker) can resurrect after power loss. Errors propagate
/// exactly like `fs::remove_file` (including `NotFound`); a
/// parent-sync failure after a successful removal is also an
/// error, so callers never acknowledge a non-durable delete.
pub fn remove_file_durable(path: &Path) -> io::Result<()> {
    fs::remove_file(path)?;
    sync_parent_dir(path)
}

/// [`remove_file_durable`] for an empty directory.
pub fn remove_dir_durable(path: &Path) -> io::Result<()> {
    fs::remove_dir(path)?;
    sync_parent_dir(path)
}

/// [`remove_file_durable`] for a directory tree (transaction /
/// staging state whose resurrection would replay stale work).
pub fn remove_dir_all_durable(path: &Path) -> io::Result<()> {
    fs::remove_dir_all(path)?;
    sync_parent_dir(path)
}

/// Write `data` to `file_path` atomically (temp file + rename), creating
/// parent directories. On failure the temp file is removed best-effort.
pub fn write_file_atomic_with(
    file_path: &Path,
    data: &[u8],
    runtime: &dyn ReplaceRuntime,
) -> io::Result<()> {
    write_file_atomic_inner(file_path, data, runtime, false)
}

/// Production-path convenience wrapper (system rename/clock/sleeper).
pub fn write_file_atomic(file_path: &Path, data: &[u8]) -> io::Result<()> {
    write_file_atomic_with(file_path, data, &SystemRuntime)
}

/// Private variant for credential-bearing files: the temp file is created
/// mode `0600` on Unix before writing, synced, then renamed over the
/// target. Missing parent components are created mode `0700`, a
/// symlinked immediate parent is refused, and pre-existing parents
/// are never chmodded; on failure the temp file is removed
/// best-effort and previous contents are preserved.
pub fn write_file_atomic_private_with(
    file_path: &Path,
    data: &[u8],
    runtime: &dyn ReplaceRuntime,
) -> io::Result<()> {
    write_file_atomic_inner(file_path, data, runtime, true)
}

/// Production-path private convenience wrapper.
pub fn write_file_atomic_private(file_path: &Path, data: &[u8]) -> io::Result<()> {
    write_file_atomic_private_with(file_path, data, &SystemRuntime)
}

/// JSON variant mirroring TS `writeJsonFileAtomic(file, value)`:
/// `JSON.stringify(value, null, 2)` with no trailing newline.
pub fn write_json_file_atomic_with<T: serde::Serialize>(
    file_path: &Path,
    value: &T,
    runtime: &dyn ReplaceRuntime,
) -> io::Result<()> {
    let text = serde_json::to_string_pretty(value)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    write_file_atomic_with(file_path, text.as_bytes(), runtime)
}

/// Production-path JSON convenience wrapper.
pub fn write_json_file_atomic<T: serde::Serialize>(file_path: &Path, value: &T) -> io::Result<()> {
    write_json_file_atomic_with(file_path, value, &SystemRuntime)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn private_write_overwrites_and_leaves_no_temp() {
        let dir = std::env::temp_dir().join(format!(
            "agents-fs-private-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let path = dir.join("nested").join("secret.json");
        write_file_atomic_private(&path, b"one").unwrap();
        write_file_atomic_private(&path, b"two").unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"two");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        let leftovers: Vec<_> = fs::read_dir(path.parent().unwrap())
            .unwrap()
            .filter_map(|entry| entry.ok())
            .filter(|entry| entry.file_name().to_string_lossy().ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty());
        let _ = fs::remove_dir_all(dir);
    }

    #[cfg(unix)]
    #[test]
    fn private_write_creates_private_parents_and_refuses_symlinked_parent() {
        use std::os::unix::fs::PermissionsExt;
        let mode = |p: &Path| fs::metadata(p).unwrap().permissions().mode() & 0o777;
        let base = std::env::temp_dir().join(format!(
            "agents-fs-private-parents-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&base).unwrap();
        // Fresh nested path: missing parents 0700, file 0600.
        let path = base.join("a").join("b").join("secret.json");
        write_file_atomic_private(&path, b"one").unwrap();
        assert_eq!(mode(&base.join("a")), 0o700);
        assert_eq!(mode(&base.join("a").join("b")), 0o700);
        assert_eq!(mode(&path), 0o600);
        // Pre-existing loose parent is never chmodded.
        let loose = base.join("loose");
        fs::create_dir_all(&loose).unwrap();
        fs::set_permissions(&loose, fs::Permissions::from_mode(0o755)).unwrap();
        let loose_path = loose.join("secret.json");
        write_file_atomic_private(&loose_path, b"two").unwrap();
        assert_eq!(mode(&loose), 0o755);
        assert_eq!(mode(&loose_path), 0o600);
        // Symlinked immediate parent: refused, target untouched.
        let target = base.join("shared");
        fs::create_dir_all(&target).unwrap();
        fs::set_permissions(&target, fs::Permissions::from_mode(0o755)).unwrap();
        let link = base.join("link");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        let err = write_file_atomic_private(&link.join("secret.json"), b"three").unwrap_err();
        assert!(err.to_string().contains("symlink"), "{err}");
        assert!(!target.join("secret.json").exists());
        assert_eq!(mode(&target), 0o755);
        let _ = fs::remove_dir_all(base);
    }

    #[cfg(unix)]
    #[test]
    fn plain_write_keeps_default_parent_and_file_modes() {
        use std::os::unix::fs::PermissionsExt;
        let mode = |p: &Path| fs::metadata(p).unwrap().permissions().mode() & 0o777;
        let base = std::env::temp_dir().join(format!(
            "agents-fs-plain-parents-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&base).unwrap();
        // Reference defaults under the process umask: the
        // plain path must match them exactly, whatever the
        // umask is — it never tightens parents or the file.
        let reference_dir = base.join("reference");
        fs::create_dir_all(&reference_dir).unwrap();
        let reference_file = reference_dir.join("plain.txt");
        fs::write(&reference_file, b"ref").unwrap();
        let path = base.join("nested").join("plain.txt");
        write_file_atomic(&path, b"data").unwrap();
        assert_eq!(mode(&base.join("nested")), mode(&reference_dir));
        assert_eq!(mode(&path), mode(&reference_file));
        let _ = fs::remove_dir_all(base);
    }

    #[test]
    fn temp_creation_never_truncates_a_colliding_file() {
        // Both paths create_new: a pre-existing file at the
        // first candidate name (another writer's temp, or a
        // planted file) keeps its contents, and creation
        // retries with a fresh name. Exhausted retries error
        // without touching the colliding file.
        for private in [false, true] {
            let dir = std::env::temp_dir().join(format!(
                "agents-fs-collide-{}-{}-{private}",
                std::process::id(),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            fs::create_dir_all(&dir).unwrap();
            let planted = dir.join(".target.tmp");
            fs::write(&planted, b"sentinel").unwrap();
            let fresh = dir.join(".target.fresh.tmp");
            let mut candidates = [planted.clone(), fresh.clone()].into_iter();
            let (created, file) =
                create_temp_file_with(private, || candidates.next().unwrap()).unwrap();
            assert_eq!(created, fresh);
            drop(file);
            assert_eq!(fs::read(&planted).unwrap(), b"sentinel");
            #[cfg(unix)]
            if private {
                use std::os::unix::fs::PermissionsExt;
                assert_eq!(
                    fs::metadata(&fresh).unwrap().permissions().mode() & 0o777,
                    0o600
                );
            }
            let err = create_temp_file_with(private, || planted.clone()).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
            assert_eq!(fs::read(&planted).unwrap(), b"sentinel");
            let _ = fs::remove_dir_all(dir);
        }
    }

    #[test]
    fn durable_removal_deletes_and_reports_missing() {
        // The parent fsync itself is not observable from
        // userspace; what is pinned here is the contract
        // callers rely on: the entry is gone on Ok, and a
        // missing path is the same NotFound remove_file gives
        // (callers match on it to tolerate already-deleted).
        let dir = std::env::temp_dir().join(format!(
            "agents-fs-remove-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(dir.join("tree/nested")).unwrap();
        let file = dir.join("record.json");
        fs::write(&file, b"x").unwrap();
        remove_file_durable(&file).unwrap();
        assert!(!file.exists());
        assert_eq!(
            remove_file_durable(&file).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        remove_dir_all_durable(&dir.join("tree")).unwrap();
        assert!(!dir.join("tree").exists());
        fs::create_dir(dir.join("empty")).unwrap();
        remove_dir_durable(&dir.join("empty")).unwrap();
        assert!(!dir.join("empty").exists());
        let _ = fs::remove_dir_all(dir);
    }
}
