//! Daemon home lock: exactly one daemon per `$AGENTS_CORE_HOME`.
//!
//! The daemon binary takes an exclusive non-blocking flock on
//! `<home>/paseo.pid` before `AgentsCore::start_with_mode(Primary)`
//! and holds it for its whole lifetime. A second daemon pointed at
//! the same home therefore exits with a clear error *before*
//! primary recovery (running-record repair, resume, queue
//! dispatch, schedule ticker) and before bind rotates the
//! `local-credential` file — neither may run against a home a
//! live daemon owns.
//!
//! The file contents are the documented JSON record
//! `{pid, startedAt}` and are diagnostic only: the flock is the
//! authority. A stale record left by a crashed daemon does not
//! block a restart (process death releases the flock; the new
//! holder overwrites the record), and the file is never deleted
//! on shutdown — deleting a lock file lets two processes lock
//! different inodes. On non-Unix targets there is no flock (see
//! `agents_fs::file_lock`): the record is still written and the
//! socket bind remains the only second-daemon guard.

use agents_fs::file_lock::FileLock;
use std::path::{Path, PathBuf};

pub const PID_FILENAME: &str = "agents-core.pid";
/// Legacy pid/lock name: also locked so an old daemon and a
/// new one cannot both own the home during upgrade.
pub const LEGACY_PID_FILENAME: &str = "paseo.pid";

/// A held daemon home lock. Keep it alive for the daemon's whole
/// lifetime; dropping it releases the flock.
#[derive(Debug)]
pub struct DaemonHomeLock {
    _lock: FileLock,
    _legacy_lock: Option<FileLock>,
    path: PathBuf,
}

impl DaemonHomeLock {
    /// Acquire the home lock or fail naming the current holder.
    /// Creates the home directory (mode `0700` on Unix) first, as
    /// primary start would.
    pub fn acquire(home: &Path) -> std::io::Result<DaemonHomeLock> {
        agents_core::config::ensure_core_home(home)?;
        let path = home.join(PID_FILENAME);
        let mut lock = match FileLock::try_acquire(&path)? {
            Some(lock) => lock,
            None => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::AddrInUse,
                    format!(
                        "another agents-daemon{} already owns home {} ({} is locked); \
                         refusing to start a second daemon on the same home",
                        holder_description(&path),
                        home.display(),
                        path.display(),
                    ),
                ));
            }
        };
        let legacy_path = home.join(LEGACY_PID_FILENAME);
        let mut legacy_lock = match FileLock::try_acquire(&legacy_path)? {
            Some(lock) => lock,
            None => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::AddrInUse,
                    format!(
                        "another (legacy) agents-daemon{} already owns home {} ({} is locked)",
                        holder_description(&legacy_path),
                        home.display(),
                        legacy_path.display(),
                    ),
                ));
            }
        };
        // Write records only after BOTH locks are held: a
        // contender refused on the legacy lock must not have
        // overwritten the holder's primary pid record (CLI
        // discovery compares it against the discovery file).
        let record = serde_json::json!({
            "pid": std::process::id(),
            "startedAt": chrono::Utc::now().to_rfc3339(),
        });
        lock.write_contents(format!("{record}\n").as_bytes())?;
        legacy_lock.write_contents(format!("{record}\n").as_bytes())?;
        Ok(DaemonHomeLock {
            _lock: lock,
            _legacy_lock: Some(legacy_lock),
            path,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// ` (pid 123, startedAt ...)` from the holder's record, or empty
/// when the record is missing/unparsable — the refusal stands
/// either way; the record only names the holder.
fn holder_description(path: &Path) -> String {
    let Ok(text) = agents_core::read_to_string_capped(path, 4096) else {
        return String::new();
    };
    let Ok(record) = serde_json::from_str::<serde_json::Value>(&text) else {
        return String::new();
    };
    match (
        record.get("pid").and_then(|pid| pid.as_u64()),
        record.get("startedAt").and_then(|at| at.as_str()),
    ) {
        (Some(pid), Some(started_at)) => format!(" (pid {pid}, startedAt {started_at})"),
        (Some(pid), None) => format!(" (pid {pid})"),
        _ => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn second_acquire_refused_until_release_and_stale_record_ok() {
        let home = tempfile::tempdir().unwrap();
        // Stale record from a dead daemon: no flock held, so the
        // acquire succeeds and overwrites it.
        std::fs::write(
            home.path().join(PID_FILENAME),
            "{\"pid\":999999,\"startedAt\":\"2020-01-01T00:00:00Z\"}\n",
        )
        .unwrap();
        let first = DaemonHomeLock::acquire(home.path()).unwrap();
        let record: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(first.path()).unwrap()).unwrap();
        assert_eq!(record["pid"].as_u64(), Some(std::process::id() as u64));
        assert!(record["startedAt"]
            .as_str()
            .is_some_and(|at| !at.is_empty()));

        #[cfg(unix)]
        {
            let err = DaemonHomeLock::acquire(home.path()).unwrap_err();
            let message = err.to_string();
            assert!(message.contains("already owns home"), "{message}");
            assert!(
                message.contains(&format!("pid {}", std::process::id())),
                "{message}"
            );
            // Refused acquire left the holder's record untouched.
            let after: serde_json::Value =
                serde_json::from_str(&std::fs::read_to_string(first.path()).unwrap()).unwrap();
            assert_eq!(after, record);
        }
        drop(first);
        // Released: a restart acquires over the stale record.
        let _second = DaemonHomeLock::acquire(home.path()).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn legacy_contender_does_not_overwrite_primary_record() {
        // Legacy daemon holds only paseo.pid; a new contender
        // acquires agents-core.pid first, then is refused on
        // the legacy lock. It must not have overwritten the
        // primary pid record before being refused.
        let home = tempfile::tempdir().unwrap();
        std::fs::write(
            home.path().join(PID_FILENAME),
            "{\"pid\":4242,\"startedAt\":\"2020-01-01T00:00:00Z\"}\n",
        )
        .unwrap();
        let _legacy = FileLock::try_acquire(&home.path().join(LEGACY_PID_FILENAME))
            .unwrap()
            .unwrap();
        let err = DaemonHomeLock::acquire(home.path()).unwrap_err();
        assert!(err.to_string().contains("legacy"), "{err}");
        let record = std::fs::read_to_string(home.path().join(PID_FILENAME)).unwrap();
        assert!(
            record.contains("4242"),
            "primary record overwritten: {record}"
        );
    }
}
