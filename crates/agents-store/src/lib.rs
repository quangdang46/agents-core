//! `agents-store` — SQLite timeline + message-queue store for the headless
//! Rust core.
//!
//! This crate owns the contract-tested SQLite backends
//! (`queue_store`, `timeline_backend`, moved here from
//! `agents-timeline` so that crate stays pure) plus:
//!
//! * one database file (`paseo.db`) opened once for both modules, with both
//!   modules' `schema_versions` rows stamped — the same file the TS daemon
//!   opens (`$PASEO_HOME/paseo.db`, WAL mode);
//! * the `TimelineStore` / `MessageQueueStore` traits `agents-core` programs
//!   against, so the core never touches kernel types directly;
//! * the JSONL → SQLite migration (read `$HOME/timeline/*.jsonl`, import
//!   rows preserving sequence);
//! * the documented schema SQL (see [`schema`]), kept in sync with the live
//!   database by test.
//!
//! Byte-compatibility contract (from the kernel crate, verified by its
//! cross-read contract tests against TS-written databases):
//!
//! * timeline module `timeline`, schema v2 (`min_reader_version` 2);
//! * queue module `agent_message_queues`, schema v1;
//! * streamed assistant/reasoning text lives in `timeline_text` as JSON
//!   strings; caller strings in the queue are stored as JSON text, so NUL
//!   bytes and lone surrogates survive exactly like the TS store.

pub mod error;
pub mod migrate;
pub mod queue;
pub mod queue_store;
pub mod receipts;
pub mod schema;
pub mod store;
pub mod timeline;
pub mod timeline_backend;

pub use error::StoreError;
pub use migrate::{migrate_jsonl_file, migrate_jsonl_timeline_dir, MigrationReport};
pub use queue::MessageQueueStore;
pub use receipts::{
    ReceiptClaim, ReceiptRecord, ReceiptState, ReceiptStore, ReceiptTransition,
    RECEIPT_COMPLETED_TTL_DAYS, RECEIPT_SWEEP_BATCH,
};
pub use store::{ClaimQueueError, SqliteStore};
pub use timeline::TimelineStore;

/// Byte bound for one stored/caller value echoed in a
/// corrupt-row or unknown-id error (the `bound_echo_key`
/// cap the core uses for caller keys).
pub(crate) const MAX_STORE_ECHO_BYTES: usize = 128;

/// One echoed stored value, truncated past
/// [`MAX_STORE_ECHO_BYTES`] with its full length named.
/// Corrupt rows are foreign-writer data of any length:
/// echoing a state/urgency/id whole built a megabyte error
/// (and log line) from one column. Below the cap the value
/// renders exactly as before; `Debug`-quoted call sites
/// keep their escaping by quoting this bounded form.
pub(crate) fn bound_store_echo(value: &str) -> String {
    if value.len() <= MAX_STORE_ECHO_BYTES {
        return value.to_string();
    }
    let mut end = MAX_STORE_ECHO_BYTES;
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…[truncated, {} bytes total]", &value[..end], value.len())
}

/// Cap a JSON parse error echoed for a corrupt row. Serde
/// errors can embed the offending value (invalid-type
/// messages name the string they found), so the rendered
/// error is bounded like any other stored echo, with a
/// wider cap so the line/column tail usually survives.
pub(crate) fn bound_store_parse_error(error: &serde_json::Error) -> String {
    let rendered = error.to_string();
    const MAX_PARSE_ECHO_BYTES: usize = 256;
    if rendered.len() <= MAX_PARSE_ECHO_BYTES {
        return rendered;
    }
    let mut end = MAX_PARSE_ECHO_BYTES;
    while !rendered.is_char_boundary(end) {
        end -= 1;
    }
    format!(
        "{}…[truncated, {} bytes total]",
        &rendered[..end],
        rendered.len()
    )
}

/// Apply + verify writer pragmas shared by every module
/// connection: WAL journal (file-backed only; in-memory is
/// exempt), synchronous=NORMAL, no autocheckpoint, bounded
/// journal size. Previously each setup ignored pragma errors
/// (`let _ =`), so a database that silently stayed in rollback
/// journal / FULL synchronous (or failed to apply) was never
/// noticed. Verification reads the values back: a mismatch is
/// an error, not a silent durability downgrade.
pub(crate) fn apply_writer_pragmas(conn: &rusqlite::Connection) -> rusqlite::Result<()> {
    conn.busy_timeout(std::time::Duration::from_millis(5000))?;
    conn.pragma_update(None, "foreign_keys", "ON")?;
    let file: Option<String> = conn
        .query_row(
            "SELECT file FROM pragma_database_list WHERE name = 'main'",
            [],
            |row| row.get(0),
        )
        .unwrap_or(None);
    let file_backed = file.as_deref().is_some_and(|f| !f.is_empty());
    if file_backed {
        // Loop 59 L2: set auto_vacuum before journal_mode —
        // the WAL switch writes the database header, after
        // which the auto_vacuum setting no longer takes
        // effect on a fresh file. On legacy files this stays
        // inert until the reclaim worker's one-time VACUUM.
        conn.pragma_update(None, "auto_vacuum", "INCREMENTAL")?;
        // Journal-mode changes do not invoke the busy handler:
        // a peer connection mid-setup (concurrent first open of
        // the same file) makes this return SQLITE_BUSY
        // immediately despite busy_timeout. Retry bounded —
        // the peer's setup transaction is short, and once it
        // commits the mode is WAL (or this call sets it).
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let mode: String = loop {
            match conn.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0)) {
                Ok(mode) => break mode,
                Err(rusqlite::Error::SqliteFailure(e, _))
                    if matches!(
                        e.code,
                        rusqlite::ffi::ErrorCode::DatabaseBusy
                            | rusqlite::ffi::ErrorCode::DatabaseLocked
                    ) && std::time::Instant::now() < deadline =>
                {
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
                Err(e) => return Err(e),
            }
        };
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CANTOPEN),
                Some(format!(
                    "journal_mode is '{mode}', expected 'wal'; refusing silent durability downgrade"
                )),
            ));
        }
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        let synchronous: i64 = conn.query_row("PRAGMA synchronous", [], |row| row.get(0))?;
        if synchronous != 1 {
            return Err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CANTOPEN),
                Some(format!("synchronous is {synchronous}, expected 1 (NORMAL)")),
            ));
        }
    }
    conn.pragma_update(None, "wal_autocheckpoint", "0")?;
    conn.pragma_update(None, "journal_size_limit", "67108864")?;
    Ok(())
}

/// Open a read-only connection to an existing database
/// (loop 59 M5): WAL readers observe committed snapshots
/// without taking any writer lock.
pub(crate) fn open_read_connection(
    path: &std::path::Path,
) -> Result<rusqlite::Connection, rusqlite::Error> {
    let conn = rusqlite::Connection::open_with_flags(
        path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.busy_timeout(std::time::Duration::from_millis(5000))?;
    conn.pragma_update(None, "query_only", "ON")?;
    Ok(conn)
}

/// The daemon database file name inside a core home.
pub const AGENTS_DB_FILE: &str = "agents-core.db";
/// Legacy database name, migrated on first writable open.
pub const LEGACY_DB_FILE: &str = "paseo.db";

/// `$HOME/agents-core.db`, migrating a legacy `paseo.db`
/// (with `-wal`/`-shm`) under a home flock. Crash between
/// renames is recovered: orphan legacy wal/shm next to the
/// new db are moved over on the next resolve.
///
/// Fail-closed: lock/rename errors propagate, and ambiguous
/// states (both databases present, or a legacy wal/shm whose
/// new-name counterpart also exists) are errors naming the
/// files. Returning the new path anyway would let the caller
/// create/open a fresh database and silently orphan the
/// legacy data.
pub fn agents_db_path(home: &std::path::Path) -> std::io::Result<std::path::PathBuf> {
    let new = home.join(AGENTS_DB_FILE);
    let legacy = home.join(LEGACY_DB_FILE);
    if !legacy.exists() && !home.join(format!("{LEGACY_DB_FILE}-wal")).exists() {
        return Ok(new);
    }
    let _lock = agents_fs::file_lock::FileLock::acquire(
        &home.join(".db-migration.lock"),
        std::time::Duration::from_secs(10),
    )?;
    // Re-check under the lock: a peer may have migrated already.
    if legacy.exists() && new.exists() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            format!(
                "both {} and {} exist; refusing to orphan either database — \
                 remove or rename one manually",
                legacy.display(),
                new.display()
            ),
        ));
    }
    if !new.exists() && legacy.exists() {
        agents_fs::atomic_file::rename_durable(&legacy, &new).map_err(|e| {
            std::io::Error::new(
                e.kind(),
                format!(
                    "migrating legacy database {} -> {}: {e}",
                    legacy.display(),
                    new.display()
                ),
            )
        })?;
    }
    if new.exists() {
        for suffix in ["-wal", "-shm"] {
            let from = home.join(format!("{LEGACY_DB_FILE}{suffix}"));
            let to = home.join(format!("{AGENTS_DB_FILE}{suffix}"));
            if from.exists() && to.exists() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::AlreadyExists,
                    format!(
                        "both {} and {} exist; refusing to orphan either — \
                         resolve manually before starting",
                        from.display(),
                        to.display()
                    ),
                ));
            }
            if from.exists() {
                agents_fs::atomic_file::rename_durable(&from, &to).map_err(|e| {
                    std::io::Error::new(
                        e.kind(),
                        format!("migrating {} -> {}: {e}", from.display(), to.display()),
                    )
                })?;
            }
        }
    }
    Ok(new)
}

/// Read-only resolve: existing new db wins, else legacy in
/// place (never migrates).
pub fn agents_db_path_read_only(home: &std::path::Path) -> std::path::PathBuf {
    let new = home.join(AGENTS_DB_FILE);
    if new.exists() {
        new
    } else {
        home.join(LEGACY_DB_FILE)
    }
}

// Re-exported backend types, so `agents-core` depends on this crate only.
pub use crate::queue_store::{
    assert_valid_recipient_id, EnqueueStoreInput, EnqueueStoreResult, PersistedQueuedMessage,
    PromoteStoreResult, QueueRecipientSummary, QueueStoreError, QueuedMessageState,
    QueuedMessageUrgency, SqliteAgentMessageQueueStore, WithdrawStoreResult, MAX_AGENT_QUEUE_DEPTH,
    MAX_RESTORE_QUEUE_ROWS, MAX_RESTORE_QUEUE_STORED_BYTES,
};
pub use crate::timeline_backend::{
    AppendResult, CommitProviderSwitchResult, RetireLightResult, RetireResult, RewindCut,
    SqliteTimelineBackend, StagedReplaceOutcome, StagedTimelineReplace, TimelineChild,
    TimelineEntry, TimelineError, TimelineHead, TimelineScope, TimelineSeed,
};

#[cfg(test)]
mod db_migration_tests {
    #[test]
    fn legacy_db_migrates_with_wal_readonly_does_not() {
        let home = tempfile::tempdir().unwrap();
        std::fs::write(home.path().join("paseo.db"), b"db").unwrap();
        std::fs::write(home.path().join("paseo.db-wal"), b"wal").unwrap();
        assert_eq!(
            super::agents_db_path_read_only(home.path()),
            home.path().join("paseo.db")
        );
        assert!(home.path().join("paseo.db").exists());
        let path = super::agents_db_path(home.path()).unwrap();
        assert_eq!(path, home.path().join("agents-core.db"));
        assert_eq!(std::fs::read(&path).unwrap(), b"db");
        assert_eq!(
            std::fs::read(home.path().join("agents-core.db-wal")).unwrap(),
            b"wal"
        );
        assert!(!home.path().join("paseo.db").exists());
    }

    #[test]
    fn both_databases_present_fails_closed_without_touching_either() {
        let home = tempfile::tempdir().unwrap();
        std::fs::write(home.path().join("paseo.db"), b"legacy").unwrap();
        std::fs::write(home.path().join("agents-core.db"), b"new").unwrap();
        let err = super::agents_db_path(home.path()).unwrap_err();
        assert!(err.to_string().contains("both"), "{err}");
        assert_eq!(
            std::fs::read(home.path().join("paseo.db")).unwrap(),
            b"legacy"
        );
        assert_eq!(
            std::fs::read(home.path().join("agents-core.db")).unwrap(),
            b"new"
        );
    }

    #[test]
    fn orphan_legacy_wal_recovers_and_wal_conflict_fails_closed() {
        // Crash between db rename and wal rename: wal moves over.
        let home = tempfile::tempdir().unwrap();
        std::fs::write(home.path().join("agents-core.db"), b"db").unwrap();
        std::fs::write(home.path().join("paseo.db-wal"), b"wal").unwrap();
        super::agents_db_path(home.path()).unwrap();
        assert_eq!(
            std::fs::read(home.path().join("agents-core.db-wal")).unwrap(),
            b"wal"
        );
        // Both wals present: ambiguous, refuse rather than orphan.
        std::fs::write(home.path().join("paseo.db-wal"), b"legacy-wal").unwrap();
        let err = super::agents_db_path(home.path()).unwrap_err();
        assert!(err.to_string().contains("both"), "{err}");
        assert_eq!(
            std::fs::read(home.path().join("paseo.db-wal")).unwrap(),
            b"legacy-wal"
        );
        assert_eq!(
            std::fs::read(home.path().join("agents-core.db-wal")).unwrap(),
            b"wal"
        );
    }

    #[test]
    fn migration_lock_contention_propagates() {
        let home = tempfile::tempdir().unwrap();
        std::fs::write(home.path().join("paseo.db"), b"legacy").unwrap();
        let _held = agents_fs::file_lock::FileLock::acquire(
            &home.path().join(".db-migration.lock"),
            std::time::Duration::from_secs(1),
        )
        .unwrap();
        // Bounded wait (10s) then an error, never a silent
        // unlocked migration. Only assert on unix flock.
        #[cfg(unix)]
        {
            let err = super::agents_db_path(home.path()).unwrap_err();
            assert_eq!(err.kind(), std::io::ErrorKind::TimedOut, "{err}");
            assert!(home.path().join("paseo.db").exists());
            assert!(!home.path().join("agents-core.db").exists());
        }
    }

    #[cfg(test)]
    mod pragma_tests {
        #[test]
        fn writer_pragmas_verified_wal_and_synchronous() {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("test.db");
            let store = crate::SqliteStore::open(&path).unwrap();
            let conn = store.timeline_backend().connection();
            let mode: String = conn
                .query_row("PRAGMA journal_mode", [], |row| row.get(0))
                .unwrap();
            assert_eq!(mode.to_ascii_lowercase(), "wal");
            let synchronous: i64 = conn
                .query_row("PRAGMA synchronous", [], |row| row.get(0))
                .unwrap();
            assert_eq!(synchronous, 1);
            // Loop 59 L2: fresh databases reclaim freed pages
            // incrementally instead of pinning the file at its
            // high-water mark.
            let auto_vacuum: i64 = conn
                .query_row("PRAGMA auto_vacuum", [], |row| row.get(0))
                .unwrap();
            assert_eq!(auto_vacuum, 2, "fresh DB uses INCREMENTAL auto_vacuum");
            // In-memory exempt: opens fine, journal stays memory.
            let mem = crate::SqliteStore::open_in_memory().unwrap();
            let mode: String = mem
                .timeline_backend()
                .connection()
                .query_row("PRAGMA journal_mode", [], |row| row.get(0))
                .unwrap();
            assert_eq!(mode.to_ascii_lowercase(), "memory");
        }
    }
}
