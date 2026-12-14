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
pub use receipts::{ReceiptClaim, ReceiptRecord, ReceiptState, ReceiptStore};
pub use store::SqliteStore;
pub use timeline::TimelineStore;

/// The daemon database file name inside a core home.
pub const AGENTS_DB_FILE: &str = "agents-core.db";
/// Legacy database name, migrated on first writable open.
pub const LEGACY_DB_FILE: &str = "paseo.db";

/// `$HOME/agents-core.db`, migrating a legacy `paseo.db`
/// (with `-wal`/`-shm`) under a home flock. Crash between
/// renames is recovered: orphan legacy wal/shm next to the
/// new db are moved over on the next resolve.
pub fn agents_db_path(home: &std::path::Path) -> std::path::PathBuf {
    let new = home.join(AGENTS_DB_FILE);
    let legacy = home.join(LEGACY_DB_FILE);
    if !legacy.exists() && !home.join(format!("{LEGACY_DB_FILE}-wal")).exists() {
        return new;
    }
    let _lock = agents_fs::file_lock::FileLock::acquire(
        &home.join(".db-migration.lock"),
        std::time::Duration::from_secs(10),
    );
    if !new.exists() && legacy.exists() {
        let _ = std::fs::rename(&legacy, &new);
    }
    if new.exists() {
        for suffix in ["-wal", "-shm"] {
            let from = home.join(format!("{LEGACY_DB_FILE}{suffix}"));
            let to = home.join(format!("{AGENTS_DB_FILE}{suffix}"));
            if from.exists() && !to.exists() {
                let _ = std::fs::rename(&from, &to);
            }
        }
    }
    new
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
    PromoteStoreResult, QueueStoreError, QueuedMessageState, QueuedMessageUrgency,
    SqliteAgentMessageQueueStore, WithdrawStoreResult, MAX_AGENT_QUEUE_DEPTH,
};
pub use crate::timeline_backend::{
    AppendResult, CommitProviderSwitchResult, RetireResult, SqliteTimelineBackend, TimelineChild,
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
        let path = super::agents_db_path(home.path());
        assert_eq!(path, home.path().join("agents-core.db"));
        assert_eq!(std::fs::read(&path).unwrap(), b"db");
        assert_eq!(
            std::fs::read(home.path().join("agents-core.db-wal")).unwrap(),
            b"wal"
        );
        assert!(!home.path().join("paseo.db").exists());
    }
}
