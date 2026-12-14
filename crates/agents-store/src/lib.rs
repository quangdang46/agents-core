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

/// The daemon database file name inside a Paseo home (`docs/data-model.md`).
pub const AGENTS_DB_FILE: &str = "paseo.db";

/// `$HOME/paseo.db`.
pub fn agents_db_path(home: &std::path::Path) -> std::path::PathBuf {
    home.join(AGENTS_DB_FILE)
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
