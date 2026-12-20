//! One `paseo.db` file holding both the timeline and the queue modules.
//!
//! The TS daemon opens a single SQLite file per home
//! (`$PASEO_HOME/paseo.db`, WAL) and runs every module's migration against
//! it. This struct is the Rust equivalent: it opens the same file twice —
//! once per kernel backend, each running its own module migration — so a
//! database written by the TS daemon, by the kernel crate, or by this crate
//! is the same file with the same `schema_versions` rows. Two connections
//! to one WAL-mode file are safe; both backends set a 5 s busy timeout.

use crate::error::StoreError;
use crate::queue_store::{EnqueueStoreInput, EnqueueStoreResult, SqliteAgentMessageQueueStore};
use crate::receipts::{ReceiptClaim, ReceiptState, ReceiptStore};
use crate::timeline_backend::SqliteTimelineBackend;
use std::path::{Path, PathBuf};

/// The timeline + queue stores over one `paseo.db` file.
pub struct SqliteStore {
    path: Option<PathBuf>,
    timeline: SqliteTimelineBackend,
    queue: SqliteAgentMessageQueueStore,
    receipts: ReceiptStore,
}

/// Read `schema_versions` read-only and refuse newer schemas
/// before any module opens (and migrates) the file. Writable
/// open refuses a known module whose `version` or
/// `min_reader_version` exceeds what this build stamps;
/// read-only open refuses only `min_reader_version` beyond
/// support. Unknown modules are preserved untouched. A
/// missing/empty file or a file without `schema_versions`
/// passes (fresh database; module setup creates it).
fn preflight_schema_versions(path: &Path, writable: bool) -> Result<(), StoreError> {
    let metadata = match std::fs::metadata(path) {
        Ok(metadata) => metadata,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    if !metadata.is_file() {
        // A FIFO/device at the DB path: SQLite's open would
        // block on it (or read a device) instead of failing.
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("{} is not a regular file", path.display()),
        )
        .into());
    }
    if metadata.len() == 0 {
        return Ok(());
    }
    let conn =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    // A peer first-opening the same file may hold the writer
    // lock through its migration; wait like every other
    // connection instead of failing busy on the read.
    conn.busy_timeout(std::time::Duration::from_millis(5000))?;
    let has_table: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'schema_versions')",
        [],
        |row| row.get(0),
    )?;
    if !has_table {
        return Ok(());
    }
    let mut stmt =
        conn.prepare("SELECT module, version, min_reader_version FROM schema_versions")?;
    let rows = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, i64>(1)?,
            row.get::<_, i64>(2)?,
        ))
    })?;
    for row in rows {
        let (module, version, min_reader) = row?;
        let Some((_, supported, _)) = crate::schema::SCHEMA_VERSIONS
            .iter()
            .find(|(name, _, _)| *name == module)
        else {
            continue; // unknown module: preserved, never touched
        };
        if min_reader > *supported || (writable && version > *supported) {
            return Err(StoreError::Message(format!(
                "{module} schema version {version} (min_reader_version {min_reader}) is newer than supported ({supported}); refusing to {} the database",
                if writable { "open or migrate" } else { "read" }
            )));
        }
    }
    Ok(())
}

impl SqliteStore {
    /// Open (creating if needed) the database at `path` and ensure both
    /// modules' schemas exist. Missing parent components are created
    /// mode `0700` on Unix; a symlinked immediate parent is refused
    /// and pre-existing parents are never chmodded.
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        // Migration preflight before mutating anything (no
        // file creation, WAL pragma, or module migration): a
        // database from a newer build fails closed whole,
        // never half-migrated module by module.
        preflight_schema_versions(path, true)?;
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                agents_fs::ensure_private_parents(parent)?;
            }
        }
        // docs/data-model.md: the DB and its -wal/-shm files are
        // mode 0600 on every open. Pre-create 0600 so SQLite's
        // sidecars inherit the mode, then chmod existing files.
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            match std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(path)
            {
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(e) => return Err(e.into()),
            }
        }
        // Tighten pre-existing files BEFORE any module opens
        // (migrates/writes WAL): a 0644 db/-wal from elsewhere
        // must not stay readable through the open window.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            for suffix in ["", "-wal", "-shm", "-journal"] {
                let file = if suffix.is_empty() {
                    path.to_path_buf()
                } else {
                    let mut os = path.as_os_str().to_os_string();
                    os.push(suffix);
                    PathBuf::from(os)
                };
                if file.exists() {
                    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600))?;
                }
            }
        }
        let timeline = SqliteTimelineBackend::open(path)?;
        let queue = SqliteAgentMessageQueueStore::open(path)?;
        let receipts = ReceiptStore::open(path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            for suffix in ["", "-wal", "-shm", "-journal"] {
                let file = if suffix.is_empty() {
                    path.to_path_buf()
                } else {
                    let mut os = path.as_os_str().to_os_string();
                    os.push(suffix);
                    PathBuf::from(os)
                };
                if file.exists() {
                    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600))?;
                }
            }
        }
        Ok(Self {
            path: Some(path.to_path_buf()),
            timeline,
            queue,
            receipts,
        })
    }

    /// Open an existing database read-only: every module opens
    /// with `SQLITE_OPEN_READ_ONLY`, so nothing is created,
    /// migrated, or chmodded. A missing file is an error (the
    /// caller decides whether absence means "no timeline yet").
    pub fn open_read_only(path: &Path) -> Result<Self, StoreError> {
        preflight_schema_versions(path, false)?;
        Ok(Self {
            path: Some(path.to_path_buf()),
            timeline: SqliteTimelineBackend::open_read_only(path)?,
            queue: SqliteAgentMessageQueueStore::open_read_only(path)?,
            receipts: ReceiptStore::open_read_only(path)?,
        })
    }

    /// In-memory store for tests. Note the two modules get separate
    /// in-memory databases here (two connections cannot share `:memory:`);
    /// anything that needs one file — reopen persistence, cross-module
    /// reads — must use [`SqliteStore::open`] on a temp path instead.
    pub fn open_in_memory() -> Result<Self, StoreError> {
        let timeline = SqliteTimelineBackend::open_in_memory()?;
        let queue = SqliteAgentMessageQueueStore::open_in_memory()?;
        let receipts = ReceiptStore::open_in_memory()?;
        Ok(Self {
            path: None,
            timeline,
            queue,
            receipts,
        })
    }

    /// Passive WAL checkpoint on a fresh connection: folds
    /// as many WAL frames as readers allow without blocking
    /// writers. Run from `spawn_blocking` by the core's
    /// checkpoint worker (writer connections have
    /// `wal_autocheckpoint=0`). Returns SQLite's
    /// `(busy, log_frames, checkpointed_frames)`.
    pub fn checkpoint_passive(path: &Path) -> Result<(i64, i64, i64), StoreError> {
        // No CREATE: checkpointing a missing database must
        // error, not create an empty file that later reads
        // as an existing (already-migrated) database.
        let conn = rusqlite::Connection::open_with_flags(
            path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
        )?;
        conn.busy_timeout(std::time::Duration::from_millis(5000))?;
        conn.pragma_update(None, "journal_size_limit", "67108864")?;
        let row = conn.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })?;
        Ok(row)
    }

    /// Reclaim up to `max_pages` freelist pages back to the
    /// filesystem on a fresh connection. Returns
    /// `(freelist_before, freelist_after)`. Bounded per call
    /// so the checkpoint worker can shrink the file steadily
    /// without stalling turns.
    pub fn reclaim_freelist(path: &Path, max_pages: i64) -> Result<(i64, i64), StoreError> {
        let conn = rusqlite::Connection::open_with_flags(
            path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
        )?;
        conn.busy_timeout(std::time::Duration::from_millis(5000))?;
        let before: i64 = conn.query_row("PRAGMA freelist_count", [], |row| row.get(0))?;
        if before == 0 {
            return Ok((0, 0));
        }
        let auto_vacuum: i64 = conn.query_row("PRAGMA auto_vacuum", [], |row| row.get(0))?;
        if auto_vacuum == 2 {
            // One incremental_vacuum call truncates as little
            // as a single tail page in WAL mode; loop until
            // the call's page budget is spent or the freelist
            // stops shrinking.
            let mut remaining = max_pages;
            let mut current = before;
            while remaining > 0 {
                conn.execute_batch(&format!("PRAGMA incremental_vacuum({remaining})"))?;
                let now: i64 = conn.query_row("PRAGMA freelist_count", [], |row| row.get(0))?;
                if now >= current {
                    break;
                }
                remaining -= current - now;
                current = now;
            }
        } else {
            // Legacy database (auto_vacuum=NONE): the pragma
            // alone is inert until a VACUUM rebuilds the file.
            // Convert once, here in the worker (never on the
            // startup path), and only when the freelist is
            // large enough to justify blocking writers for the
            // rebuild: >32MiB and >25% of the file.
            let page_count: i64 = conn.query_row("PRAGMA page_count", [], |row| row.get(0))?;
            let page_size: i64 = conn.query_row("PRAGMA page_size", [], |row| row.get(0))?;
            let freelist_bytes = before.saturating_mul(page_size);
            if freelist_bytes > 32 * 1024 * 1024 && before * 4 > page_count {
                conn.pragma_update(None, "auto_vacuum", "INCREMENTAL")?;
                conn.execute_batch("VACUUM")?;
            }
        }
        let after: i64 = conn.query_row("PRAGMA freelist_count", [], |row| row.get(0))?;
        Ok((before, after))
    }

    /// The database path, or `None` for an in-memory store.
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// The kernel timeline backend (full API, including subagent scopes).
    pub fn timeline_backend(&self) -> &SqliteTimelineBackend {
        &self.timeline
    }

    /// Shared count of commits landed on the timeline
    /// connection since open (see
    /// [`SqliteTimelineBackend::commit_counter`]).
    pub fn timeline_commit_counter(&self) -> std::sync::Arc<std::sync::atomic::AtomicUsize> {
        self.timeline.commit_counter()
    }

    /// The kernel queue store (full API).
    pub fn queue_store(&self) -> &SqliteAgentMessageQueueStore {
        &self.queue
    }

    /// The idempotency receipt journal (`agent_request_receipts`).
    pub fn receipts(&self) -> &ReceiptStore {
        &self.receipts
    }

    /// Claim a receipt and replace one recipient's queue rows in
    /// ONE transaction on the queue connection (both tables live
    /// in the same database file). Admission used to claim the
    /// receipt and persist the queue as two writes: a crash
    /// between them left an `admitted` receipt with no queue row,
    /// and the client's retry was acked `duplicate` for a prompt
    /// that never ran. Here either both land or neither does.
    ///
    /// `Ok(Existing(..))` means the key was already claimed; the
    /// queue replace was rolled back untouched.
    /// `Err(ClaimQueueError::Queue(..))` is a queue Conflict/Full:
    /// rolled back too, so the key stays retryable.
    ///
    /// File-backed stores only: the in-memory store's modules are
    /// separate databases, so the receipt table is absent on the
    /// queue connection and this errors instead of splitting.
    #[allow(clippy::too_many_arguments)] // receipt claim fields + queue replace
    pub fn claim_receipt_and_replace_queue(
        &self,
        namespace: &str,
        scope_id: &str,
        key: &str,
        request_hash: &str,
        result_json: Option<&str>,
        now: &str,
        recipient_id: &str,
        inputs: &[EnqueueStoreInput],
    ) -> Result<ReceiptClaim, ClaimQueueError> {
        if self.path.is_none() {
            return Err(ClaimQueueError::Store(StoreError::Message(
                "claim+queue atomic commit needs a file-backed store".into(),
            )));
        }
        let conn = self.queue.connection();
        let tx =
            rusqlite::Transaction::new_unchecked(&conn, rusqlite::TransactionBehavior::Immediate)
                .map_err(StoreError::from)?;
        let claim = crate::receipts::claim_on(
            &tx,
            namespace,
            scope_id,
            key,
            request_hash,
            result_json,
            now,
            ReceiptState::Admitted,
        )?;
        if matches!(claim, ReceiptClaim::Existing(_)) {
            return Ok(claim); // drop tx: queue untouched
        }
        match self
            .queue
            .replace_recipient_in_tx(&tx, recipient_id, inputs)
            .map_err(|e| ClaimQueueError::Store(e.into()))?
        {
            None => {
                tx.commit().map_err(StoreError::from)?;
                Ok(claim)
            }
            Some(outcome) => Err(ClaimQueueError::Queue(Box::new(outcome))), // drop tx: both roll back
        }
    }

    /// `(module, version, min_reader_version)` rows in `schema_versions`,
    /// ordered by module. Expected: `[("agent_message_queues", 1, 1),
    /// ("agent_request_receipts", 2, 1), ("timeline", 2, 2)]` (see
    /// [`crate::schema::SCHEMA_VERSIONS`]).
    pub fn schema_versions(&self) -> Result<Vec<(String, i64, i64)>, StoreError> {
        let conn = self.timeline.read_connection();
        let mut stmt = conn.prepare(
            "SELECT module, version, min_reader_version FROM schema_versions ORDER BY module",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, i64>(2)?,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }
}

/// Failure of [`SqliteStore::claim_receipt_and_replace_queue`]:
/// either the store itself, or the queue replace refusing
/// (Conflict/Full) with the receipt claim rolled back with it.
#[derive(Debug)]
pub enum ClaimQueueError {
    Store(StoreError),
    Queue(Box<EnqueueStoreResult>),
}

impl From<StoreError> for ClaimQueueError {
    fn from(e: StoreError) -> Self {
        ClaimQueueError::Store(e)
    }
}

impl std::fmt::Display for ClaimQueueError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ClaimQueueError::Store(e) => write!(f, "{e}"),
            ClaimQueueError::Queue(outcome) => write!(f, "queue replace refused: {outcome:?}"),
        }
    }
}

impl std::error::Error for ClaimQueueError {}

impl std::fmt::Debug for SqliteStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteStore")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{TimelineEntry, TimelineScope, TimelineSeed};

    #[test]
    fn open_read_only_creates_nothing_and_refuses_writes() {
        use crate::timeline::TimelineStore as _;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("paseo.db");
        // Missing file: error, and still missing afterwards.
        assert!(SqliteStore::open_read_only(&path).is_err());
        assert!(!path.exists());

        drop(SqliteStore::open(&path).unwrap());
        let store = SqliteStore::open_read_only(&path).unwrap();
        assert_eq!(store.schema_versions().unwrap().len(), 3);
        // Writes are refused by SQLite itself, not by convention.
        assert!(store
            .create_timeline("agent-1", crate::TimelineSeed::default())
            .is_err());
    }

    #[test]
    fn delete_recipient_removes_counter_row_and_items() {
        // Loop 59 L1: recipient counter rows leaked forever —
        // one per agent id that ever queued. delete_recipient
        // (agent-gone paths only) removes items + counter row;
        // clear keeps the row so live seq stays monotonic.
        let dir = tempfile::tempdir().unwrap();
        let store = SqliteStore::open(&dir.path().join("agents-core.db")).unwrap();
        store
            .queue_store()
            .enqueue(queue_input("m1", "fp1"))
            .unwrap();
        store.queue_store().clear_recipient("agt-1").unwrap();
        let recipients: i64 = store
            .timeline_backend()
            .connection()
            .query_row(
                "SELECT COUNT(*) FROM agent_message_queue_recipients",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(recipients, 1, "clear keeps the counter row");
        store.queue_store().delete_recipient("agt-1").unwrap();
        let recipients: i64 = store
            .timeline_backend()
            .connection()
            .query_row(
                "SELECT COUNT(*) FROM agent_message_queue_recipients",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(recipients, 0, "delete_recipient removes the counter row");
        assert!(store.queue_store().list_recipients().unwrap().is_empty());
    }

    #[test]
    fn head_read_does_not_observe_uncommitted_writer_state() {
        // Loop 59 M5: reads run on a read connection — an
        // uncommitted writer transaction must be invisible to
        // them (and must not block them).
        let dir = tempfile::tempdir().unwrap();
        let store = SqliteStore::open(&dir.path().join("agents-core.db")).unwrap();
        let backend = store.timeline_backend();
        let scope = TimelineScope::root("agent-1");
        backend
            .create(
                &scope,
                TimelineSeed {
                    epoch: Some("e1".into()),
                    ..Default::default()
                },
            )
            .unwrap();
        let writer = backend.connection();
        let tx =
            rusqlite::Transaction::new_unchecked(&writer, rusqlite::TransactionBehavior::Immediate)
                .unwrap();
        tx.execute(
            "UPDATE timeline_scopes SET epoch = 'e2' WHERE agent_id = 'agent-1'",
            [],
        )
        .unwrap();
        let seen = backend.head_read(&scope).unwrap().unwrap();
        assert_eq!(
            seen.epoch, "e1",
            "read path observed uncommitted writer state"
        );
        tx.commit().unwrap();
        let seen = backend.head_read(&scope).unwrap().unwrap();
        assert_eq!(seen.epoch, "e2", "read path sees the commit afterwards");
    }

    #[test]
    fn reclaim_freelist_shrinks_database_file() {
        // Loop 59 L2: freed pages must return to the
        // filesystem (bounded per call), not pin the file at
        // its high-water mark forever.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("agents-core.db");
        let store = SqliteStore::open(&path).unwrap();
        let backend = store.timeline_backend();
        let scope = TimelineScope::root("agent-1");
        backend.create(&scope, TimelineSeed::default()).unwrap();
        let big = "x".repeat(8192);
        let entries: Vec<TimelineEntry> = (0..200)
            .map(|i| {
                TimelineEntry::with_turn(
                    serde_json::json!({"type":"assistant_message","text":big}),
                    &format!("t{i}"),
                    "2026-11-25T10:00:00.000Z",
                )
            })
            .collect();
        backend.append(&scope, &entries).unwrap();
        backend.delete(&scope).unwrap();
        SqliteStore::checkpoint_passive(&path).unwrap();
        let conn = backend.connection();
        let freelist: i64 = conn
            .query_row("PRAGMA freelist_count", [], |row| row.get(0))
            .unwrap();
        assert!(freelist > 0, "delete left freelist pages");
        let pages_before: i64 = conn
            .query_row("PRAGMA page_count", [], |row| row.get(0))
            .unwrap();
        for _ in 0..20 {
            let (_, after) = SqliteStore::reclaim_freelist(&path, 256).unwrap();
            if after == 0 {
                break;
            }
        }
        let freelist: i64 = conn
            .query_row("PRAGMA freelist_count", [], |row| row.get(0))
            .unwrap();
        let pages_after: i64 = conn
            .query_row("PRAGMA page_count", [], |row| row.get(0))
            .unwrap();
        assert_eq!(freelist, 0, "reclaim drained the freelist");
        assert!(
            pages_after < pages_before,
            "page_count shrank: {pages_before} -> {pages_after}"
        );
    }

    #[test]
    fn reclaim_converts_legacy_database_past_threshold() {
        // Loop 59 L2 legacy path: a database created with
        // auto_vacuum=NONE converts to INCREMENTAL via one
        // VACUUM in the reclaim worker once its freelist is
        // large (>32MiB and >25% of pages); data survives.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("agents-core.db");
        {
            let conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE scratch (payload BLOB);
                 WITH RECURSIVE gen(n) AS (
                   SELECT 1 UNION ALL SELECT n + 1 FROM gen WHERE n < 5000
                 )
                 INSERT INTO scratch SELECT zeroblob(8192) FROM gen;
                 DELETE FROM scratch;",
            )
            .unwrap();
            let mode: i64 = conn
                .query_row("PRAGMA auto_vacuum", [], |row| row.get(0))
                .unwrap();
            assert_eq!(mode, 0, "legacy fixture starts at NONE");
        }
        let store = SqliteStore::open(&path).unwrap();
        let (before, after) = SqliteStore::reclaim_freelist(&path, 256).unwrap();
        assert!(before > 0);
        assert_eq!(after, 0, "conversion drained the freelist");
        // Read the mode on a fresh connection: the store's
        // long-lived connections cache the pre-conversion
        // header value.
        let fresh = rusqlite::Connection::open(&path).unwrap();
        let mode: i64 = fresh
            .query_row("PRAGMA auto_vacuum", [], |row| row.get(0))
            .unwrap();
        assert_eq!(mode, 2, "converted to INCREMENTAL");
        assert_eq!(store.schema_versions().unwrap().len(), 3, "data survived");
    }

    #[test]
    fn backends_do_not_convoy_behind_one_writer() {
        // Loop 59 M5: with the timeline writer connection
        // parked inside an open IMMEDIATE transaction, a
        // queue write and a timeline read on other threads
        // still complete (per-backend locks + WAL read
        // connection; previously one core-wide mutex
        // serialized all three).
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("agents-core.db");
        let store = std::sync::Arc::new(SqliteStore::open(&path).unwrap());
        let scope = TimelineScope::root("agent-1");
        store
            .timeline_backend()
            .create(
                &scope,
                TimelineSeed {
                    epoch: Some("e1".into()),
                    ..Default::default()
                },
            )
            .unwrap();

        let (parked_tx, parked_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let writer_store = store.clone();
        let writer = std::thread::spawn(move || {
            let conn = writer_store.timeline_backend().connection();
            let tx = rusqlite::Transaction::new_unchecked(
                &conn,
                rusqlite::TransactionBehavior::Immediate,
            )
            .unwrap();
            tx.execute(
                "UPDATE timeline_scopes SET epoch = 'e2' WHERE agent_id = 'agent-1'",
                [],
            )
            .unwrap();
            parked_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            tx.commit().unwrap();
        });
        parked_rx.recv().unwrap();

        let (done_tx, done_rx) = std::sync::mpsc::channel::<&'static str>();
        let queue_store = store.clone();
        let queue_done = done_tx.clone();
        std::thread::spawn(move || {
            queue_store
                .queue_store()
                .enqueue(queue_input("m1", "fp1"))
                .unwrap();
            queue_done.send("queue").unwrap();
        });
        let read_store = store.clone();
        std::thread::spawn(move || {
            let head = read_store
                .timeline_backend()
                .head_read(&TimelineScope::root("agent-1"))
                .unwrap()
                .unwrap();
            assert_eq!(head.epoch, "e1", "read sees committed state only");
            done_tx.send("read").unwrap();
        });
        // The read completes behind the parked writer. The
        // queue write still serializes at SQLite's
        // single-writer lock (inherent), but it no longer
        // waits on a Rust-level convoy: it lands as soon as
        // the parked transaction commits, inside its busy
        // timeout.
        assert_eq!(
            done_rx
                .recv_timeout(std::time::Duration::from_secs(10))
                .expect("timeline read completes behind parked writer"),
            "read"
        );
        release_tx.send(()).unwrap();
        assert_eq!(
            done_rx
                .recv_timeout(std::time::Duration::from_secs(10))
                .expect("queue write lands after writer commits"),
            "queue"
        );
        writer.join().unwrap();
    }

    fn queue_input(id: &str, fingerprint: &str) -> EnqueueStoreInput {
        EnqueueStoreInput {
            id: id.into(),
            recipient_id: "agt-1".into(),
            enqueued_at: "2026-12-16T00:00:00Z".into(),
            text: "hello".into(),
            attachments: serde_json::json!([]),
            source: None,
            session_mode: None,
            provider_switch: None,
            unarchive: false,
            clear_pending_permissions: false,
            urgency: None,
            held: false,
            fingerprint: Some(fingerprint.into()),
            insert_before_id: None,
        }
    }

    #[test]
    fn claim_and_queue_replace_commit_or_roll_back_together() {
        let dir = tempfile::tempdir().unwrap();
        let store = SqliteStore::open(&dir.path().join("agents-core.db")).unwrap();
        let now = "2026-12-16T00:00:00Z";
        // Claim + queue row land together.
        let claim = store
            .claim_receipt_and_replace_queue(
                "agent.prompt",
                "agt-1",
                "m1",
                "hash",
                None,
                now,
                "agt-1",
                &[queue_input("m1", "fp1")],
            )
            .unwrap();
        assert!(matches!(claim, ReceiptClaim::Claimed(_)));
        assert_eq!(
            store
                .queue_store()
                .list_by_recipient("agt-1")
                .unwrap()
                .len(),
            1
        );
        // Existing claim: queue replace rolled back, rows untouched.
        let claim = store
            .claim_receipt_and_replace_queue(
                "agent.prompt",
                "agt-1",
                "m1",
                "hash",
                None,
                now,
                "agt-1",
                &[queue_input("m2", "fp2")],
            )
            .unwrap();
        assert!(matches!(claim, ReceiptClaim::Existing(_)));
        let rows = store.queue_store().list_by_recipient("agt-1").unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, "m1");
        // Queue conflict (same id, different fingerprint in one
        // replace): the receipt claim rolls back with it, so the
        // key stays retryable instead of acking a lost prompt.
        let err = store
            .claim_receipt_and_replace_queue(
                "agent.prompt",
                "agt-1",
                "m3",
                "hash",
                None,
                now,
                "agt-1",
                &[queue_input("m3", "fp-a"), queue_input("m3", "fp-b")],
            )
            .unwrap_err();
        assert!(matches!(err, ClaimQueueError::Queue(_)), "{err}");
        assert!(store
            .receipts()
            .get("agent.prompt", "agt-1", "m3")
            .unwrap()
            .is_none());
        assert_eq!(
            store.queue_store().list_by_recipient("agt-1").unwrap()[0].id,
            "m1"
        );
    }

    #[test]
    fn claim_and_queue_full_rolls_back_receipt_and_queue() {
        let dir = tempfile::tempdir().unwrap();
        let store = SqliteStore::open(&dir.path().join("agents-core.db")).unwrap();
        let now = "2026-12-16T00:00:00Z";
        // Fill the queue to the cap through the claim path.
        let full: Vec<EnqueueStoreInput> = (0..100)
            .map(|i| queue_input(&format!("m{i}"), &format!("fp{i}")))
            .collect();
        store
            .claim_receipt_and_replace_queue(
                "agent.prompt",
                "agt-1",
                "m0",
                "hash",
                None,
                now,
                "agt-1",
                &full,
            )
            .unwrap();
        // One more desired row is growth past the cap: Full, and
        // the receipt claim rolls back with the queue replace so
        // the key stays retryable and the queue is untouched.
        let mut grown = full.clone();
        grown.push(queue_input("m100", "fp100"));
        let err = store
            .claim_receipt_and_replace_queue(
                "agent.prompt",
                "agt-1",
                "m100",
                "hash",
                None,
                now,
                "agt-1",
                &grown,
            )
            .unwrap_err();
        assert!(
            matches!(
                err,
                ClaimQueueError::Queue(ref outcome)
                    if matches!(**outcome, EnqueueStoreResult::Full { limit: 100 })
            ),
            "{err}"
        );
        assert!(store
            .receipts()
            .get("agent.prompt", "agt-1", "m100")
            .unwrap()
            .is_none());
        assert_eq!(
            store
                .queue_store()
                .list_by_recipient("agt-1")
                .unwrap()
                .len(),
            100
        );
    }

    #[test]
    fn preflight_refuses_newer_schema_without_partial_migration() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("agents-core.db");
        drop(SqliteStore::open(&path).unwrap());
        // Simulate a newer build: timeline v3 (min_reader still
        // readable) plus an unknown module row.
        {
            let conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute(
                "UPDATE schema_versions SET version = 3 WHERE module = 'timeline'",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO schema_versions VALUES ('future_module', 9, 9)",
                [],
            )
            .unwrap();
        }
        // Writable open fails closed before migrating anything.
        let err = SqliteStore::open(&path).err().unwrap();
        assert!(err.to_string().contains("newer than supported"), "{err}");
        // Read-only open is allowed (min_reader ok) and the
        // unknown module row is preserved.
        let store = SqliteStore::open_read_only(&path).unwrap();
        let versions = store.schema_versions().unwrap();
        assert!(versions.contains(&("timeline".to_string(), 3, 2)));
        assert!(versions.contains(&("future_module".to_string(), 9, 9)));
        drop(store);
        // min_reader beyond support refuses even read-only.
        {
            let conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute(
                "UPDATE schema_versions SET min_reader_version = 3 WHERE module = 'timeline'",
                [],
            )
            .unwrap();
        }
        assert!(SqliteStore::open_read_only(&path).is_err());
    }

    #[test]
    fn open_stamps_all_schema_versions() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("paseo.db");
        let store = SqliteStore::open(&path).unwrap();
        assert_eq!(store.path(), Some(path.as_path()));
        assert_eq!(
            store.schema_versions().unwrap(),
            vec![
                ("agent_message_queues".to_string(), 1, 1),
                ("agent_request_receipts".to_string(), 2, 1),
                ("timeline".to_string(), 2, 2),
            ]
        );
        // Reopening the same file is a no-op migration-wise.
        drop(store);
        let reopened = SqliteStore::open(&path).unwrap();
        assert_eq!(
            reopened.schema_versions().unwrap(),
            vec![
                ("agent_message_queues".to_string(), 1, 1),
                ("agent_request_receipts".to_string(), 2, 1),
                ("timeline".to_string(), 2, 2),
            ]
        );
    }

    #[test]
    fn partial_migration_self_heals_and_newer_schema_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("paseo.db");
        drop(SqliteStore::open(&path).unwrap());
        // Simulate the old non-transactional crash: v2 column present,
        // stamp still v1, second column missing.
        {
            let conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute_batch(
                "ALTER TABLE timeline_scopes DROP COLUMN active_segment_start_seq;
                 UPDATE schema_versions SET version = 1, min_reader_version = 1
                   WHERE module = 'timeline';",
            )
            .unwrap();
        }
        let store = SqliteStore::open(&path).unwrap();
        assert!(store
            .schema_versions()
            .unwrap()
            .contains(&("timeline".to_string(), 2, 2)));
        drop(store);
        // A queue schema from a newer binary must refuse writable open
        // before mutating (previously setup never checked min_reader).
        {
            let conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute(
                "UPDATE schema_versions SET version = 2, min_reader_version = 2
                 WHERE module = 'agent_message_queues'",
                [],
            )
            .unwrap();
        }
        assert!(SqliteStore::open(&path).is_err());
        let conn = rusqlite::Connection::open(&path).unwrap();
        let version: i64 = conn
            .query_row(
                "SELECT version FROM schema_versions WHERE module = 'agent_message_queues'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(version, 2, "refused open must not rewrite the stamp");
    }

    #[test]
    fn concurrent_first_open_serializes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("paseo.db");
        let handles: Vec<_> = (0..4)
            .map(|_| {
                let path = path.clone();
                std::thread::spawn(move || SqliteStore::open(&path).map(|_| ()))
            })
            .collect();
        for handle in handles {
            handle.join().unwrap().unwrap();
        }
    }

    #[test]
    fn reopen_persists_across_instances() {
        use crate::timeline::TimelineStore as _;
        use crate::timeline_backend::{TimelineEntry, TimelineScope};
        use serde_json::json;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("paseo.db");
        {
            let store = SqliteStore::open(&path).unwrap();
            store
                .create_timeline(
                    "agent-1",
                    crate::TimelineSeed {
                        epoch: Some("e1".into()),
                        ..Default::default()
                    },
                )
                .unwrap();
            store
                .append(
                    "agent-1",
                    &[TimelineEntry::with_turn(
                        json!({"type":"user_message","text":"hi","messageId":"m1","clientMessageId":"c1"}),
                        "t1",
                        "2026-12-11T10:00:00.000Z",
                    )],
                )
                .unwrap();
        }
        // Simulate a process restart: drop the store, reopen the file.
        let store = SqliteStore::open(&path).unwrap();
        let head = store.head("agent-1").unwrap().unwrap();
        assert_eq!(head.epoch, "e1");
        assert_eq!(head.seq, 1);
        assert_eq!(head.size, 1);
        let rows = store.read_rows("agent-1").unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["item"]["text"], "hi");
        assert_eq!(
            store
                .timeline_backend()
                .head(&TimelineScope::root("agent-1"))
                .unwrap()
                .unwrap()
                .epoch,
            "e1"
        );
    }

    #[test]
    fn combined_migrate_queue_reopen_flow() {
        // One file: JSONL migration, queue use, timeline appends, then a
        // "process restart" reopen proving both modules persisted.
        use crate::migrate::migrate_jsonl_timeline_dir;
        use crate::queue::MessageQueueStore as _;
        use crate::timeline::TimelineStore as _;
        use crate::{EnqueueStoreInput, EnqueueStoreResult, TimelineEntry};
        use serde_json::json;

        let dir = tempfile::tempdir().unwrap();
        let home = dir.path();
        let timeline_dir = home.join("timeline");
        std::fs::create_dir_all(&timeline_dir).unwrap();
        std::fs::write(
            timeline_dir.join("agent-9.jsonl"),
            "{\"seq\":1,\"timestamp\":\"2026-12-11T10:00:00.000Z\",\"turnId\":\"t1\",\"type\":\"user_message\",\"message_id\":\"m1\",\"text\":\"do it\"}\n\
             {\"seq\":2,\"timestamp\":\"2026-12-11T10:00:01.000Z\",\"turnId\":\"t1\",\"type\":\"assistant_message\",\"message_id\":\"a1\",\"text\":\"done\"}\n",
        )
        .unwrap();

        let db = home.join("paseo.db");
        {
            let store = SqliteStore::open(&db).unwrap();
            let reports = migrate_jsonl_timeline_dir(home, &store).unwrap();
            assert_eq!(reports.len(), 1);
            assert_eq!(reports[0].agent_id, "agent-9");
            assert_eq!(reports[0].rows_imported, 2);

            match store
                .enqueue(EnqueueStoreInput {
                    id: "q1".into(),
                    recipient_id: "agent-9".into(),
                    enqueued_at: "2026-12-11T10:00:02.000Z".into(),
                    text: "follow-up".into(),
                    attachments: json!([]),
                    source: None,
                    session_mode: None,
                    provider_switch: None,
                    unarchive: false,
                    clear_pending_permissions: false,
                    urgency: None,
                    held: false,
                    fingerprint: None,
                    insert_before_id: None,
                })
                .unwrap()
            {
                EnqueueStoreResult::Inserted(m) => assert_eq!(m.seq, 1),
                other => panic!("{other:?}"),
            }
            store
                .append(
                    "agent-9",
                    &[TimelineEntry::with_turn(
                        json!({"type":"user_message","text":"more","messageId":"m2","clientMessageId":"m2"}),
                        "t2",
                        "2026-12-11T10:00:03.000Z",
                    )],
                )
                .unwrap();
        }

        let store = SqliteStore::open(&db).unwrap();
        let rows = store.read_rows("agent-9").unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[2]["seqStart"], 3);
        assert_eq!(rows[2]["item"]["text"], "more");
        let queued = store.list_by_recipient("agent-9").unwrap();
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0].text, "follow-up");
    }

    #[cfg(unix)]
    #[test]
    fn db_and_sidecars_are_0600_on_every_open() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("paseo.db");
        let store = SqliteStore::open(&path).unwrap();
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&path), 0o600);
        for suffix in ["-wal", "-shm"] {
            let mut os = path.as_os_str().to_os_string();
            os.push(suffix);
            let sidecar = PathBuf::from(os);
            if sidecar.exists() {
                assert_eq!(mode(&sidecar), 0o600, "{suffix}");
            }
        }
        drop(store);
        // A pre-existing loose DB is tightened on reopen.
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        let _store = SqliteStore::open(&path).unwrap();
        assert_eq!(mode(&path), 0o600);
    }

    #[cfg(unix)]
    #[test]
    fn open_creates_private_parents_and_refuses_symlinked_parent() {
        use std::os::unix::fs::PermissionsExt;
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        let dir = tempfile::tempdir().unwrap();
        // Fresh nested path: missing parents 0700, file 0600.
        let path = dir.path().join("a").join("b").join("paseo.db");
        let store = SqliteStore::open(&path).unwrap();
        assert_eq!(mode(&dir.path().join("a")), 0o700);
        assert_eq!(mode(&dir.path().join("a").join("b")), 0o700);
        assert_eq!(mode(&path), 0o600);
        drop(store);
        // Pre-existing loose parent is never chmodded.
        let loose = dir.path().join("loose");
        std::fs::create_dir_all(&loose).unwrap();
        std::fs::set_permissions(&loose, std::fs::Permissions::from_mode(0o755)).unwrap();
        let loose_path = loose.join("paseo.db");
        let store = SqliteStore::open(&loose_path).unwrap();
        assert_eq!(mode(&loose), 0o755);
        assert_eq!(mode(&loose_path), 0o600);
        drop(store);
        // Symlinked immediate parent: refused, target untouched.
        let target = dir.path().join("shared");
        std::fs::create_dir_all(&target).unwrap();
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o755)).unwrap();
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        assert!(SqliteStore::open(&link.join("paseo.db")).is_err());
        assert!(!target.join("paseo.db").exists());
        assert_eq!(mode(&target), 0o755);
    }

    #[test]
    fn wal_autocheckpoint_off_and_passive_checkpoint_folds() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("agents-core.db");
        let store = SqliteStore::open(&path).unwrap();
        for conn in [
            store.timeline_backend().connection(),
            store.queue_store().connection(),
            store.receipts().connection(),
        ] {
            let value: i64 = conn
                .query_row("PRAGMA wal_autocheckpoint", [], |row| row.get(0))
                .unwrap();
            assert_eq!(value, 0, "writer autocheckpoint must be off");
            let limit: i64 = conn
                .query_row("PRAGMA journal_size_limit", [], |row| row.get(0))
                .unwrap();
            assert_eq!(limit, 67_108_864, "WAL size limit must be set");
        }
        let (busy, _log, _done) = SqliteStore::checkpoint_passive(&path).unwrap();
        assert_eq!(busy, 0);
    }

    #[test]
    fn checkpoint_passive_creates_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("missing.db");
        assert!(SqliteStore::checkpoint_passive(&path).is_err());
        assert!(!path.exists(), "checkpoint must not create the database");
    }
}
