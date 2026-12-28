//! Port of the SQLite agent message queue store
//! (`packages/server/src/server/agent/agent-messages/internal/sqlite-store.ts`)
//! plus its pure helpers from `queue-state.ts` / `store.ts`.
//!
//! Schema is byte-compatible with TS `agentMessageQueueSchema` v1
//! (`agent_message_queues` module, 1 migration): the Rust store opens the
//! same `paseo.db` file, creates the same two tables, and stamps the same
//! `schema_versions` row, so a TS-written database is readable by Rust and
//! vice versa (verified by the bidirectional cross-read contract test).
//!
//! Compatibility notes vs the TS store:
//! - Caller-supplied strings are stored as JSON text (`id_json`, `text_json`,
//!   `session_mode_json`, `fingerprint_json`) exactly like TS, so NUL bytes
//!   and lone surrogates survive identically. Structured payloads
//!   (`attachments_json`, `source_json`, `provider_switch_json`) are JSON
//!   values passed through opaquely.
//! - `seq` allocation with `insertBeforeId` shifting mirrors TS
//!   `allocateSequence`, including descending-order updates so the
//!   `UNIQUE (recipient_id, seq)` constraint holds at every step.
//! - `next_seq` in the recipients table is monotonic across
//!   withdraw/remove/clear — never regresses.
//! - Enqueue duplicate detection compares fingerprints (`None == None`
//!   counts as duplicate); capacity is `MAX_AGENT_QUEUE_DEPTH = 100`.
//! - All mutations run in a single transaction per call, matching the TS
//!   `DaemonDatabase.write` atomicity.
//!
//! No napi binding: stateful IO owned by the Rust core, exercised by
//! Rust contract tests and the production store path.

use rusqlite::{
    params, Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior,
};
use serde_json::Value;
use std::path::Path;
use std::sync::Arc;

/// `MAX_AGENT_QUEUE_DEPTH` from TS `store.ts`.
pub const MAX_AGENT_QUEUE_DEPTH: i64 = 100;

/// Startup-restore precheck caps, per recipient: a persisted
/// queue past either bound is not loaded into memory at all
/// (its agent's queue freezes fail-closed, rows preserved).
/// Admission caps depth at [`MAX_AGENT_QUEUE_DEPTH`] and text
/// well under these, so only a foreign/corrupt writer or a
/// grandfathered store can trip them; the bounds sit far above
/// any queue admission could have built, purely to keep a
/// hostile database from forcing an unbounded restore load.
pub const MAX_RESTORE_QUEUE_ROWS: i64 = 10_000;
pub const MAX_RESTORE_QUEUE_STORED_BYTES: i64 = 256 * 1024 * 1024;

/// TS `agentMessageQueueSchema` v1 migration, verbatim.
const SCHEMA_V1: &str = "
CREATE TABLE IF NOT EXISTS agent_message_queue_recipients (
  recipient_id TEXT PRIMARY KEY,
  next_seq INTEGER NOT NULL CHECK (next_seq >= 1)
);

CREATE TABLE IF NOT EXISTS agent_message_queue_items (
  recipient_id TEXT NOT NULL REFERENCES agent_message_queue_recipients (recipient_id) ON DELETE CASCADE,
  id_json TEXT NOT NULL,
  seq INTEGER NOT NULL CHECK (seq >= 1),
  enqueued_at TEXT NOT NULL,
  text_json TEXT NOT NULL,
  attachments_json TEXT NOT NULL,
  source_json TEXT,
  session_mode_json TEXT,
  provider_switch_json TEXT,
  unarchive INTEGER NOT NULL CHECK (unarchive IN (0, 1)),
  clear_pending_permissions INTEGER NOT NULL CHECK (clear_pending_permissions IN (0, 1)),
  urgency TEXT CHECK (urgency IS NULL OR urgency IN ('steer', 'interrupt')),
  held INTEGER NOT NULL CHECK (held IN (0, 1)),
  state TEXT NOT NULL CHECK (state IN ('queued', 'dispatching')),
  dispatch_attempted_at TEXT,
  fingerprint_json TEXT,
  PRIMARY KEY (recipient_id, id_json),
  UNIQUE (recipient_id, seq)
);
";

const ITEM_COLUMNS: &str = "recipient_id, id_json, seq, enqueued_at, text_json, attachments_json, source_json, session_mode_json, provider_switch_json, unarchive, clear_pending_permissions, urgency, held, state, dispatch_attempted_at, fingerprint_json";

/// TS `QueuedMessageState`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueuedMessageState {
    Queued,
    Dispatching,
}

impl QueuedMessageState {
    fn as_str(self) -> &'static str {
        match self {
            QueuedMessageState::Queued => "queued",
            QueuedMessageState::Dispatching => "dispatching",
        }
    }

    fn from_str(s: &str) -> Result<Self, QueueStoreError> {
        match s {
            "queued" => Ok(QueuedMessageState::Queued),
            "dispatching" => Ok(QueuedMessageState::Dispatching),
            other => Err(QueueStoreError::Message(format!(
                "corrupt queue row: unknown state {:?}",
                crate::bound_store_echo(other)
            ))),
        }
    }
}

/// TS `QueuedMessageUrgency`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueuedMessageUrgency {
    Steer,
    Interrupt,
}

impl QueuedMessageUrgency {
    fn as_str(self) -> &'static str {
        match self {
            QueuedMessageUrgency::Steer => "steer",
            QueuedMessageUrgency::Interrupt => "interrupt",
        }
    }

    fn from_str(s: &str) -> Result<Self, QueueStoreError> {
        match s {
            "steer" => Ok(QueuedMessageUrgency::Steer),
            "interrupt" => Ok(QueuedMessageUrgency::Interrupt),
            other => Err(QueueStoreError::Message(format!(
                "corrupt queue row: unknown urgency {:?}",
                crate::bound_store_echo(other)
            ))),
        }
    }
}

/// TS `PersistedQueuedMessage`. `attachments`/`source`/`provider_switch` are
/// opaque JSON values (the TS types are protocol schemas owned elsewhere);
/// everything else mirrors the TS record field-for-field.
#[derive(Clone, Debug, PartialEq)]
pub struct PersistedQueuedMessage {
    pub id: String,
    pub recipient_id: String,
    pub seq: i64,
    pub enqueued_at: String,
    pub text: String,
    pub attachments: Value,
    pub source: Option<Value>,
    pub session_mode: Option<String>,
    pub provider_switch: Option<Value>,
    pub unarchive: bool,
    pub clear_pending_permissions: bool,
    pub urgency: Option<QueuedMessageUrgency>,
    pub held: bool,
    pub state: QueuedMessageState,
    pub dispatch_attempted_at: Option<String>,
    pub fingerprint: Option<String>,
}

/// Light per-recipient summary for startup restore: who has
/// persisted rows, how many, and the sequence counter state —
/// no row payloads, so enumerating recipients never loads
/// every queue's text into memory. `max_seq`/`next_seq` are
/// `None` when the stored value is missing or not an integer
/// (a foreign/corrupt writer): the caller treats that
/// recipient's mirror as dirty and re-syncs it (which heals
/// the counter) instead of failing the whole enumeration.
/// A non-text `recipient_id` still errors the enumeration:
/// it cannot be attributed to any agent, so no per-recipient
/// isolation is possible.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueueRecipientSummary {
    pub recipient_id: String,
    pub row_count: i64,
    /// Sum of the stored byte lengths of every text column of
    /// this recipient's rows (JSON payloads included), computed
    /// in SQL without loading payloads: the restore precheck
    /// freezes a recipient past
    /// [`MAX_RESTORE_QUEUE_STORED_BYTES`] before any row loads.
    pub stored_bytes: i64,
    pub max_seq: Option<i64>,
    pub next_seq: Option<i64>,
}

/// TS `EnqueueStoreInput` = `Omit<PersistedQueuedMessage, "seq" | "state" |
/// "dispatchAttemptedAt">` plus optional `insertBeforeId`.
/// `text` is shared (`Arc<str>`): a whole-queue diff-sync builds
/// one input per row, and unchanged rows must not copy their
/// prompt bytes just to be compared and skipped — the store
/// encodes the text only for new/changed rows.
#[derive(Clone, Debug, PartialEq)]
pub struct EnqueueStoreInput {
    pub id: String,
    pub recipient_id: String,
    pub enqueued_at: String,
    pub text: Arc<str>,
    pub attachments: Value,
    pub source: Option<Value>,
    pub session_mode: Option<String>,
    pub provider_switch: Option<Value>,
    pub unarchive: bool,
    pub clear_pending_permissions: bool,
    pub urgency: Option<QueuedMessageUrgency>,
    pub held: bool,
    pub fingerprint: Option<String>,
    pub insert_before_id: Option<String>,
}

/// TS `EnqueueStoreResult`.
#[derive(Clone, Debug, PartialEq)]
pub enum EnqueueStoreResult {
    Inserted(PersistedQueuedMessage),
    Duplicate(PersistedQueuedMessage),
    Conflict,
    Full { limit: i64 },
}

/// TS `PromoteStoreResult`.
#[derive(Clone, Debug, PartialEq)]
#[allow(clippy::large_enum_variant)]
pub enum PromoteStoreResult {
    Promoted {
        promoted: Vec<PersistedQueuedMessage>,
        items: Vec<PersistedQueuedMessage>,
    },
    NotFound,
    AlreadyDispatching,
}

/// TS `WithdrawStoreResult`.
// Mirrors the TS result shape; boxing would churn callers.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq)]
pub enum WithdrawStoreResult {
    Withdrawn(PersistedQueuedMessage),
    NotFound,
    AlreadyDispatching,
}

/// Mirrors TS `assertValidRecipientId`
/// (`/^[a-zA-Z0-9_-]+$/`, throws `Invalid agent queue recipient id: <id>`).
pub fn assert_valid_recipient_id(recipient_id: &str) -> Result<(), String> {
    let valid = !recipient_id.is_empty()
        && recipient_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
    if valid {
        Ok(())
    } else {
        Err(format!(
            "Invalid agent queue recipient id: {}",
            agents_text::log_sanitize::log_field_capped(recipient_id, crate::MAX_STORE_ECHO_BYTES)
        ))
    }
}

fn encode_text(value: &str) -> String {
    serde_json::to_string(value).expect("string serializes")
}

fn decode_text(json: &str, field: &str) -> Result<String, QueueStoreError> {
    serde_json::from_str(json).map_err(|e| {
        QueueStoreError::Message(format!(
            "corrupt queue row: {field} is not a JSON string: {}",
            crate::bound_store_parse_error(&e)
        ))
    })
}

fn decode_value(json: &str, field: &str) -> Result<Value, QueueStoreError> {
    serde_json::from_str(json).map_err(|e| {
        QueueStoreError::Message(format!(
            "corrupt queue row: {field} is not valid JSON: {}",
            crate::bound_store_parse_error(&e)
        ))
    })
}

fn decode_opt_value(json: Option<&str>, field: &str) -> Result<Option<Value>, QueueStoreError> {
    json.map(|s| decode_value(s, field)).transpose()
}

fn decode_opt_text(json: Option<&str>, field: &str) -> Result<Option<String>, QueueStoreError> {
    json.map(|s| decode_text(s, field)).transpose()
}

fn decode_bool(value: i64, field: &str) -> Result<bool, QueueStoreError> {
    match value {
        0 => Ok(false),
        1 => Ok(true),
        other => Err(QueueStoreError::Message(format!(
            "corrupt queue row: {field} must be 0 or 1, got {other}"
        ))),
    }
}

struct RowParts {
    recipient_id: String,
    id_json: String,
    seq: i64,
    enqueued_at: String,
    text_json: String,
    attachments_json: String,
    source_json: Option<String>,
    session_mode_json: Option<String>,
    provider_switch_json: Option<String>,
    unarchive: i64,
    clear_pending_permissions: i64,
    urgency: Option<String>,
    held: i64,
    state: String,
    dispatch_attempted_at: Option<String>,
    fingerprint_json: Option<String>,
}

fn row_to_message(row: &RowParts) -> Result<PersistedQueuedMessage, QueueStoreError> {
    Ok(PersistedQueuedMessage {
        id: decode_text(&row.id_json, "id_json")?,
        recipient_id: row.recipient_id.clone(),
        seq: row.seq,
        enqueued_at: row.enqueued_at.clone(),
        text: decode_text(&row.text_json, "text_json")?,
        attachments: decode_value(&row.attachments_json, "attachments_json")?,
        source: decode_opt_value(row.source_json.as_deref(), "source_json")?,
        session_mode: decode_opt_text(row.session_mode_json.as_deref(), "session_mode_json")?,
        provider_switch: decode_opt_value(
            row.provider_switch_json.as_deref(),
            "provider_switch_json",
        )?,
        unarchive: decode_bool(row.unarchive, "unarchive")?,
        clear_pending_permissions: decode_bool(
            row.clear_pending_permissions,
            "clear_pending_permissions",
        )?,
        urgency: row
            .urgency
            .as_deref()
            .map(QueuedMessageUrgency::from_str)
            .transpose()?,
        held: decode_bool(row.held, "held")?,
        state: QueuedMessageState::from_str(&row.state)?,
        dispatch_attempted_at: row.dispatch_attempted_at.clone(),
        fingerprint: decode_opt_text(row.fingerprint_json.as_deref(), "fingerprint_json")?,
    })
}

fn read_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<RowParts> {
    Ok(RowParts {
        recipient_id: row.get(0)?,
        id_json: row.get(1)?,
        seq: row.get(2)?,
        enqueued_at: row.get(3)?,
        text_json: row.get(4)?,
        attachments_json: row.get(5)?,
        source_json: row.get(6)?,
        session_mode_json: row.get(7)?,
        provider_switch_json: row.get(8)?,
        unarchive: row.get(9)?,
        clear_pending_permissions: row.get(10)?,
        urgency: row.get(11)?,
        held: row.get(12)?,
        state: row.get(13)?,
        dispatch_attempted_at: row.get(14)?,
        fingerprint_json: row.get(15)?,
    })
}

fn query_items(
    conn: &Connection,
    where_clause: &str,
    params: &[&dyn rusqlite::ToSql],
) -> Result<Vec<PersistedQueuedMessage>, QueueStoreError> {
    let sql = format!(
        "SELECT {ITEM_COLUMNS} FROM agent_message_queue_items {where_clause} ORDER BY seq ASC"
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(params, read_row)?;
    let mut out = Vec::new();
    for row in rows {
        out.push(row_to_message(&row?)?);
    }
    Ok(out)
}

fn sort_by_seq(items: &mut [PersistedQueuedMessage]) {
    items.sort_by_key(|item| item.seq);
}

/// Rust `AgentMessageQueueStore` over a rusqlite connection.
///
/// One instance owns one connection; all mutations are single transactions,
/// matching TS `DaemonDatabase.write` atomicity. `open` applies the same
/// pragmas as `openDaemonDatabase` that matter for this store (WAL,
/// foreign_keys, busy_timeout) and the `agent_message_queues` migration.
pub struct SqliteAgentMessageQueueStore {
    /// Writer connection (loop 59 M5); reads use
    /// `read_conn` when present so WAL readers never queue
    /// behind a writer.
    conn: std::sync::Mutex<Connection>,
    read_conn: Option<std::sync::Mutex<Connection>>,
}

impl SqliteAgentMessageQueueStore {
    /// Open (creating if needed) the database at `path` and ensure the
    /// queue schema exists. Mirrors `openDaemonDatabase` for the
    /// `agent_message_queues` module: checks `schema_versions`
    /// `min_reader_version` before mutating, applies v1 when absent.
    pub fn open(path: &Path) -> Result<Self, QueueStoreError> {
        let conn = Connection::open(path).map_err(QueueStoreError::from)?;
        Self::setup(&conn)?;
        let read_conn = crate::open_read_connection(path).map_err(QueueStoreError::from)?;
        Ok(Self {
            conn: std::sync::Mutex::new(conn),
            read_conn: Some(std::sync::Mutex::new(read_conn)),
        })
    }

    /// In-memory store for tests (same schema setup).
    pub fn open_in_memory() -> Result<Self, QueueStoreError> {
        let conn = Connection::open_in_memory().map_err(QueueStoreError::from)?;
        Self::setup(&conn)?;
        Ok(Self {
            conn: std::sync::Mutex::new(conn),
            read_conn: None,
        })
    }

    /// Open an existing database read-only (see
    /// `SqliteTimelineBackend::open_read_only`): no creation, no
    /// migration, writes refused by SQLite itself.
    pub fn open_read_only(path: &Path) -> Result<Self, QueueStoreError> {
        let conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(QueueStoreError::from)?;
        conn.busy_timeout(std::time::Duration::from_millis(5000))
            .map_err(QueueStoreError::from)?;
        conn.pragma_update(None, "query_only", "ON")
            .map_err(QueueStoreError::from)?;
        let min_reader: Option<i64> = conn
            .query_row(
                "SELECT min_reader_version FROM schema_versions WHERE module = ?1",
                params!["agent_message_queues"],
                |row| row.get(0),
            )
            .optional()
            .map_err(QueueStoreError::from)?;
        if min_reader.is_some_and(|v| v > 1) {
            return Err(QueueStoreError::Message(format!(
                "agent_message_queues schema min_reader_version {} is newer than supported (1)",
                min_reader.unwrap()
            )));
        }
        let read_conn = crate::open_read_connection(path).map_err(QueueStoreError::from)?;
        Ok(Self {
            conn: std::sync::Mutex::new(conn),
            read_conn: Some(std::sync::Mutex::new(read_conn)),
        })
    }

    /// Wrap an existing connection (e.g. one opened by a future Rust
    /// `DaemonDatabase` owner that already ran pragmas/migrations).
    pub fn from_connection(conn: Connection) -> Self {
        Self {
            conn: std::sync::Mutex::new(conn),
            read_conn: None,
        }
    }

    pub fn connection(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.writer()
    }

    fn writer(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.conn.lock().expect("store writer lock poisoned")
    }

    fn reader(&self) -> std::sync::MutexGuard<'_, Connection> {
        match &self.read_conn {
            Some(read) => read.lock().expect("store read lock poisoned"),
            None => self.writer(),
        }
    }

    fn setup(conn: &Connection) -> Result<(), QueueStoreError> {
        crate::apply_writer_pragmas(conn)?;
        // Check -> DDL -> stamp in one IMMEDIATE transaction (see
        // timeline setup): crash-safe and first-open race-safe.
        let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS schema_versions (
               module TEXT PRIMARY KEY, version INTEGER NOT NULL, min_reader_version INTEGER NOT NULL
             )",
        )?;
        let stored: Option<(i64, i64)> = tx
            .query_row(
                "SELECT version, min_reader_version FROM schema_versions WHERE module = ?1",
                params!["agent_message_queues"],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let (version, min_reader) = stored.unwrap_or((0, 0));
        if min_reader > 1 {
            return Err(QueueStoreError::Message(format!(
                "agent_message_queues schema min_reader_version {min_reader} is newer than supported (1)"
            )));
        }
        if version < 1 {
            tx.execute_batch(SCHEMA_V1)?;
            tx.execute(
                "INSERT INTO schema_versions (module, version, min_reader_version) VALUES (?1, 1, 1) \
                 ON CONFLICT (module) DO UPDATE SET version = excluded.version, \
                 min_reader_version = excluded.min_reader_version",
                params!["agent_message_queues"],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Every queued message, ordered by recipient then
    /// `seq`.
    ///
    /// Deprecated: unbounded all-recipients materialization
    /// with no production caller. Stream via
    /// [`Self::list_recipients`] +
    /// [`Self::list_by_recipient`] (one recipient at a
    /// time) instead. Removal (or a cfg gate) is an owner
    /// decision; the helper stays available, warning only.
    #[deprecated(
        note = "unbounded all-queues load with no production caller; stream list_recipients + list_by_recipient instead"
    )]
    pub fn list_all(&self) -> Result<Vec<PersistedQueuedMessage>, QueueStoreError> {
        let conn = self.reader();
        let mut stmt = conn.prepare(&format!(
            "SELECT {ITEM_COLUMNS} FROM agent_message_queue_items ORDER BY recipient_id ASC, seq ASC"
        ))?;
        let rows = stmt.query_map([], read_row)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row_to_message(&row?)?);
        }
        Ok(out)
    }

    /// Every recipient with persisted rows, light columns only
    /// (see [`QueueRecipientSummary`]), ordered by recipient.
    /// Startup restore enumerates this in keyset batches
    /// ([`Self::list_recipients_batch`]), then loads and
    /// processes one recipient at a time, so peak restore
    /// memory is one batch of summaries plus the largest
    /// single queue — which stays in memory anyway — instead
    /// of every queue at once. Recipients whose counter row
    /// exists but holds no items are omitted: there is
    /// nothing to restore or clear. This collecting form
    /// stays for tests/diagnostics; production restore pages.
    pub fn list_recipients(&self) -> Result<Vec<QueueRecipientSummary>, QueueStoreError> {
        let mut out = Vec::new();
        let mut after: Option<String> = None;
        loop {
            let batch = self.list_recipients_batch(after.as_deref(), 1000)?;
            let full = batch.len() == 1000;
            after = batch.last().map(|summary| summary.recipient_id.clone());
            out.extend(batch);
            if !full {
                return Ok(out);
            }
        }
    }

    /// One keyset batch of [`Self::list_recipients`]:
    /// recipients with persisted rows whose id sorts after
    /// `after` (`None` starts at the first), at most `limit`
    /// of them, ordered by recipient. The batch ids are
    /// selected in a subquery first (the items primary key
    /// leads with `recipient_id`, so the keyset walk is an
    /// index range, not a scan of every queue), and the
    /// light summary aggregates join only those recipients —
    /// a hostile store with millions of recipients pages in
    /// bounded batches instead of materializing every
    /// summary before restore processes the first queue.
    /// A short batch (fewer than `limit`) is the last one;
    /// `limit == 0` is an empty batch.
    pub fn list_recipients_batch(
        &self,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<QueueRecipientSummary>, QueueStoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let conn = self.reader();
        let mut stmt = conn.prepare(
            "WITH batch AS ( \
               SELECT recipient_id FROM agent_message_queue_items \
               WHERE (?1 IS NULL OR recipient_id > ?1) \
               GROUP BY recipient_id \
               ORDER BY recipient_id ASC \
               LIMIT ?2) \
             SELECT items.recipient_id, COUNT(*), \
                    COALESCE(SUM( \
                      length(CAST(items.id_json AS BLOB)) \
                      + length(CAST(items.enqueued_at AS BLOB)) \
                      + length(CAST(items.text_json AS BLOB)) \
                      + length(CAST(items.attachments_json AS BLOB)) \
                      + COALESCE(length(CAST(items.source_json AS BLOB)), 0) \
                      + COALESCE(length(CAST(items.session_mode_json AS BLOB)), 0) \
                      + COALESCE(length(CAST(items.provider_switch_json AS BLOB)), 0) \
                      + length(CAST(items.state AS BLOB)) \
                      + COALESCE(length(CAST(items.urgency AS BLOB)), 0) \
                      + COALESCE(length(CAST(items.dispatch_attempted_at AS BLOB)), 0) \
                      + COALESCE(length(CAST(items.fingerprint_json AS BLOB)), 0)), 0), \
                    CASE WHEN typeof(MAX(items.seq)) = 'integer' \
                         THEN MAX(items.seq) END, \
                    CASE WHEN typeof(recipients.next_seq) = 'integer' \
                         THEN recipients.next_seq END \
             FROM batch \
             JOIN agent_message_queue_items items \
               ON items.recipient_id = batch.recipient_id \
             LEFT JOIN agent_message_queue_recipients recipients \
               ON recipients.recipient_id = items.recipient_id \
             GROUP BY items.recipient_id \
             ORDER BY items.recipient_id ASC",
        )?;
        let rows = stmt.query_map(params![after, limit], |row| {
            Ok(QueueRecipientSummary {
                recipient_id: row.get(0)?,
                row_count: row.get(1)?,
                stored_bytes: row.get(2)?,
                max_seq: row.get(3)?,
                next_seq: row.get(4)?,
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    pub fn list_by_recipient(
        &self,
        recipient_id: &str,
    ) -> Result<Vec<PersistedQueuedMessage>, QueueStoreError> {
        let conn = self.reader();
        assert_valid_recipient_id(recipient_id).map_err(QueueStoreError::InvalidRecipient)?;
        query_items(&conn, "WHERE recipient_id = ?1", &[&recipient_id])
    }

    pub fn enqueue(&self, input: EnqueueStoreInput) -> Result<EnqueueStoreResult, QueueStoreError> {
        assert_valid_recipient_id(&input.recipient_id)
            .map_err(QueueStoreError::InvalidRecipient)?;
        if input.id.is_empty() {
            return Err(QueueStoreError::Message(
                "Queued message id must be non-empty".into(),
            ));
        }
        if input.enqueued_at.is_empty() {
            return Err(QueueStoreError::Message(
                "Queued message enqueuedAt must be non-empty".into(),
            ));
        }

        let conn = self.writer();
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        let result = self.enqueue_in_tx(&tx, &input)?;
        tx.commit()?;
        Ok(result)
    }

    fn enqueue_in_tx(
        &self,
        tx: &rusqlite::Transaction<'_>,
        input: &EnqueueStoreInput,
    ) -> Result<EnqueueStoreResult, QueueStoreError> {
        let existing: Option<RowParts> = tx
            .query_row(
                &format!(
                    "SELECT {ITEM_COLUMNS} FROM agent_message_queue_items WHERE recipient_id = ?1 AND id_json = ?2"
                ),
                params![input.recipient_id, encode_text(&input.id)],
                read_row,
            )
            .optional()?;
        if let Some(existing) = existing {
            let record = row_to_message(&existing)?;
            if record.fingerprint != input.fingerprint {
                return Ok(EnqueueStoreResult::Conflict);
            }
            return Ok(EnqueueStoreResult::Duplicate(record));
        }

        let count: i64 = tx.query_row(
            "SELECT COUNT(*) FROM agent_message_queue_items WHERE recipient_id = ?1",
            params![input.recipient_id],
            |row| row.get(0),
        )?;
        if count >= MAX_AGENT_QUEUE_DEPTH {
            return Ok(EnqueueStoreResult::Full {
                limit: MAX_AGENT_QUEUE_DEPTH,
            });
        }

        let (seq, next_seq) =
            allocate_sequence(tx, &input.recipient_id, input.insert_before_id.as_deref())?;

        tx.execute(
            "INSERT INTO agent_message_queue_recipients (recipient_id, next_seq) VALUES (?1, ?2) \
             ON CONFLICT (recipient_id) DO UPDATE SET next_seq = excluded.next_seq",
            params![input.recipient_id, next_seq],
        )?;

        let record = PersistedQueuedMessage {
            id: input.id.clone(),
            recipient_id: input.recipient_id.clone(),
            seq,
            enqueued_at: input.enqueued_at.clone(),
            text: input.text.to_string(),
            attachments: input.attachments.clone(),
            source: input.source.clone(),
            session_mode: input.session_mode.clone(),
            provider_switch: input.provider_switch.clone(),
            unarchive: input.unarchive,
            clear_pending_permissions: input.clear_pending_permissions,
            urgency: input.urgency,
            held: input.held,
            state: QueuedMessageState::Queued,
            dispatch_attempted_at: None,
            fingerprint: input.fingerprint.clone(),
        };
        insert_row(tx, &record)?;
        Ok(EnqueueStoreResult::Inserted(record))
    }

    pub fn mark_dispatching(
        &self,
        recipient_id: &str,
        ids: &[String],
        attempted_at: &str,
    ) -> Result<Vec<PersistedQueuedMessage>, QueueStoreError> {
        assert_valid_recipient_id(recipient_id).map_err(QueueStoreError::InvalidRecipient)?;
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let conn = self.writer();
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        let has_items: bool = tx
            .query_row(
                "SELECT 1 FROM agent_message_queue_items WHERE recipient_id = ?1 LIMIT 1",
                params![recipient_id],
                |_| Ok(true),
            )
            .optional()?
            .unwrap_or(false);
        if !has_items {
            tx.commit()?;
            return Ok(Vec::new());
        }
        if attempted_at.is_empty() {
            return Err(QueueStoreError::Message(
                "attemptedAt must be non-empty".into(),
            ));
        }
        let mut transitioned = Vec::new();
        let mut seen: Vec<&String> = Vec::new();
        for id in ids {
            if seen.contains(&id) {
                continue;
            }
            seen.push(id);
            let updated: Option<RowParts> = tx
                .query_row(
                    &format!(
                        "UPDATE agent_message_queue_items SET state = 'dispatching', dispatch_attempted_at = ?1 \
                         WHERE recipient_id = ?2 AND id_json = ?3 AND state = 'queued' RETURNING {ITEM_COLUMNS}"
                    ),
                    params![attempted_at, recipient_id, encode_text(id)],
                    read_row,
                )
                .optional()?;
            if let Some(updated) = updated {
                transitioned.push(row_to_message(&updated)?);
            }
        }
        sort_by_seq(&mut transitioned);
        tx.commit()?;
        Ok(transitioned)
    }

    pub fn revert_dispatching(
        &self,
        recipient_id: &str,
        ids: &[String],
    ) -> Result<(), QueueStoreError> {
        assert_valid_recipient_id(recipient_id).map_err(QueueStoreError::InvalidRecipient)?;
        if ids.is_empty() {
            return Ok(());
        }
        let conn = self.writer();
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        let mut seen: Vec<&String> = Vec::new();
        for id in ids {
            if seen.contains(&id) {
                continue;
            }
            seen.push(id);
            tx.execute(
                "UPDATE agent_message_queue_items SET state = 'queued', dispatch_attempted_at = NULL \
                 WHERE recipient_id = ?1 AND id_json = ?2 AND state = 'dispatching'",
                params![recipient_id, encode_text(id)],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn mark_held(
        &self,
        recipient_id: &str,
    ) -> Result<Vec<PersistedQueuedMessage>, QueueStoreError> {
        assert_valid_recipient_id(recipient_id).map_err(QueueStoreError::InvalidRecipient)?;
        let conn = self.writer();
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE agent_message_queue_items SET held = 1, urgency = NULL \
             WHERE recipient_id = ?1 AND (held = 0 OR urgency IS NOT NULL)",
            params![recipient_id],
        )?;
        let items = query_items_tx(&tx, recipient_id)?;
        tx.commit()?;
        Ok(items)
    }

    pub fn clear_held(&self, recipient_id: &str) -> Result<(), QueueStoreError> {
        assert_valid_recipient_id(recipient_id).map_err(QueueStoreError::InvalidRecipient)?;
        self.writer().execute(
            "UPDATE agent_message_queue_items SET held = 0 WHERE recipient_id = ?1 AND held = 1",
            params![recipient_id],
        )?;
        Ok(())
    }

    pub fn clear_urgency(&self, recipient_id: &str, ids: &[String]) -> Result<(), QueueStoreError> {
        assert_valid_recipient_id(recipient_id).map_err(QueueStoreError::InvalidRecipient)?;
        if ids.is_empty() {
            return Ok(());
        }
        let conn = self.writer();
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        let mut seen: Vec<&String> = Vec::new();
        for id in ids {
            if seen.contains(&id) {
                continue;
            }
            seen.push(id);
            tx.execute(
                "UPDATE agent_message_queue_items SET urgency = NULL \
                 WHERE recipient_id = ?1 AND id_json = ?2 AND urgency IS NOT NULL",
                params![recipient_id, encode_text(id)],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn promote(
        &self,
        recipient_id: &str,
        target_id: &str,
        urgency: QueuedMessageUrgency,
    ) -> Result<PromoteStoreResult, QueueStoreError> {
        assert_valid_recipient_id(recipient_id).map_err(QueueStoreError::InvalidRecipient)?;
        let conn = self.writer();
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        let target: Option<(i64, String)> = tx
            .query_row(
                "SELECT seq, state FROM agent_message_queue_items WHERE recipient_id = ?1 AND id_json = ?2",
                params![recipient_id, encode_text(target_id)],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let Some((target_seq, target_state)) = target else {
            tx.commit()?;
            return Ok(PromoteStoreResult::NotFound);
        };
        let target_state = QueuedMessageState::from_str(&target_state)?;
        if target_state == QueuedMessageState::Dispatching {
            tx.commit()?;
            return Ok(PromoteStoreResult::AlreadyDispatching);
        }
        tx.execute(
            "UPDATE agent_message_queue_items SET held = 0, urgency = ?1 \
             WHERE recipient_id = ?2 AND seq <= ?3 AND state = 'queued'",
            params![urgency.as_str(), recipient_id, target_seq],
        )?;
        let items = query_items_tx(&tx, recipient_id)?;
        let promoted: Vec<PersistedQueuedMessage> = items
            .iter()
            .filter(|item| item.seq <= target_seq && item.state == QueuedMessageState::Queued)
            .cloned()
            .collect();
        tx.commit()?;
        Ok(PromoteStoreResult::Promoted { promoted, items })
    }

    pub fn withdraw(
        &self,
        recipient_id: &str,
        id: &str,
    ) -> Result<WithdrawStoreResult, QueueStoreError> {
        assert_valid_recipient_id(recipient_id).map_err(QueueStoreError::InvalidRecipient)?;
        let conn = self.writer();
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        let candidate: Option<RowParts> = tx
            .query_row(
                &format!(
                    "SELECT {ITEM_COLUMNS} FROM agent_message_queue_items WHERE recipient_id = ?1 AND id_json = ?2"
                ),
                params![recipient_id, encode_text(id)],
                read_row,
            )
            .optional()?;
        let Some(candidate) = candidate else {
            tx.commit()?;
            return Ok(WithdrawStoreResult::NotFound);
        };
        let item = row_to_message(&candidate)?;
        if item.state == QueuedMessageState::Dispatching {
            tx.commit()?;
            return Ok(WithdrawStoreResult::AlreadyDispatching);
        }
        tx.execute(
            "DELETE FROM agent_message_queue_items WHERE recipient_id = ?1 AND id_json = ?2",
            params![recipient_id, encode_text(id)],
        )?;
        tx.commit()?;
        Ok(WithdrawStoreResult::Withdrawn(item))
    }

    pub fn remove(&self, recipient_id: &str, ids: &[String]) -> Result<(), QueueStoreError> {
        assert_valid_recipient_id(recipient_id).map_err(QueueStoreError::InvalidRecipient)?;
        if ids.is_empty() {
            return Ok(());
        }
        let conn = self.writer();
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        let mut seen: Vec<&String> = Vec::new();
        for id in ids {
            if seen.contains(&id) {
                continue;
            }
            seen.push(id);
            tx.execute(
                "DELETE FROM agent_message_queue_items WHERE recipient_id = ?1 AND id_json = ?2",
                params![recipient_id, encode_text(id)],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Replace one recipient's rows with `inputs` in a single
    /// transaction, diffing against the stored rows: retained
    /// rows keep their `seq`, `enqueued_at`, and the columns the
    /// core mirror does not own (`attachments`, `session_mode`,
    /// `unarchive`, `clear_pending_permissions`), unchanged rows
    /// are not rewritten at all, and only removed/changed/new
    /// rows are deleted/updated/inserted. A crash or a
    /// Conflict/Full input leaves the old queue intact.
    /// `Ok(None)` means the replace committed.
    pub fn replace_recipient(
        &self,
        recipient_id: &str,
        inputs: &[EnqueueStoreInput],
    ) -> Result<Option<EnqueueStoreResult>, QueueStoreError> {
        assert_valid_recipient_id(recipient_id).map_err(QueueStoreError::InvalidRecipient)?;
        for input in inputs {
            if input.id.is_empty() || input.enqueued_at.is_empty() {
                return Err(QueueStoreError::Message(
                    "Queued message id and enqueuedAt must be non-empty".into(),
                ));
            }
        }
        let conn = self.writer();
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        let outcome = self.replace_recipient_in_tx(&tx, recipient_id, inputs)?;
        if outcome.is_none() {
            tx.commit()?;
        } // else drop tx: rollback, old queue intact
        Ok(outcome)
    }

    /// [`Self::replace_recipient`] inside a caller-owned
    /// transaction, so the queue replace can commit atomically
    /// with another table's write on the same connection (the
    /// prompt-receipt claim — see
    /// `SqliteStore::claim_receipt_and_replace_queue`).
    /// `Ok(Some(..))` is Conflict/Full: the caller must roll back.
    ///
    /// Diff-sync, not delete-all + re-enqueue: the old shape
    /// churned every `seq`, reset every `enqueued_at`, destroyed
    /// columns the core mirror does not own, and rewrote the
    /// whole queue (up to the 32 MiB admission cap) on every
    /// mutation. Here retained rows are compared on light
    /// columns only — fingerprint (which covers every core-owned
    /// field, see `queue_fingerprint` in agents-core), held,
    /// urgency, state — plus JSON-validity flags, so a corrupt
    /// column reads as "changed" and is reset from the input
    /// (healed) instead of freezing the sync or dispatching
    /// wrong. Desired rows always land `state='queued'` with
    /// `dispatch_attempted_at=NULL`: the in-memory queue is the
    /// authority and a dispatching row it still lists is queued
    /// work again.
    pub(crate) fn replace_recipient_in_tx(
        &self,
        tx: &rusqlite::Transaction<'_>,
        recipient_id: &str,
        inputs: &[EnqueueStoreInput],
    ) -> Result<Option<EnqueueStoreResult>, QueueStoreError> {
        // Validate before any write: an input addressed to a
        // different recipient must never land in (or clear) this
        // recipient's queue.
        for input in inputs {
            if input.recipient_id != recipient_id {
                return Err(QueueStoreError::Message(format!(
                    "queue replace for recipient {recipient_id} carries input for recipient {}",
                    input.recipient_id
                )));
            }
            if input.id.is_empty() || input.enqueued_at.is_empty() {
                return Err(QueueStoreError::Message(
                    "Queued message id and enqueuedAt must be non-empty".into(),
                ));
            }
        }
        // Dedupe desired ids: an identical-fingerprint repeat is
        // an idempotent retry (first occurrence wins, position
        // included); a differing fingerprint under one id is a
        // Conflict and the caller rolls back.
        let mut desired: Vec<&EnqueueStoreInput> = Vec::with_capacity(inputs.len());
        let mut desired_pos: std::collections::HashMap<&str, usize> =
            std::collections::HashMap::with_capacity(inputs.len());
        for input in inputs {
            match desired_pos.get(input.id.as_str()) {
                Some(&pos) => {
                    if desired[pos].fingerprint != input.fingerprint {
                        return Ok(Some(EnqueueStoreResult::Conflict));
                    }
                }
                None => {
                    desired_pos.insert(input.id.as_str(), desired.len());
                    desired.push(input);
                }
            }
        }

        // Existing rows, light columns only: never read the
        // (potentially 32 MiB) text/attachments payloads to
        // decide nothing changed. Validity flags use CASE so
        // `json_type` never runs on malformed JSON (it raises).
        struct LightRow {
            id_json: String,
            seq: i64,
            held: i64,
            urgency: Option<String>,
            state: String,
            attempted: bool,
            fingerprint_json: Option<String>,
            fingerprint_ok: bool,
            text_ok: bool,
            source_ok: bool,
            provider_switch_ok: bool,
            attachments_ok: bool,
            session_mode_ok: bool,
            unarchive: i64,
            clear_pending_permissions: i64,
        }
        fn json_string_ok(column: &str) -> String {
            format!(
                "CASE WHEN typeof({column}) <> 'text' THEN 0 \
                 WHEN json_valid({column}) = 0 THEN 0 \
                 WHEN json_type({column}) = 'text' THEN 1 ELSE 0 END"
            )
        }
        fn json_value_ok(column: &str) -> String {
            format!(
                "CASE WHEN typeof({column}) <> 'text' THEN 0 \
                 WHEN json_valid({column}) = 1 THEN 1 ELSE 0 END"
            )
        }
        fn opt_json_string_ok(column: &str) -> String {
            format!(
                "CASE WHEN {column} IS NULL THEN 1 ELSE {} END",
                json_string_ok(column)
            )
        }
        fn opt_json_value_ok(column: &str) -> String {
            format!(
                "CASE WHEN {column} IS NULL THEN 1 ELSE {} END",
                json_value_ok(column)
            )
        }
        let light_sql = format!(
            "SELECT id_json, seq, \
                    CASE WHEN typeof(held) = 'integer' THEN held ELSE -1 END, \
                    CASE WHEN urgency IS NULL THEN NULL \
                         WHEN typeof(urgency) = 'text' THEN urgency ELSE char(0) END, \
                    CASE WHEN typeof(state) = 'text' THEN state ELSE char(0) END, \
                    dispatch_attempted_at IS NOT NULL, \
                    CASE WHEN typeof(fingerprint_json) = 'text' THEN fingerprint_json END, \
                    {}, {}, {}, {}, {}, {}, \
                    CASE WHEN typeof(unarchive) = 'integer' THEN unarchive ELSE -1 END, \
                    CASE WHEN typeof(clear_pending_permissions) = 'integer' \
                         THEN clear_pending_permissions ELSE -1 END \
             FROM agent_message_queue_items WHERE recipient_id = ?1 ORDER BY seq ASC",
            opt_json_string_ok("fingerprint_json"),
            json_string_ok("text_json"),
            opt_json_value_ok("source_json"),
            opt_json_value_ok("provider_switch_json"),
            json_value_ok("attachments_json"),
            opt_json_string_ok("session_mode_json"),
        );
        let existing: Vec<LightRow> = {
            let mut stmt = tx.prepare(&light_sql)?;
            let rows = stmt.query_map(params![recipient_id], |row| {
                Ok(LightRow {
                    id_json: row.get(0)?,
                    seq: row.get(1)?,
                    held: row.get(2)?,
                    urgency: row.get(3)?,
                    state: row.get(4)?,
                    attempted: row.get(5)?,
                    fingerprint_json: row.get(6)?,
                    fingerprint_ok: row.get::<_, i64>(7)? == 1,
                    text_ok: row.get::<_, i64>(8)? == 1,
                    source_ok: row.get::<_, i64>(9)? == 1,
                    provider_switch_ok: row.get::<_, i64>(10)? == 1,
                    attachments_ok: row.get::<_, i64>(11)? == 1,
                    session_mode_ok: row.get::<_, i64>(12)? == 1,
                    unarchive: row.get(13)?,
                    clear_pending_permissions: row.get(14)?,
                })
            })?;
            let mut collected = Vec::new();
            for row in rows {
                collected.push(row?);
            }
            collected
        };

        // Capacity: refuse only growth past the cap. A queue
        // already over it (restored/grandfathered) may sync at
        // the same size or shrink; it may not grow.
        if desired.len() as i64 > MAX_AGENT_QUEUE_DEPTH && desired.len() > existing.len() {
            return Ok(Some(EnqueueStoreResult::Full {
                limit: MAX_AGENT_QUEUE_DEPTH,
            }));
        }

        let existing_by_id: std::collections::HashMap<&str, &LightRow> = existing
            .iter()
            .map(|row| (row.id_json.as_str(), row))
            .collect();
        let desired_id_json: Vec<String> =
            desired.iter().map(|input| encode_text(&input.id)).collect();
        let desired_set: std::collections::HashSet<&str> =
            desired_id_json.iter().map(String::as_str).collect();
        let retained: Vec<Option<&LightRow>> = desired_id_json
            .iter()
            .map(|id_json| existing_by_id.get(id_json.as_str()).copied())
            .collect();

        // Delete removed rows (including corrupt-id rows, which
        // can never match a desired id). Chunked IN lists stay
        // under SQLite's bound-parameter limit at any depth.
        let removed: Vec<&str> = existing
            .iter()
            .map(|row| row.id_json.as_str())
            .filter(|id_json| !desired_set.contains(id_json))
            .collect();
        for chunk in removed.chunks(500) {
            let placeholders = (0..chunk.len())
                .map(|i| format!("?{}", i + 2))
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!(
                "DELETE FROM agent_message_queue_items \
                 WHERE recipient_id = ?1 AND id_json IN ({placeholders})"
            );
            let mut values: Vec<&dyn rusqlite::ToSql> = vec![&recipient_id];
            for id_json in chunk {
                values.push(id_json);
            }
            tx.execute(&sql, values.as_slice())?;
        }

        let exhausted = || {
            QueueStoreError::Message(
                "queue sequence exhausted (stored counter out of range); refusing to wrap"
                    .to_string(),
            )
        };
        let stored_next_seq: Option<i64> = tx
            .query_row(
                "SELECT next_seq FROM agent_message_queue_recipients WHERE recipient_id = ?1",
                params![recipient_id],
                |row| row.get(0),
            )
            .optional()?;
        let retained_max_seq = retained.iter().flatten().map(|row| row.seq).max();
        // The counter must stay ahead of every retained seq or an
        // append would reuse one. Heal a missing/lagging counter
        // up to retained_max + 1 (monotonic, never a reuse);
        // a counter ahead of the rows is left alone.
        if let Some(max_seq) = retained_max_seq {
            let floor = max_seq.checked_add(1).ok_or_else(exhausted)?;
            if stored_next_seq.is_none_or(|next| next < floor) {
                tx.execute(
                    "INSERT INTO agent_message_queue_recipients (recipient_id, next_seq) \
                     VALUES (?1, ?2) ON CONFLICT (recipient_id) DO UPDATE \
                     SET next_seq = MAX(next_seq, excluded.next_seq)",
                    params![recipient_id, floor],
                )?;
            }
        }

        // Retained reorder: if retained seqs are not already
        // strictly increasing in desired order, renumber them
        // above every seq/counter in play so the new order is
        // exact and no UNIQUE step collides. In-order retained
        // rows keep their seq untouched.
        let retained_seqs: Vec<i64> = retained.iter().flatten().map(|row| row.seq).collect();
        if retained_seqs.windows(2).any(|pair| pair[0] >= pair[1]) {
            let base = stored_next_seq
                .unwrap_or(1)
                .max(retained_max_seq.unwrap_or(0));
            let mut seq = base;
            for (input, row) in desired.iter().zip(&retained) {
                if row.is_some() {
                    seq = seq.checked_add(1).ok_or_else(exhausted)?;
                    tx.execute(
                        "UPDATE agent_message_queue_items SET seq = ?1 \
                         WHERE recipient_id = ?2 AND id_json = ?3",
                        params![seq, recipient_id, encode_text(&input.id)],
                    )?;
                }
            }
            let next_seq = seq.checked_add(1).ok_or_else(exhausted)?;
            tx.execute(
                "INSERT INTO agent_message_queue_recipients (recipient_id, next_seq) \
                 VALUES (?1, ?2) ON CONFLICT (recipient_id) DO UPDATE \
                 SET next_seq = MAX(next_seq, excluded.next_seq)",
                params![recipient_id, next_seq],
            )?;
        }

        // Update changed retained rows: core-owned columns only,
        // preserving seq/enqueued_at and valid unowned columns.
        // Corrupt unowned columns reset from the input. A
        // held-only difference batches into one UPDATE per
        // target value (the Stop/reopen sync shape).
        let mut held_flips: [Vec<&str>; 2] = [Vec::new(), Vec::new()];
        for (index, (input, row)) in desired.iter().zip(&retained).enumerate() {
            let Some(row) = row else { continue };
            let existing_fingerprint = if row.fingerprint_ok {
                row.fingerprint_json
                    .as_deref()
                    .and_then(|json| serde_json::from_str::<String>(json).ok())
            } else {
                None
            };
            // No input fingerprint means the caller gave the
            // diff nothing to compare: treat as changed rather
            // than silently keeping stale core columns.
            let core_changed = input.fingerprint.is_none()
                || !row.fingerprint_ok
                || existing_fingerprint != input.fingerprint
                || row.urgency.as_deref() != input.urgency.map(|u| u.as_str())
                || row.state != QueuedMessageState::Queued.as_str()
                || row.attempted
                || !row.text_ok
                || !row.source_ok
                || !row.provider_switch_ok;
            let reset_attachments = !row.attachments_ok;
            let reset_session_mode = !row.session_mode_ok;
            let reset_unarchive = !matches!(row.unarchive, 0 | 1);
            let reset_clear = !matches!(row.clear_pending_permissions, 0 | 1);
            if !core_changed
                && !reset_attachments
                && !reset_session_mode
                && !reset_unarchive
                && !reset_clear
            {
                if row.held != i64::from(input.held) {
                    held_flips[usize::from(input.held)].push(&desired_id_json[index]);
                }
                continue;
            }
            tx.execute(
                "UPDATE agent_message_queue_items SET \
                   text_json = ?1, source_json = ?2, provider_switch_json = ?3, \
                   urgency = ?4, held = ?5, state = 'queued', \
                   dispatch_attempted_at = NULL, fingerprint_json = ?6, \
                   attachments_json = CASE WHEN ?7 = 1 THEN ?8 ELSE attachments_json END, \
                   session_mode_json = CASE WHEN ?9 = 1 THEN ?10 ELSE session_mode_json END, \
                   unarchive = CASE WHEN ?11 = 1 THEN ?12 ELSE unarchive END, \
                   clear_pending_permissions = \
                     CASE WHEN ?13 = 1 THEN ?14 ELSE clear_pending_permissions END \
                 WHERE recipient_id = ?15 AND id_json = ?16",
                params![
                    encode_text(&input.text),
                    input
                        .source
                        .as_ref()
                        .map(|v| serde_json::to_string(v).unwrap_or_else(|_| "null".into())),
                    input
                        .provider_switch
                        .as_ref()
                        .map(|v| serde_json::to_string(v).unwrap_or_else(|_| "null".into())),
                    input.urgency.map(|u| u.as_str()),
                    i64::from(input.held),
                    input.fingerprint.as_deref().map(encode_text),
                    i64::from(reset_attachments),
                    serde_json::to_string(&input.attachments).unwrap_or_else(|_| "null".into()),
                    i64::from(reset_session_mode),
                    input.session_mode.as_deref().map(encode_text),
                    i64::from(reset_unarchive),
                    i64::from(input.unarchive),
                    i64::from(reset_clear),
                    i64::from(input.clear_pending_permissions),
                    recipient_id,
                    desired_id_json[index],
                ],
            )?;
        }
        for (held, id_jsons) in held_flips.iter().enumerate() {
            for chunk in id_jsons.chunks(500) {
                let placeholders = (0..chunk.len())
                    .map(|i| format!("?{}", i + 3))
                    .collect::<Vec<_>>()
                    .join(", ");
                let sql = format!(
                    "UPDATE agent_message_queue_items SET held = ?1 \
                     WHERE recipient_id = ?2 AND id_json IN ({placeholders})"
                );
                let held_value = held as i64;
                let mut values: Vec<&dyn rusqlite::ToSql> = vec![&held_value, &recipient_id];
                for id_json in chunk {
                    values.push(id_json);
                }
                tx.execute(&sql, values.as_slice())?;
            }
        }

        // Insert new rows at their desired position: before the
        // next retained row when there is one (allocate_sequence
        // shifts the tail), appended otherwise.
        for (index, input) in desired.iter().enumerate() {
            if retained[index].is_some() {
                continue;
            }
            let insert_before = desired[index + 1..]
                .iter()
                .zip(&retained[index + 1..])
                .find(|(_, row)| row.is_some())
                .map(|(next, _)| next.id.as_str());
            let (seq, next_seq) = allocate_sequence(tx, recipient_id, insert_before)?;
            tx.execute(
                "INSERT INTO agent_message_queue_recipients (recipient_id, next_seq) \
                 VALUES (?1, ?2) ON CONFLICT (recipient_id) DO UPDATE \
                 SET next_seq = MAX(next_seq, excluded.next_seq)",
                params![recipient_id, next_seq],
            )?;
            insert_row(
                tx,
                &PersistedQueuedMessage {
                    id: input.id.clone(),
                    recipient_id: recipient_id.to_string(),
                    seq,
                    enqueued_at: input.enqueued_at.clone(),
                    text: input.text.to_string(),
                    attachments: input.attachments.clone(),
                    source: input.source.clone(),
                    session_mode: input.session_mode.clone(),
                    provider_switch: input.provider_switch.clone(),
                    unarchive: input.unarchive,
                    clear_pending_permissions: input.clear_pending_permissions,
                    urgency: input.urgency,
                    held: input.held,
                    state: QueuedMessageState::Queued,
                    dispatch_attempted_at: None,
                    fingerprint: input.fingerprint.clone(),
                },
            )?;
        }
        Ok(None)
    }

    pub fn clear_recipient(
        &self,
        recipient_id: &str,
    ) -> Result<Vec<PersistedQueuedMessage>, QueueStoreError> {
        assert_valid_recipient_id(recipient_id).map_err(QueueStoreError::InvalidRecipient)?;
        let conn = self.writer();
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        let items = query_items_tx(&tx, recipient_id)?;
        if items.is_empty() {
            tx.commit()?;
            return Ok(Vec::new());
        }
        tx.execute(
            "DELETE FROM agent_message_queue_items WHERE recipient_id = ?1",
            params![recipient_id],
        )?;
        tx.commit()?;
        Ok(items)
    }

    /// Delete a recipient entirely: its item rows and the
    /// recipient counter row. Only for recipients whose agent
    /// is gone (agent delete / restore of unknown recipients) —
    /// live recipients keep their row so `next_seq` stays
    /// monotonic across clear/withdraw.
    pub fn delete_recipient(&self, recipient_id: &str) -> Result<(), QueueStoreError> {
        assert_valid_recipient_id(recipient_id).map_err(QueueStoreError::InvalidRecipient)?;
        let conn = self.writer();
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        // Items first (explicit, FK-off safe), then the
        // counter row; the FK cascade would do the same.
        tx.execute(
            "DELETE FROM agent_message_queue_items WHERE recipient_id = ?1",
            params![recipient_id],
        )?;
        tx.execute(
            "DELETE FROM agent_message_queue_recipients WHERE recipient_id = ?1",
            params![recipient_id],
        )?;
        tx.commit()?;
        Ok(())
    }
}

fn query_items_tx(
    tx: &rusqlite::Transaction<'_>,
    recipient_id: &str,
) -> Result<Vec<PersistedQueuedMessage>, QueueStoreError> {
    let mut stmt = tx.prepare(&format!(
        "SELECT {ITEM_COLUMNS} FROM agent_message_queue_items WHERE recipient_id = ?1 ORDER BY seq ASC"
    ))?;
    let rows = stmt.query_map(params![recipient_id], read_row)?;
    let mut out = Vec::new();
    for row in rows {
        out.push(row_to_message(&row?)?);
    }
    Ok(out)
}

fn allocate_sequence(
    tx: &rusqlite::Transaction<'_>,
    recipient_id: &str,
    insert_before_id: Option<&str>,
) -> Result<(i64, i64), QueueStoreError> {
    let current_next_seq: i64 = tx
        .query_row(
            "SELECT next_seq FROM agent_message_queue_recipients WHERE recipient_id = ?1",
            params![recipient_id],
            |row| row.get(0),
        )
        .optional()?
        .unwrap_or(1);
    // Checked seq allocation: a stored counter at i64::MAX (or a
    // corrupt non-positive one) fails the enqueue closed instead
    // of wrapping into reused/negative seqs.
    let exhausted = || {
        QueueStoreError::Message(
            "queue sequence exhausted (stored counter out of range); refusing to wrap".to_string(),
        )
    };
    if current_next_seq < 1 {
        return Err(exhausted());
    }
    let after_current = current_next_seq.checked_add(1).ok_or_else(exhausted)?;

    let Some(insert_before_id) = insert_before_id else {
        return Ok((current_next_seq, after_current));
    };
    let target_seq: Option<i64> = tx
        .query_row(
            "SELECT seq FROM agent_message_queue_items WHERE recipient_id = ?1 AND id_json = ?2",
            params![recipient_id, encode_text(insert_before_id)],
            |row| row.get(0),
        )
        .optional()?;
    let Some(target_seq) = target_seq else {
        return Ok((current_next_seq, after_current));
    };

    let tail: Vec<(String, i64)> = {
        let mut stmt = tx.prepare(
            "SELECT id_json, seq FROM agent_message_queue_items \
             WHERE recipient_id = ?1 AND seq >= ?2 ORDER BY seq ASC",
        )?;
        let rows = stmt.query_map(params![recipient_id, target_seq], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })?;
        let mut collected = Vec::new();
        for row in rows {
            collected.push(row?);
        }
        collected
    };

    let mut previous_seq = target_seq;
    let mut shifts: Vec<(String, i64)> = Vec::new();
    for (id_json, seq) in &tail {
        let shifted = (*seq).max(previous_seq.checked_add(1).ok_or_else(exhausted)?);
        if shifted != *seq {
            shifts.push((id_json.clone(), shifted));
        }
        previous_seq = shifted;
    }
    // Descending order so UNIQUE (recipient_id, seq) holds at every step.
    for (id_json, next_seq) in shifts.iter().rev() {
        tx.execute(
            "UPDATE agent_message_queue_items SET seq = ?1 WHERE recipient_id = ?2 AND id_json = ?3",
            params![next_seq, recipient_id, id_json],
        )?;
    }
    Ok((
        target_seq,
        after_current.max(previous_seq.checked_add(1).ok_or_else(exhausted)?),
    ))
}

fn insert_row(
    tx: &rusqlite::Transaction<'_>,
    record: &PersistedQueuedMessage,
) -> Result<(), QueueStoreError> {
    tx.execute(
        &format!(
            "INSERT INTO agent_message_queue_items ({ITEM_COLUMNS}) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)"
        ),
        params![
            record.recipient_id,
            encode_text(&record.id),
            record.seq,
            record.enqueued_at,
            encode_text(&record.text),
            serde_json::to_string(&record.attachments).unwrap_or_else(|_| "null".into()),
            record
                .source
                .as_ref()
                .map(|v| serde_json::to_string(v).unwrap_or_else(|_| "null".into())),
            record.session_mode.as_deref().map(encode_text),
            record
                .provider_switch
                .as_ref()
                .map(|v| serde_json::to_string(v).unwrap_or_else(|_| "null".into())),
            i64::from(record.unarchive),
            i64::from(record.clear_pending_permissions),
            record.urgency.map(|u| u.as_str()),
            i64::from(record.held),
            record.state.as_str(),
            record.dispatch_attempted_at.as_deref(),
            record.fingerprint.as_deref().map(encode_text),
        ],
    )?;
    Ok(())
}

#[derive(Debug)]
pub enum QueueStoreError {
    Sqlite(rusqlite::Error),
    InvalidRecipient(String),
    Message(String),
}

impl std::fmt::Display for QueueStoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            QueueStoreError::Sqlite(e) => write!(f, "queue store sqlite error: {e}"),
            QueueStoreError::InvalidRecipient(msg) => write!(f, "{msg}"),
            QueueStoreError::Message(msg) => write!(f, "{msg}"),
        }
    }
}

impl std::error::Error for QueueStoreError {}

impl From<rusqlite::Error> for QueueStoreError {
    fn from(error: rusqlite::Error) -> Self {
        QueueStoreError::Sqlite(error)
    }
}

#[cfg(test)]
mod corrupt_row_tests {
    use super::*;

    fn input(id: &str) -> EnqueueStoreInput {
        EnqueueStoreInput {
            id: id.into(),
            recipient_id: "agent1".into(),
            enqueued_at: "2026-12-17T00:00:00Z".into(),
            text: "hello".into(),
            attachments: Value::Array(vec![]),
            source: None,
            session_mode: None,
            provider_switch: Some(serde_json::json!({"provider": "pi"})),
            unarchive: false,
            clear_pending_permissions: false,
            urgency: None,
            held: false,
            fingerprint: None,
            insert_before_id: None,
        }
    }

    #[test]
    fn corrupt_json_fields_fail_closed_instead_of_dispatching_wrong() {
        for (column, value) in [
            ("provider_switch_json", "{bad"),
            ("attachments_json", "x"),
            ("source_json", "{bad"),
            ("text_json", "not-json-string"),
            ("state", "bogus"),
            ("urgency", "bogus"),
        ] {
            let store = SqliteAgentMessageQueueStore::open_in_memory().unwrap();
            store.enqueue(input("m1")).unwrap();
            // Bypass CHECK constraints the way a foreign/corrupt writer could.
            store
                .connection()
                .execute_batch("PRAGMA ignore_check_constraints = ON;")
                .unwrap();
            store
                .connection()
                .execute(
                    &format!("UPDATE agent_message_queue_items SET {column} = ?1"),
                    params![value],
                )
                .unwrap();
            assert!(
                store.list_by_recipient("agent1").is_err(),
                "{column} corrupt must error, not silently default"
            );
            assert!(store.withdraw("agent1", "m1").is_err(), "{column}");
            assert!(store.enqueue(input("m1")).is_err(), "{column}");
        }
    }

    #[test]
    fn corrupt_row_echoes_are_capped() {
        // Long corrupt state/urgency values bound in the
        // error; short ones render exactly as before.
        for (column, needle) in [("state", "unknown state"), ("urgency", "unknown urgency")] {
            let store = SqliteAgentMessageQueueStore::open_in_memory().unwrap();
            store.enqueue(input("m1")).unwrap();
            store
                .connection()
                .execute_batch("PRAGMA ignore_check_constraints = ON;")
                .unwrap();
            store
                .connection()
                .execute(
                    &format!("UPDATE agent_message_queue_items SET {column} = ?1"),
                    params!["x".repeat(4096)],
                )
                .unwrap();
            let err = store.list_by_recipient("agent1").unwrap_err().to_string();
            assert!(err.contains(needle), "{err}");
            assert!(err.contains("[truncated, 4096 bytes total]"), "{err}");
            assert!(err.len() < 512, "{} bytes: {err}", err.len());
        }
        let err = QueuedMessageState::from_str("bogus")
            .unwrap_err()
            .to_string();
        assert_eq!(err, "corrupt queue row: unknown state \"bogus\"");
        // Parse errors cap too, and a hostile recipient id
        // cannot forge log lines.
        let parse_err = decode_text("{bad", "text").unwrap_err().to_string();
        assert!(parse_err.contains("corrupt queue row: text"), "{parse_err}");
        let err = assert_valid_recipient_id(&format!("a\u{1b}\n{}", "b".repeat(4096))).unwrap_err();
        assert!(!err.contains('\u{1b}'), "{err}");
        assert!(!err.contains('\n'), "{err}");
        assert!(err.len() < 256, "{} bytes: {err}", err.len());
        assert_eq!(
            assert_valid_recipient_id("bad id").unwrap_err(),
            "Invalid agent queue recipient id: bad id"
        );
    }

    #[test]
    fn list_recipients_is_light_sorted_and_tolerates_corrupt_counter() {
        let store = SqliteAgentMessageQueueStore::open_in_memory().unwrap();
        let mut b = input("m1");
        b.recipient_id = "agent-b".into();
        store.enqueue(b).unwrap();
        store.enqueue(input("m1")).unwrap();
        store.enqueue(input("m2")).unwrap();
        // A counter row with no items restores nothing and is
        // omitted; a corrupt (non-integer) counter reads as
        // `None` for its recipient instead of failing the list.
        store
            .connection()
            .execute(
                "INSERT INTO agent_message_queue_recipients VALUES ('agent-empty', 7)",
                [],
            )
            .unwrap();
        store
            .connection()
            .execute(
                "UPDATE agent_message_queue_recipients SET next_seq = 'bogus' \
                 WHERE recipient_id = 'agent-b'",
                [],
            )
            .unwrap();
        let summaries = store.list_recipients().unwrap();
        assert_eq!(summaries.len(), 2, "{summaries:?}");
        assert_eq!(summaries[0].recipient_id, "agent-b");
        assert_eq!(summaries[0].row_count, 1);
        assert_eq!(summaries[0].max_seq, Some(1));
        assert_eq!(summaries[0].next_seq, None);
        assert_eq!(summaries[1].recipient_id, "agent1");
        assert_eq!(summaries[1].row_count, 2);
        assert_eq!(summaries[1].max_seq, Some(2));
        assert_eq!(summaries[1].next_seq, Some(3));
        // stored_bytes sums stored text-column byte lengths in
        // SQL: two same-shaped rows cost exactly twice one.
        assert!(summaries[0].stored_bytes > 0, "{summaries:?}");
        assert_eq!(summaries[1].stored_bytes, 2 * summaries[0].stored_bytes);
    }

    #[test]
    fn list_recipients_batch_pages_by_keyset() {
        // Keyset batches concatenate to the full listing,
        // in order, with no repeats or skips; the cursor is
        // exclusive, a short batch ends the walk, and
        // limit 0 / a cursor past the end are empty.
        let store = SqliteAgentMessageQueueStore::open_in_memory().unwrap();
        for id in ["agent-a", "agent-b", "agent-c", "agent-d", "agent-e"] {
            let mut input = input("m1");
            input.recipient_id = id.into();
            store.enqueue(input).unwrap();
        }
        // Counter-only recipient stays omitted from batches.
        store
            .connection()
            .execute(
                "INSERT INTO agent_message_queue_recipients VALUES ('agent-empty', 7)",
                [],
            )
            .unwrap();
        let mut paged = Vec::new();
        let mut after: Option<String> = None;
        loop {
            let batch = store.list_recipients_batch(after.as_deref(), 2).unwrap();
            let full = batch.len() == 2;
            after = batch.last().map(|s| s.recipient_id.clone());
            paged.extend(batch);
            if !full {
                break;
            }
        }
        assert_eq!(paged, store.list_recipients().unwrap());
        assert_eq!(
            paged
                .iter()
                .map(|s| s.recipient_id.as_str())
                .collect::<Vec<_>>(),
            ["agent-a", "agent-b", "agent-c", "agent-d", "agent-e"]
        );
        assert!(store.list_recipients_batch(None, 0).unwrap().is_empty());
        assert!(store
            .list_recipients_batch(Some("agent-e"), 2)
            .unwrap()
            .is_empty());
        let batch = store.list_recipients_batch(Some("agent-b"), 2).unwrap();
        assert_eq!(
            batch
                .iter()
                .map(|s| s.recipient_id.as_str())
                .collect::<Vec<_>>(),
            ["agent-c", "agent-d"]
        );
    }

    #[test]
    fn valid_row_still_round_trips() {
        let store = SqliteAgentMessageQueueStore::open_in_memory().unwrap();
        store.enqueue(input("m1")).unwrap();
        let items = store.list_by_recipient("agent1").unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].provider_switch.as_ref().unwrap()["provider"], "pi");
    }
}

#[cfg(test)]
mod diff_sync_tests {
    use super::*;

    /// Core-mirror-shaped input: attachments/session_mode empty,
    /// as `queued_message_to_enqueue_input` produces. The stored
    /// row's unowned columns are richer (see `seed_rich`) and a
    /// diff-sync must not destroy them.
    fn input(id: &str, text: &str) -> EnqueueStoreInput {
        EnqueueStoreInput {
            id: id.into(),
            recipient_id: "agent1".into(),
            enqueued_at: "2026-12-18T00:00:00Z".into(),
            text: text.into(),
            attachments: Value::Array(vec![]),
            source: Some(serde_json::json!({"sender": "human"})),
            session_mode: None,
            provider_switch: None,
            unarchive: false,
            clear_pending_permissions: false,
            urgency: None,
            held: false,
            fingerprint: Some(format!("fp-{id}-{text}")),
            insert_before_id: None,
        }
    }

    fn seed_rich(store: &SqliteAgentMessageQueueStore, id: &str, text: &str) {
        let mut rich = input(id, text);
        rich.enqueued_at = "2026-12-17T00:00:00Z".into();
        rich.attachments = serde_json::json!([{"kind": "image", "ref": id}]);
        rich.session_mode = Some("plan".into());
        rich.unarchive = true;
        rich.clear_pending_permissions = true;
        store.enqueue(rich).unwrap();
    }

    fn assert_rich_preserved(item: &PersistedQueuedMessage) {
        assert_eq!(item.enqueued_at, "2026-12-17T00:00:00Z", "{}", item.id);
        assert_eq!(
            item.attachments,
            serde_json::json!([{"kind": "image", "ref": item.id}]),
            "{}",
            item.id
        );
        assert_eq!(item.session_mode.as_deref(), Some("plan"), "{}", item.id);
        assert!(
            item.unarchive && item.clear_pending_permissions,
            "{}",
            item.id
        );
    }

    #[test]
    fn append_withdraw_and_hold_preserve_retained_rows() {
        let store = SqliteAgentMessageQueueStore::open_in_memory().unwrap();
        seed_rich(&store, "m1", "one");
        seed_rich(&store, "m2", "two");
        // Append m3: m1/m2 keep seq, enqueued_at, unowned columns.
        let outcome = store
            .replace_recipient(
                "agent1",
                &[input("m1", "one"), input("m2", "two"), input("m3", "three")],
            )
            .unwrap();
        assert!(outcome.is_none());
        let items = store.list_by_recipient("agent1").unwrap();
        assert_eq!(
            items
                .iter()
                .map(|m| (m.id.as_str(), m.seq))
                .collect::<Vec<_>>(),
            vec![("m1", 1), ("m2", 2), ("m3", 3)]
        );
        assert_rich_preserved(&items[0]);
        assert_rich_preserved(&items[1]);
        // Withdraw m2 by omission; hold the rest in one sync.
        let mut held_m1 = input("m1", "one");
        held_m1.held = true;
        let mut held_m3 = input("m3", "three");
        held_m3.held = true;
        store
            .replace_recipient("agent1", &[held_m1, held_m3])
            .unwrap();
        let items = store.list_by_recipient("agent1").unwrap();
        assert_eq!(
            items
                .iter()
                .map(|m| (m.id.as_str(), m.seq))
                .collect::<Vec<_>>(),
            vec![("m1", 1), ("m3", 3)]
        );
        assert!(items.iter().all(|m| m.held));
        assert_rich_preserved(&items[0]);
        // Unhold flips back without touching anything else.
        store
            .replace_recipient("agent1", &[input("m1", "one"), input("m3", "three")])
            .unwrap();
        let items = store.list_by_recipient("agent1").unwrap();
        assert!(items.iter().all(|m| !m.held));
        assert_eq!(items[0].seq, 1);
        assert_rich_preserved(&items[0]);
    }

    #[test]
    fn middle_insert_and_reorder_land_in_desired_order() {
        let store = SqliteAgentMessageQueueStore::open_in_memory().unwrap();
        seed_rich(&store, "m1", "one");
        seed_rich(&store, "m3", "three");
        store
            .replace_recipient(
                "agent1",
                &[input("m1", "one"), input("m2", "two"), input("m3", "three")],
            )
            .unwrap();
        let items = store.list_by_recipient("agent1").unwrap();
        assert_eq!(
            items.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
            vec!["m1", "m2", "m3"]
        );
        assert_eq!(items[0].seq, 1, "head retained row keeps its seq");
        assert_rich_preserved(&items[0]);
        assert_rich_preserved(&items[2]);
        // Reorder retained rows: exact desired order, renumbered
        // above the previous counter, unowned columns intact.
        let max_before = items.iter().map(|m| m.seq).max().unwrap();
        store
            .replace_recipient(
                "agent1",
                &[input("m3", "three"), input("m1", "one"), input("m2", "two")],
            )
            .unwrap();
        let items = store.list_by_recipient("agent1").unwrap();
        assert_eq!(
            items.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
            vec!["m3", "m1", "m2"]
        );
        assert!(items.iter().all(|m| m.seq > max_before), "{items:?}");
        assert_rich_preserved(&items[0]);
        assert_rich_preserved(&items[1]);
        // A new append after the renumber does not reuse a seq.
        store
            .replace_recipient(
                "agent1",
                &[
                    input("m3", "three"),
                    input("m1", "one"),
                    input("m2", "two"),
                    input("m4", "four"),
                ],
            )
            .unwrap();
        let items = store.list_by_recipient("agent1").unwrap();
        assert_eq!(items.last().unwrap().id, "m4");
        let mut seqs: Vec<i64> = items.iter().map(|m| m.seq).collect();
        seqs.sort_unstable();
        seqs.dedup();
        assert_eq!(seqs.len(), items.len());
    }

    #[test]
    fn changed_retained_row_updates_core_columns_only() {
        let store = SqliteAgentMessageQueueStore::open_in_memory().unwrap();
        seed_rich(&store, "m1", "one");
        store
            .mark_dispatching("agent1", &["m1".to_string()], "2026-12-18T01:00:00Z")
            .unwrap();
        // Same id, new text/fingerprint, urgency set: core
        // columns update, state re-queues, unowned survive.
        let mut changed = input("m1", "edited");
        changed.urgency = Some(QueuedMessageUrgency::Steer);
        store.replace_recipient("agent1", &[changed]).unwrap();
        let items = store.list_by_recipient("agent1").unwrap();
        assert_eq!(items[0].text, "edited");
        assert_eq!(items[0].seq, 1);
        assert_eq!(items[0].state, QueuedMessageState::Queued);
        assert_eq!(items[0].dispatch_attempted_at, None);
        assert_eq!(items[0].urgency, Some(QueuedMessageUrgency::Steer));
        assert_rich_preserved(&items[0]);
    }

    #[test]
    fn duplicate_desired_ids_dedupe_or_conflict() {
        let store = SqliteAgentMessageQueueStore::open_in_memory().unwrap();
        seed_rich(&store, "m1", "one");
        // Identical fingerprint repeat: tolerated, one row.
        let outcome = store
            .replace_recipient("agent1", &[input("m1", "one"), input("m1", "one")])
            .unwrap();
        assert!(outcome.is_none());
        assert_eq!(store.list_by_recipient("agent1").unwrap().len(), 1);
        // Differing fingerprint: Conflict, old queue intact.
        let outcome = store
            .replace_recipient("agent1", &[input("m1", "one"), input("m1", "other")])
            .unwrap();
        assert!(matches!(outcome, Some(EnqueueStoreResult::Conflict)));
        let items = store.list_by_recipient("agent1").unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].text, "one");
    }

    #[test]
    fn recipient_mismatch_is_refused_without_writes() {
        let store = SqliteAgentMessageQueueStore::open_in_memory().unwrap();
        seed_rich(&store, "m1", "one");
        let mut foreign = input("m2", "two");
        foreign.recipient_id = "agent2".into();
        let err = store
            .replace_recipient("agent1", &[input("m1", "one"), foreign])
            .unwrap_err();
        assert!(err.to_string().contains("agent2"), "{err}");
        let items = store.list_by_recipient("agent1").unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].id, "m1");
        assert!(store.list_by_recipient("agent2").unwrap().is_empty());
    }

    #[test]
    fn corrupt_columns_heal_from_input_instead_of_freezing() {
        for (column, value) in [
            ("text_json", "{bad"),
            ("source_json", "{bad"),
            ("provider_switch_json", "{bad"),
            ("fingerprint_json", "{bad"),
            ("attachments_json", "x"),
            ("session_mode_json", "{bad"),
        ] {
            let store = SqliteAgentMessageQueueStore::open_in_memory().unwrap();
            seed_rich(&store, "m1", "one");
            store
                .connection()
                .execute(
                    &format!("UPDATE agent_message_queue_items SET {column} = ?1"),
                    params![value],
                )
                .unwrap();
            assert!(store.list_by_recipient("agent1").is_err(), "{column}");
            store
                .replace_recipient("agent1", &[input("m1", "one")])
                .unwrap();
            let items = store.list_by_recipient("agent1").unwrap();
            assert_eq!(items.len(), 1, "{column}");
            assert_eq!(items[0].seq, 1, "{column}");
            assert_eq!(items[0].text, "one", "{column}");
            assert_eq!(items[0].enqueued_at, "2026-12-17T00:00:00Z", "{column}");
            // The corrupt column reset from the input; valid
            // unowned columns were preserved.
            match column {
                "attachments_json" => {
                    assert_eq!(items[0].attachments, Value::Array(vec![]))
                }
                "session_mode_json" => assert_eq!(items[0].session_mode, None),
                _ => assert_rich_preserved(&items[0]),
            }
        }
        // Corrupt held/unarchive integers (CHECK bypassed) heal too.
        let store = SqliteAgentMessageQueueStore::open_in_memory().unwrap();
        seed_rich(&store, "m1", "one");
        store
            .connection()
            .execute_batch("PRAGMA ignore_check_constraints = ON;")
            .unwrap();
        store
            .connection()
            .execute(
                "UPDATE agent_message_queue_items SET held = 7, unarchive = 9",
                [],
            )
            .unwrap();
        store
            .replace_recipient("agent1", &[input("m1", "one")])
            .unwrap();
        let items = store.list_by_recipient("agent1").unwrap();
        assert!(!items[0].held);
        assert!(
            !items[0].unarchive,
            "corrupt unowned flag resets from input"
        );
    }

    #[test]
    fn over_cap_queue_is_grandfathered_but_cannot_grow() {
        let store = SqliteAgentMessageQueueStore::open_in_memory().unwrap();
        // Seed 150 rows directly: replace from empty would
        // (correctly) refuse growth past the cap.
        store
            .connection()
            .execute(
                "INSERT INTO agent_message_queue_recipients VALUES ('agent1', 151)",
                [],
            )
            .unwrap();
        let conn = store.connection();
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate).unwrap();
        for i in 0..150 {
            let seeded = input(&format!("m{i}"), "x");
            insert_row(
                &tx,
                &PersistedQueuedMessage {
                    id: seeded.id.clone(),
                    recipient_id: "agent1".into(),
                    seq: i + 1,
                    enqueued_at: "2026-12-17T00:00:00Z".into(),
                    text: seeded.text.to_string(),
                    attachments: seeded.attachments.clone(),
                    source: seeded.source.clone(),
                    session_mode: None,
                    provider_switch: None,
                    unarchive: false,
                    clear_pending_permissions: false,
                    urgency: None,
                    held: false,
                    state: QueuedMessageState::Queued,
                    dispatch_attempted_at: None,
                    fingerprint: seeded.fingerprint.clone(),
                },
            )
            .unwrap();
        }
        tx.commit().unwrap();
        drop(conn);
        let desired: Vec<EnqueueStoreInput> =
            (0..150).map(|i| input(&format!("m{i}"), "x")).collect();
        // Same size sync (held flip) is grandfathered.
        let held: Vec<EnqueueStoreInput> = desired
            .iter()
            .cloned()
            .map(|mut item| {
                item.held = true;
                item
            })
            .collect();
        assert!(store.replace_recipient("agent1", &held).unwrap().is_none());
        let items = store.list_by_recipient("agent1").unwrap();
        assert_eq!(items.len(), 150);
        assert!(items.iter().all(|m| m.held));
        assert_eq!(items[0].seq, 1);
        // Shrink is fine; growth past the existing count is Full
        // and leaves the queue intact.
        assert!(store
            .replace_recipient("agent1", &desired[..149])
            .unwrap()
            .is_none());
        assert_eq!(store.list_by_recipient("agent1").unwrap().len(), 149);
        let mut grown = desired[..149].to_vec();
        grown.push(input("extra-1", "x"));
        grown.push(input("extra-2", "x"));
        let outcome = store.replace_recipient("agent1", &grown).unwrap();
        assert!(matches!(
            outcome,
            Some(EnqueueStoreResult::Full { limit: 100 })
        ));
        assert_eq!(store.list_by_recipient("agent1").unwrap().len(), 149);
    }
}
