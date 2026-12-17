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

/// `MAX_AGENT_QUEUE_DEPTH` from TS `store.ts`.
pub const MAX_AGENT_QUEUE_DEPTH: i64 = 100;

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
                "corrupt queue row: unknown state {other:?}"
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
                "corrupt queue row: unknown urgency {other:?}"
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

/// TS `EnqueueStoreInput` = `Omit<PersistedQueuedMessage, "seq" | "state" |
/// "dispatchAttemptedAt">` plus optional `insertBeforeId`.
#[derive(Clone, Debug, PartialEq)]
pub struct EnqueueStoreInput {
    pub id: String,
    pub recipient_id: String,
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
        Err(format!("Invalid agent queue recipient id: {recipient_id}"))
    }
}

fn encode_text(value: &str) -> String {
    serde_json::to_string(value).expect("string serializes")
}

fn decode_text(json: &str, field: &str) -> Result<String, QueueStoreError> {
    serde_json::from_str(json).map_err(|e| {
        QueueStoreError::Message(format!(
            "corrupt queue row: {field} is not a JSON string: {e}"
        ))
    })
}

fn decode_value(json: &str, field: &str) -> Result<Value, QueueStoreError> {
    serde_json::from_str(json).map_err(|e| {
        QueueStoreError::Message(format!("corrupt queue row: {field} is not valid JSON: {e}"))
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
    conn: Connection,
}

impl SqliteAgentMessageQueueStore {
    /// Open (creating if needed) the database at `path` and ensure the
    /// queue schema exists. Mirrors `openDaemonDatabase` for the
    /// `agent_message_queues` module: checks `schema_versions`
    /// `min_reader_version` before mutating, applies v1 when absent.
    pub fn open(path: &Path) -> Result<Self, QueueStoreError> {
        let conn = Connection::open(path).map_err(QueueStoreError::from)?;
        Self::setup(&conn)?;
        Ok(Self { conn })
    }

    /// In-memory store for tests (same schema setup).
    pub fn open_in_memory() -> Result<Self, QueueStoreError> {
        let conn = Connection::open_in_memory().map_err(QueueStoreError::from)?;
        Self::setup(&conn)?;
        Ok(Self { conn })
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
        Ok(Self { conn })
    }

    /// Wrap an existing connection (e.g. one opened by a future Rust
    /// `DaemonDatabase` owner that already ran pragmas/migrations).
    pub fn from_connection(conn: Connection) -> Self {
        Self { conn }
    }

    pub fn connection(&self) -> &Connection {
        &self.conn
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

    pub fn list_all(&self) -> Result<Vec<PersistedQueuedMessage>, QueueStoreError> {
        let mut stmt = self.conn.prepare(&format!(
            "SELECT {ITEM_COLUMNS} FROM agent_message_queue_items ORDER BY recipient_id ASC, seq ASC"
        ))?;
        let rows = stmt.query_map([], read_row)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row_to_message(&row?)?);
        }
        Ok(out)
    }

    pub fn list_by_recipient(
        &self,
        recipient_id: &str,
    ) -> Result<Vec<PersistedQueuedMessage>, QueueStoreError> {
        assert_valid_recipient_id(recipient_id).map_err(QueueStoreError::InvalidRecipient)?;
        Ok(query_items(
            &self.conn,
            "WHERE recipient_id = ?1",
            &[&recipient_id],
        )?)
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

        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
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
            text: input.text.clone(),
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
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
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
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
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
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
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
        self.conn.execute(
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
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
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
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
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
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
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
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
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
    /// transaction: a crash or a Conflict/Full input leaves the old
    /// queue intact instead of the clear-then-enqueue window losing
    /// admitted messages. `Ok(None)` means the replace committed.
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
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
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
    pub(crate) fn replace_recipient_in_tx(
        &self,
        tx: &rusqlite::Transaction<'_>,
        recipient_id: &str,
        inputs: &[EnqueueStoreInput],
    ) -> Result<Option<EnqueueStoreResult>, QueueStoreError> {
        tx.execute(
            "DELETE FROM agent_message_queue_items WHERE recipient_id = ?1",
            params![recipient_id],
        )?;
        for input in inputs {
            match self.enqueue_in_tx(tx, input)? {
                EnqueueStoreResult::Inserted(_) | EnqueueStoreResult::Duplicate(_) => {}
                other => return Ok(Some(other)),
            }
        }
        Ok(None)
    }

    pub fn clear_recipient(
        &self,
        recipient_id: &str,
    ) -> Result<Vec<PersistedQueuedMessage>, QueueStoreError> {
        assert_valid_recipient_id(recipient_id).map_err(QueueStoreError::InvalidRecipient)?;
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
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
    fn valid_row_still_round_trips() {
        let store = SqliteAgentMessageQueueStore::open_in_memory().unwrap();
        store.enqueue(input("m1")).unwrap();
        let items = store.list_by_recipient("agent1").unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].provider_switch.as_ref().unwrap()["provider"], "pi");
    }
}
