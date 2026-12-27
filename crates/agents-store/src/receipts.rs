//! Idempotency receipt journal (`agent_request_receipts` in `paseo.db`).
//!
//! One row per client-supplied idempotency key, scoped by
//! `(namespace, scope_id, key)` — for prompt receipts the namespace is
//! `agent.prompt`, the scope is the agent id, and the key is the
//! client's `messageId`. The row is claimed atomically (a single
//! `INSERT … ON CONFLICT DO NOTHING`) before the request is handed to
//! dispatch, so a retry — in this process or after a restart — finds
//! the stored receipt instead of submitting the request again.
//!
//! States: `admitted` (claimed, queued or not yet handed off),
//! `dispatching` (handed to the provider/turn; a crash here leaves
//! the outcome unknown), `completed` (dispatch finished). Rows carry
//! only the request hash and the small result receipt — never the
//! prompt text or any other request payload.

use crate::error::StoreError;
use rusqlite::{
    params, Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior,
};
use std::path::Path;

/// Schema module name stamped in `schema_versions`.
pub const RECEIPTS_MODULE: &str = "agent_request_receipts";

/// Retention for `completed` receipts in the swept namespaces
/// (prompt / agent.create / workspace.create): a completed
/// receipt older than this is deleted by the primary-startup
/// sweep and its key becomes reusable. `admitted` and
/// `dispatching` receipts are never swept, and neither is the
/// `agent.fork` journal (crash-recovery state, not a client
/// idempotency key).
pub const RECEIPT_COMPLETED_TTL_DAYS: i64 = 30;

/// Rows deleted per sweep batch; the startup sweep repeats
/// until a batch comes back short.
pub const RECEIPT_SWEEP_BATCH: usize = 1000;

/// Receipt journal schema v1.
pub const RECEIPTS_SCHEMA_V1: &str = "
CREATE TABLE IF NOT EXISTS agent_request_receipts (
  namespace TEXT NOT NULL,
  scope_id TEXT NOT NULL,
  key TEXT NOT NULL,
  request_hash TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('admitted', 'dispatching', 'completed')),
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  result_json TEXT,
  PRIMARY KEY (namespace, scope_id, key)
);
";

/// Receipt journal schema v2: index for the completed-receipt
/// retention sweep (`state = 'completed' AND updated_at < ?`).
pub const RECEIPTS_SCHEMA_V2: &str = "
CREATE INDEX IF NOT EXISTS agent_request_receipts_state_updated
  ON agent_request_receipts (state, updated_at);
";

/// Lifecycle state of one receipt row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReceiptState {
    /// Claimed; not yet handed to dispatch.
    Admitted,
    /// Handed to dispatch; outcome not yet recorded.
    Dispatching,
    /// Dispatch finished; the stored result is final.
    Completed,
}

impl ReceiptState {
    pub fn as_str(self) -> &'static str {
        match self {
            ReceiptState::Admitted => "admitted",
            ReceiptState::Dispatching => "dispatching",
            ReceiptState::Completed => "completed",
        }
    }

    fn parse(value: &str) -> Result<Self, StoreError> {
        match value {
            "admitted" => Ok(ReceiptState::Admitted),
            "dispatching" => Ok(ReceiptState::Dispatching),
            "completed" => Ok(ReceiptState::Completed),
            other => Err(StoreError::Message(format!(
                "unknown agent_request_receipts state '{}'",
                agents_text::log_sanitize::log_field_capped(other, crate::MAX_STORE_ECHO_BYTES)
            ))),
        }
    }
}

/// One stored receipt row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReceiptRecord {
    pub namespace: String,
    pub scope_id: String,
    pub key: String,
    pub request_hash: String,
    pub state: ReceiptState,
    pub created_at: String,
    pub updated_at: String,
    /// The small stored result receipt (JSON text), when recorded.
    pub result_json: Option<String>,
}

/// Outcome of an atomic claim attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReceiptClaim {
    /// This caller inserted the row and owns dispatch.
    Claimed(ReceiptRecord),
    /// A row already existed (retry or conflict); dispatch is not
    /// this caller's to repeat.
    Existing(ReceiptRecord),
}

/// One guarded receipt move inside a [`ReceiptStore::transition_many`]
/// batch. `result_json` replaces the stored result when `Some`,
/// per item, exactly as [`ReceiptStore::transition`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReceiptTransition {
    pub scope_id: String,
    pub key: String,
    pub from: Vec<ReceiptState>,
    pub to: ReceiptState,
    pub result_json: Option<String>,
}

/// The receipt journal over one SQLite connection to `paseo.db`.
pub struct ReceiptStore {
    /// Writer connection (loop 59 M5); reads use
    /// `read_conn` when present so WAL readers never queue
    /// behind a writer.
    conn: std::sync::Mutex<Connection>,
    read_conn: Option<std::sync::Mutex<Connection>>,
}

impl ReceiptStore {
    /// Open (creating if needed) the database at `path` and ensure
    /// the receipt schema exists. Same pragmas as the other modules
    /// (WAL, foreign_keys, 5 s busy timeout).
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        let conn = Connection::open(path)?;
        Self::setup(&conn)?;
        let read_conn = crate::open_read_connection(path).map_err(StoreError::from)?;
        Ok(Self {
            conn: std::sync::Mutex::new(conn),
            read_conn: Some(std::sync::Mutex::new(read_conn)),
        })
    }

    /// In-memory store for tests (same schema setup).
    pub fn open_in_memory() -> Result<Self, StoreError> {
        let conn = Connection::open_in_memory()?;
        Self::setup(&conn)?;
        Ok(Self {
            conn: std::sync::Mutex::new(conn),
            read_conn: None,
        })
    }

    /// Open an existing database read-only (see
    /// `SqliteTimelineBackend::open_read_only`): no creation, no
    /// migration, writes refused by SQLite itself.
    pub fn open_read_only(path: &Path) -> Result<Self, StoreError> {
        let conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.busy_timeout(std::time::Duration::from_millis(5000))?;
        conn.pragma_update(None, "query_only", "ON")?;
        let min_reader: Option<i64> = conn
            .query_row(
                "SELECT min_reader_version FROM schema_versions WHERE module = ?1",
                params![RECEIPTS_MODULE],
                |row| row.get(0),
            )
            .optional()?;
        if min_reader.is_some_and(|v| v > 1) {
            return Err(StoreError::Message(format!(
                "agent_request_receipts schema min_reader_version {} is newer than supported (1)",
                min_reader.unwrap()
            )));
        }
        let read_conn = crate::open_read_connection(path).map_err(StoreError::from)?;
        Ok(Self {
            conn: std::sync::Mutex::new(conn),
            read_conn: Some(std::sync::Mutex::new(read_conn)),
        })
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

    fn setup(conn: &Connection) -> Result<(), StoreError> {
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
                params![RECEIPTS_MODULE],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let (version, min_reader) = stored.unwrap_or((0, 0));
        if min_reader > 1 {
            return Err(StoreError::Message(format!(
                "agent_request_receipts schema min_reader_version {min_reader} is newer than supported (1)"
            )));
        }
        if version < 1 {
            tx.execute_batch(RECEIPTS_SCHEMA_V1)?;
            tx.execute(
                "INSERT INTO schema_versions (module, version, min_reader_version) VALUES (?1, 1, 1) \
                 ON CONFLICT (module) DO UPDATE SET version = excluded.version, \
                 min_reader_version = excluded.min_reader_version",
                params![RECEIPTS_MODULE],
            )?;
        }
        if version < 2 {
            // v2 only adds the sweep index; a v1 reader can
            // still read every row, so min_reader stays 1.
            tx.execute_batch(RECEIPTS_SCHEMA_V2)?;
            tx.execute(
                "INSERT INTO schema_versions (module, version, min_reader_version) VALUES (?1, 2, 1) \
                 ON CONFLICT (module) DO UPDATE SET version = excluded.version, \
                 min_reader_version = excluded.min_reader_version",
                params![RECEIPTS_MODULE],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Atomically claim `(namespace, scope_id, key)` in `admitted`
    /// state. The single insert is the claim: exactly one caller
    /// (across processes sharing the file) gets `Claimed`; everyone
    /// else reads back the existing row. `result_json` is the
    /// provisional stored receipt; `now` is an RFC 3339 timestamp.
    pub fn claim(
        &self,
        namespace: &str,
        scope_id: &str,
        key: &str,
        request_hash: &str,
        result_json: Option<&str>,
        now: &str,
    ) -> Result<ReceiptClaim, StoreError> {
        self.claim_in_state(
            namespace,
            scope_id,
            key,
            request_hash,
            result_json,
            now,
            ReceiptState::Admitted,
        )
    }

    /// [`Self::claim`] landing directly in `state`. A direct
    /// (interrupt) prompt has no queue row to make the claim
    /// durable against, so it claims as `dispatching`: a crash
    /// before the provider handoff then reads outcome-unknown
    /// instead of an `admitted` row a retry would ack as a
    /// duplicate of a prompt that never ran.
    #[allow(clippy::too_many_arguments)] // claim fields + landing state
    pub fn claim_in_state(
        &self,
        namespace: &str,
        scope_id: &str,
        key: &str,
        request_hash: &str,
        result_json: Option<&str>,
        now: &str,
        state: ReceiptState,
    ) -> Result<ReceiptClaim, StoreError> {
        claim_on(
            &self.writer(),
            namespace,
            scope_id,
            key,
            request_hash,
            result_json,
            now,
            state,
        )
    }

    /// Read one receipt row, if present.
    pub fn get(
        &self,
        namespace: &str,
        scope_id: &str,
        key: &str,
    ) -> Result<Option<ReceiptRecord>, StoreError> {
        let conn = self.reader();
        get_on(&conn, namespace, scope_id, key)
    }

    /// Batch-read receipt states for `(scope_id, key)` pairs in
    /// one namespace, aligned with `keys` (`None` = no row;
    /// duplicate pairs repeat their state). Startup queue
    /// restore needs the state of every receipted queued item:
    /// one query per chunk instead of one query (and, in the
    /// caller, one blocking-task hop) per item. Chunks stay
    /// well under SQLite's bound-parameter limit (256 pairs =
    /// 513 parameters). A corrupt state value in any queried
    /// row errors the whole call, exactly as [`Self::get`]
    /// errors on that row — callers that must isolate the bad
    /// row fall back to per-key reads on the error path only.
    pub fn states_for(
        &self,
        namespace: &str,
        keys: &[(String, String)],
    ) -> Result<Vec<Option<ReceiptState>>, StoreError> {
        let conn = self.reader();
        const CHUNK_PAIRS: usize = 256;
        let mut found: std::collections::HashMap<(String, String), ReceiptState> =
            std::collections::HashMap::with_capacity(keys.len());
        for chunk in keys.chunks(CHUNK_PAIRS) {
            // Join the wanted pairs against the primary key so
            // each lookup is an index probe, not a journal scan.
            let values = (0..chunk.len())
                .map(|i| format!("(?{}, ?{})", 2 * i + 2, 2 * i + 3))
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!(
                "WITH wanted(scope_id, key) AS (VALUES {values}) \
                 SELECT r.scope_id, r.key, r.state FROM wanted \
                 JOIN agent_request_receipts r \
                   ON r.namespace = ?1 AND r.scope_id = wanted.scope_id \
                  AND r.key = wanted.key"
            );
            let mut values: Vec<&dyn rusqlite::ToSql> = vec![&namespace];
            for (scope_id, key) in chunk {
                values.push(scope_id);
                values.push(key);
            }
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt.query_map(values.as_slice(), |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })?;
            for row in rows {
                let (scope_id, key, state) = row?;
                found.insert((scope_id, key), ReceiptState::parse(&state)?);
            }
        }
        Ok(keys.iter().map(|pair| found.get(pair).copied()).collect())
    }

    /// Move a receipt from one of `from` states to `to`, optionally
    /// replacing the stored result. Returns whether a row changed —
    /// a receipt already past the transition is left alone, so
    /// racing dispatch/completion reports are harmless.
    #[allow(clippy::too_many_arguments)] // key triple + from/to + result + clock, mirrors the row
    pub fn transition(
        &self,
        namespace: &str,
        scope_id: &str,
        key: &str,
        from: &[ReceiptState],
        to: ReceiptState,
        result_json: Option<&str>,
        now: &str,
    ) -> Result<bool, StoreError> {
        transition_on(
            &self.writer(),
            namespace,
            scope_id,
            key,
            from,
            to,
            result_json,
            now,
        )
    }

    /// Move a batch of receipts in one IMMEDIATE transaction,
    /// all-or-none: every item must move from one of its `from`
    /// states or none of them move (`Ok(false)`, rolled back).
    /// Batch dispatch used to transition receipts one by one, so
    /// a failure part-way left the head of the batch
    /// `dispatching` (outcome-unknown on restart) while the
    /// batch itself was held and never handed to the provider.
    /// An empty batch trivially succeeds.
    pub fn transition_many(
        &self,
        namespace: &str,
        transitions: &[ReceiptTransition],
        now: &str,
    ) -> Result<bool, StoreError> {
        if transitions.is_empty() {
            return Ok(true);
        }
        let conn = self.writer();
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        for item in transitions {
            let moved = transition_on(
                &tx,
                namespace,
                &item.scope_id,
                &item.key,
                &item.from,
                item.to,
                item.result_json.as_deref(),
                now,
            )?;
            if !moved {
                return Ok(false); // drop tx: whole batch rolls back
            }
        }
        tx.commit()?;
        Ok(true)
    }

    /// Roll back a claim that was rejected before handoff: deletes
    /// the row only while it is still `admitted`, so a retry with
    /// the same key can claim and dispatch. A row already
    /// `dispatching`/`completed` is never deleted here.
    pub fn delete_admitted(
        &self,
        namespace: &str,
        scope_id: &str,
        key: &str,
    ) -> Result<bool, StoreError> {
        let changed = self.writer().execute(
            "DELETE FROM agent_request_receipts \
             WHERE namespace = ?1 AND scope_id = ?2 AND key = ?3 AND state = 'admitted'",
            params![namespace, scope_id, key],
        )?;
        Ok(changed == 1)
    }

    /// Every receipt row in one namespace, ordered by
    /// `(scope_id, key)`. Startup reconciliation of journaled
    /// intents (fork timeline copies) enumerates its namespace
    /// this way; the namespaces it runs on hold at most one row
    /// per in-flight operation, never one per request, so the
    /// full listing stays small.
    pub fn list_namespace(&self, namespace: &str) -> Result<Vec<ReceiptRecord>, StoreError> {
        let conn = self.reader();
        let mut stmt = conn.prepare(
            "SELECT namespace, scope_id, key, request_hash, state, created_at, updated_at, result_json \
             FROM agent_request_receipts \
             WHERE namespace = ?1 \
             ORDER BY scope_id, key",
        )?;
        let rows = stmt.query_map(params![namespace], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, String>(5)?,
                row.get::<_, String>(6)?,
                row.get::<_, Option<String>>(7)?,
            ))
        })?;
        let mut records = Vec::new();
        for row in rows {
            let (
                namespace,
                scope_id,
                key,
                request_hash,
                state,
                created_at,
                updated_at,
                result_json,
            ) = row?;
            records.push(ReceiptRecord {
                namespace,
                scope_id,
                key,
                request_hash,
                state: ReceiptState::parse(&state)?,
                created_at,
                updated_at,
                result_json,
            });
        }
        Ok(records)
    }

    /// One keyset page of distinct `scope_id`s in `namespace`,
    /// ordered ascending, strictly after `after_scope` (`None`
    /// starts at the beginning), at most `limit` entries.
    /// Selects `scope_id` only: startup fork-journal
    /// reconciliation needs just the forked ids, and a hostile
    /// or crashed-out journal namespace must not force loading
    /// every row (hashes, result JSON) into memory at once.
    /// Keyset (not OFFSET) so rows deleted while paging —
    /// journals cleared as they reconcile — never shift the
    /// window, and a scope whose clear failed is still passed
    /// by the cursor instead of looping forever.
    pub fn list_namespace_scopes_batch(
        &self,
        namespace: &str,
        after_scope: Option<&str>,
        limit: usize,
    ) -> Result<Vec<String>, StoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let conn = self.reader();
        let mut stmt = conn.prepare(
            "SELECT DISTINCT scope_id FROM agent_request_receipts \
             WHERE namespace = ?1 AND (?2 IS NULL OR scope_id > ?2) \
             ORDER BY scope_id LIMIT ?3",
        )?;
        let rows = stmt.query_map(
            params![
                namespace,
                after_scope,
                i64::try_from(limit).unwrap_or(i64::MAX)
            ],
            |row| row.get::<_, String>(0),
        )?;
        let mut scopes = Vec::new();
        for row in rows {
            scopes.push(row?);
        }
        Ok(scopes)
    }

    /// Delete every receipt in one `(namespace, scope_id)`
    /// scope, whatever its state, returning the row count.
    /// For agent deletion: prompt receipts are scoped to the
    /// agent id, and the id is never reused, so its rows are
    /// residue once the agent is gone. Other scopes (daemon-wide
    /// creation keys) are untouched. Retention of completed
    /// receipts is [`Self::sweep_completed_batch`]'s job; this
    /// only runs for a scope the caller owns.
    pub fn delete_scope(&self, namespace: &str, scope_id: &str) -> Result<usize, StoreError> {
        let changed = self.writer().execute(
            "DELETE FROM agent_request_receipts \
             WHERE namespace = ?1 AND scope_id = ?2",
            params![namespace, scope_id],
        )?;
        Ok(changed)
    }

    /// Delete up to `batch` `completed` receipts in `namespaces`
    /// whose `updated_at` is strictly before `cutoff` (RFC 3339;
    /// the stored timestamps share that format, so the text
    /// comparison is chronological), oldest first. Returns the
    /// rows deleted; a short batch means the sweep is done.
    /// Only `completed` rows are eligible — an `admitted` or
    /// `dispatching` receipt is in-flight state however old it
    /// is, and namespaces the caller does not list (the fork
    /// journal) are never touched.
    pub fn sweep_completed_batch(
        &self,
        namespaces: &[&str],
        cutoff: &str,
        batch: usize,
    ) -> Result<usize, StoreError> {
        if namespaces.is_empty() || batch == 0 {
            return Ok(0);
        }
        let placeholders = (0..namespaces.len())
            .map(|i| format!("?{}", i + 3))
            .collect::<Vec<_>>()
            .join(", ");
        // Delete by rowid through an oldest-first subquery so
        // the batch bound holds however many rows are eligible;
        // the (state, updated_at) index serves the scan.
        let sql = format!(
            "DELETE FROM agent_request_receipts \
             WHERE rowid IN ( \
               SELECT rowid FROM agent_request_receipts \
               WHERE state = 'completed' AND updated_at < ?1 \
                 AND namespace IN ({placeholders}) \
               ORDER BY updated_at, namespace, scope_id, key \
               LIMIT ?2 \
             )"
        );
        let batch_i64 = i64::try_from(batch).unwrap_or(i64::MAX);
        let mut values: Vec<&dyn rusqlite::ToSql> = vec![&cutoff, &batch_i64];
        for namespace in namespaces {
            values.push(namespace);
        }
        let changed = self.writer().execute(&sql, values.as_slice())?;
        Ok(changed)
    }
}

fn get_on(
    conn: &Connection,
    namespace: &str,
    scope_id: &str,
    key: &str,
) -> Result<Option<ReceiptRecord>, StoreError> {
    let row = conn
        .query_row(
            "SELECT namespace, scope_id, key, request_hash, state, created_at, updated_at, result_json \
             FROM agent_request_receipts \
             WHERE namespace = ?1 AND scope_id = ?2 AND key = ?3",
            params![namespace, scope_id, key],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, String>(6)?,
                    row.get::<_, Option<String>>(7)?,
                ))
            },
        )
        .optional()?;
    match row {
        Some((
            namespace,
            scope_id,
            key,
            request_hash,
            state,
            created_at,
            updated_at,
            result_json,
        )) => Ok(Some(ReceiptRecord {
            namespace,
            scope_id,
            key,
            request_hash,
            state: ReceiptState::parse(&state)?,
            created_at,
            updated_at,
            result_json,
        })),
        None => Ok(None),
    }
}

#[allow(clippy::too_many_arguments)] // key triple + from/to + result + clock, mirrors the row
fn transition_on(
    conn: &Connection,
    namespace: &str,
    scope_id: &str,
    key: &str,
    from: &[ReceiptState],
    to: ReceiptState,
    result_json: Option<&str>,
    now: &str,
) -> Result<bool, StoreError> {
    if from.is_empty() {
        return Ok(false);
    }
    // `from` placeholders start after ?6.
    let from_placeholders = (0..from.len())
        .map(|i| format!("?{}", i + 7))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "UPDATE agent_request_receipts \
         SET state = ?4, updated_at = ?5, result_json = COALESCE(?6, result_json) \
         WHERE namespace = ?1 AND scope_id = ?2 AND key = ?3 \
           AND state IN ({from_placeholders})"
    );
    let to_str = to.as_str();
    let mut values: Vec<&dyn rusqlite::ToSql> =
        vec![&namespace, &scope_id, &key, &to_str, &now, &result_json];
    let from_strs: Vec<&str> = from.iter().map(|s| s.as_str()).collect();
    for value in &from_strs {
        values.push(value);
    }
    let changed = conn.execute(&sql, values.as_slice())?;
    Ok(changed == 1)
}

/// Claim on any connection/transaction to the database file, so
/// `SqliteStore` can commit the claim in the same transaction as
/// the queue replace (both tables live in one file).
#[allow(clippy::too_many_arguments)] // claim fields + landing state
pub(crate) fn claim_on(
    conn: &Connection,
    namespace: &str,
    scope_id: &str,
    key: &str,
    request_hash: &str,
    result_json: Option<&str>,
    now: &str,
    state: ReceiptState,
) -> Result<ReceiptClaim, StoreError> {
    let inserted = conn.execute(
        "INSERT INTO agent_request_receipts \
           (namespace, scope_id, key, request_hash, state, created_at, updated_at, result_json) \
         VALUES (?1, ?2, ?3, ?4, ?7, ?5, ?5, ?6) \
         ON CONFLICT (namespace, scope_id, key) DO NOTHING",
        params![
            namespace,
            scope_id,
            key,
            request_hash,
            now,
            result_json,
            state.as_str()
        ],
    )?;
    let record = get_on(conn, namespace, scope_id, key)?
        .ok_or_else(|| StoreError::Message("receipt row vanished after claim".into()))?;
    if inserted == 1 {
        Ok(ReceiptClaim::Claimed(record))
    } else {
        Ok(ReceiptClaim::Existing(record))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn corrupt_state_echo_is_capped_and_sanitized() {
        let err = ReceiptState::parse("bogus").unwrap_err().to_string();
        assert_eq!(err, "unknown agent_request_receipts state 'bogus'");
        let err = ReceiptState::parse(&format!("x\u{1b}\n{}", "y".repeat(4096)))
            .unwrap_err()
            .to_string();
        assert!(!err.contains('\u{1b}'), "{err}");
        assert!(!err.contains('\n'), "{err}");
        assert!(err.contains("[truncated]"), "{err}");
        assert!(err.len() < 256, "{} bytes: {err}", err.len());
    }

    const NOW: &str = "2026-12-13T00:00:00.000Z";

    #[test]
    fn claim_is_atomic_and_existing_row_wins() {
        let store = ReceiptStore::open_in_memory().unwrap();
        let first = store
            .claim("agent.prompt", "agt-1", "m1", "hash-a", Some("{}"), NOW)
            .unwrap();
        assert!(matches!(first, ReceiptClaim::Claimed(ref r) if r.state == ReceiptState::Admitted));
        // Same key again: existing row, original hash/result kept.
        let second = store
            .claim(
                "agent.prompt",
                "agt-1",
                "m1",
                "hash-b",
                Some("{\"x\":1}"),
                NOW,
            )
            .unwrap();
        match second {
            ReceiptClaim::Existing(record) => {
                assert_eq!(record.request_hash, "hash-a");
                assert_eq!(record.result_json.as_deref(), Some("{}"));
            }
            other => panic!("expected Existing, got {other:?}"),
        }
        // Scope and namespace are part of the key.
        assert!(matches!(
            store
                .claim("agent.prompt", "agt-2", "m1", "hash-b", None, NOW)
                .unwrap(),
            ReceiptClaim::Claimed(_)
        ));
        assert!(matches!(
            store
                .claim("other", "agt-1", "m1", "hash-b", None, NOW)
                .unwrap(),
            ReceiptClaim::Claimed(_)
        ));
    }

    #[test]
    fn transitions_are_guarded_and_delete_only_admitted() {
        let store = ReceiptStore::open_in_memory().unwrap();
        store
            .claim("agent.prompt", "agt-1", "m1", "hash-a", None, NOW)
            .unwrap();
        // Cannot complete straight from admitted via the dispatching guard.
        assert!(!store
            .transition(
                "agent.prompt",
                "agt-1",
                "m1",
                &[ReceiptState::Dispatching],
                ReceiptState::Completed,
                None,
                NOW,
            )
            .unwrap());
        assert!(store
            .transition(
                "agent.prompt",
                "agt-1",
                "m1",
                &[ReceiptState::Admitted],
                ReceiptState::Dispatching,
                Some("{\"status\":\"dispatched\"}"),
                NOW,
            )
            .unwrap());
        // Dispatching rows are not rolled back.
        assert!(!store
            .delete_admitted("agent.prompt", "agt-1", "m1")
            .unwrap());
        assert!(store
            .transition(
                "agent.prompt",
                "agt-1",
                "m1",
                &[ReceiptState::Dispatching],
                ReceiptState::Completed,
                None,
                NOW,
            )
            .unwrap());
        let record = store.get("agent.prompt", "agt-1", "m1").unwrap().unwrap();
        assert_eq!(record.state, ReceiptState::Completed);
        assert_eq!(
            record.result_json.as_deref(),
            Some("{\"status\":\"dispatched\"}")
        );
        // An admitted claim can be rolled back and reclaimed.
        store
            .claim("agent.prompt", "agt-1", "m2", "hash-a", None, NOW)
            .unwrap();
        assert!(store
            .delete_admitted("agent.prompt", "agt-1", "m2")
            .unwrap());
        assert!(matches!(
            store
                .claim("agent.prompt", "agt-1", "m2", "hash-a", None, NOW)
                .unwrap(),
            ReceiptClaim::Claimed(_)
        ));
    }

    #[test]
    fn transition_many_is_all_or_none() {
        let store = ReceiptStore::open_in_memory().unwrap();
        for key in ["m1", "m2"] {
            store
                .claim("agent.prompt", "agt-1", key, "hash", None, NOW)
                .unwrap();
        }
        let batch = |second_from: ReceiptState| {
            vec![
                ReceiptTransition {
                    scope_id: "agt-1".into(),
                    key: "m1".into(),
                    from: vec![ReceiptState::Admitted],
                    to: ReceiptState::Dispatching,
                    result_json: Some("{\"status\":\"dispatched\",\"n\":1}".into()),
                },
                ReceiptTransition {
                    scope_id: "agt-1".into(),
                    key: "m2".into(),
                    from: vec![second_from],
                    to: ReceiptState::Dispatching,
                    result_json: Some("{\"status\":\"dispatched\",\"n\":2}".into()),
                },
            ]
        };
        // Second item in the wrong state: neither moves, and no
        // result_json is written for the first either.
        assert!(!store
            .transition_many("agent.prompt", &batch(ReceiptState::Dispatching), NOW)
            .unwrap());
        for key in ["m1", "m2"] {
            let record = store.get("agent.prompt", "agt-1", key).unwrap().unwrap();
            assert_eq!(record.state, ReceiptState::Admitted, "{key}");
            assert_eq!(record.result_json, None, "{key}");
        }
        // Both admissible: both move, per-item result preserved.
        assert!(store
            .transition_many("agent.prompt", &batch(ReceiptState::Admitted), NOW)
            .unwrap());
        let first = store.get("agent.prompt", "agt-1", "m1").unwrap().unwrap();
        let second = store.get("agent.prompt", "agt-1", "m2").unwrap().unwrap();
        assert_eq!(first.state, ReceiptState::Dispatching);
        assert_eq!(second.state, ReceiptState::Dispatching);
        assert!(first.result_json.as_deref().unwrap().contains("\"n\":1"));
        assert!(second.result_json.as_deref().unwrap().contains("\"n\":2"));
        // Empty batch trivially succeeds; a missing row fails
        // the whole batch.
        assert!(store.transition_many("agent.prompt", &[], NOW).unwrap());
        assert!(!store
            .transition_many(
                "agent.prompt",
                &[ReceiptTransition {
                    scope_id: "agt-1".into(),
                    key: "missing".into(),
                    from: vec![ReceiptState::Admitted],
                    to: ReceiptState::Dispatching,
                    result_json: None,
                }],
                NOW,
            )
            .unwrap());
    }

    #[test]
    fn delete_scope_removes_only_that_scope() {
        let store = ReceiptStore::open_in_memory().unwrap();
        for (namespace, scope, key) in [
            ("agent.prompt", "agt-1", "m1"),
            ("agent.prompt", "agt-1", "m2"),
            ("agent.prompt", "agt-2", "m1"),
            ("agent.create", "daemon", "k1"),
        ] {
            store
                .claim(namespace, scope, key, "hash", None, NOW)
                .unwrap();
        }
        // A completed row in the scope goes too (agent deleted).
        store
            .transition(
                "agent.prompt",
                "agt-1",
                "m1",
                &[ReceiptState::Admitted],
                ReceiptState::Completed,
                None,
                NOW,
            )
            .unwrap();
        assert_eq!(store.delete_scope("agent.prompt", "agt-1").unwrap(), 2);
        assert!(store.get("agent.prompt", "agt-1", "m1").unwrap().is_none());
        assert!(store.get("agent.prompt", "agt-1", "m2").unwrap().is_none());
        assert!(store.get("agent.prompt", "agt-2", "m1").unwrap().is_some());
        assert!(store.get("agent.create", "daemon", "k1").unwrap().is_some());
        assert_eq!(store.delete_scope("agent.prompt", "agt-1").unwrap(), 0);
    }

    #[test]
    fn list_namespace_returns_only_that_namespace_ordered() {
        let store = ReceiptStore::open_in_memory().unwrap();
        for (namespace, scope, key) in [
            ("agent.fork", "agt-2", "src"),
            ("agent.fork", "agt-1", "src"),
            ("agent.prompt", "agt-1", "m1"),
        ] {
            store
                .claim(namespace, scope, key, "hash", None, NOW)
                .unwrap();
        }
        let listed = store.list_namespace("agent.fork").unwrap();
        assert_eq!(
            listed
                .iter()
                .map(|r| (r.scope_id.as_str(), r.key.as_str()))
                .collect::<Vec<_>>(),
            vec![("agt-1", "src"), ("agt-2", "src")]
        );
        assert!(store.list_namespace("agent.create").unwrap().is_empty());
    }

    #[test]
    fn states_for_batches_across_chunks_aligned_with_keys() {
        let store = ReceiptStore::open_in_memory().unwrap();
        let states = [
            ReceiptState::Admitted,
            ReceiptState::Dispatching,
            ReceiptState::Completed,
        ];
        // 600 pairs crosses the 256-pair chunk bound twice.
        let mut keys: Vec<(String, String)> = Vec::new();
        for i in 0..600 {
            let scope = format!("agt-{}", i % 7);
            let key = format!("m{i}");
            store
                .claim_in_state(
                    "agent.prompt",
                    &scope,
                    &key,
                    "hash",
                    None,
                    NOW,
                    states[i % 3],
                )
                .unwrap();
            keys.push((scope, key));
        }
        // Same (scope, key) under another namespace must not leak in.
        store
            .claim_in_state(
                "other",
                &keys[0].0,
                &keys[0].1,
                "hash",
                None,
                NOW,
                ReceiptState::Completed,
            )
            .unwrap();
        // Query reversed, with a missing pair and a duplicate.
        let mut query: Vec<(String, String)> = keys.iter().rev().cloned().collect();
        query.push(("agt-0".into(), "missing".into()));
        query.push(keys[1].clone());
        let got = store.states_for("agent.prompt", &query).unwrap();
        assert_eq!(got.len(), query.len());
        for (i, state) in got[..600].iter().enumerate() {
            assert_eq!(*state, Some(states[(599 - i) % 3]), "pair {i}");
        }
        assert_eq!(got[600], None);
        assert_eq!(got[601], Some(states[1]));
        assert!(store.states_for("agent.prompt", &[]).unwrap().is_empty());

        // A corrupt state errors a batch that includes it, and
        // only that batch: excluding the row reads clean, which
        // is what the restore fallback relies on to isolate it.
        store
            .connection()
            .execute_batch("PRAGMA ignore_check_constraints = ON;")
            .unwrap();
        store
            .connection()
            .execute(
                "UPDATE agent_request_receipts SET state = 'bogus' \
                 WHERE namespace = 'agent.prompt' AND scope_id = ?1 AND key = ?2",
                params![keys[2].0, keys[2].1],
            )
            .unwrap();
        assert!(store
            .states_for("agent.prompt", std::slice::from_ref(&keys[2]))
            .is_err());
        assert_eq!(
            store
                .states_for("agent.prompt", std::slice::from_ref(&keys[3]))
                .unwrap(),
            vec![Some(states[0])]
        );
    }

    const OLD: &str = "2026-11-01T00:00:00.000Z";
    const CUTOFF: &str = "2026-12-13T00:00:00.000Z";
    const SWEPT: [&str; 3] = ["agent.prompt", "agent.create", "workspace.create"];

    fn seed_completed(store: &ReceiptStore, namespace: &str, scope: &str, key: &str, at: &str) {
        store
            .claim_in_state(
                namespace,
                scope,
                key,
                "hash",
                Some("{}"),
                at,
                ReceiptState::Completed,
            )
            .unwrap();
    }

    #[test]
    fn sweep_deletes_only_completed_past_ttl_in_swept_namespaces() {
        let store = ReceiptStore::open_in_memory().unwrap();
        // Eligible: completed, past cutoff, swept namespaces.
        seed_completed(&store, "agent.prompt", "agt-1", "old-prompt", OLD);
        seed_completed(&store, "agent.create", "daemon", "old-create", OLD);
        seed_completed(&store, "workspace.create", "daemon", "old-ws", OLD);
        // Retained: completed but younger than the cutoff.
        seed_completed(&store, "agent.prompt", "agt-1", "young", NOW);
        // Retained: in-flight states however old.
        store
            .claim_in_state(
                "agent.prompt",
                "agt-1",
                "old-admitted",
                "hash",
                None,
                OLD,
                ReceiptState::Admitted,
            )
            .unwrap();
        store
            .claim_in_state(
                "agent.prompt",
                "agt-1",
                "old-dispatching",
                "hash",
                None,
                OLD,
                ReceiptState::Dispatching,
            )
            .unwrap();
        // Retained: the fork journal is not a swept namespace.
        seed_completed(&store, "agent.fork", "agt-1", "old-fork", OLD);

        let deleted = store
            .sweep_completed_batch(&SWEPT, CUTOFF, RECEIPT_SWEEP_BATCH)
            .unwrap();
        assert_eq!(deleted, 3);
        for (namespace, scope, key) in [
            ("agent.prompt", "agt-1", "old-prompt"),
            ("agent.create", "daemon", "old-create"),
            ("workspace.create", "daemon", "old-ws"),
        ] {
            assert!(
                store.get(namespace, scope, key).unwrap().is_none(),
                "{namespace}/{key} should be swept"
            );
        }
        for (namespace, scope, key) in [
            ("agent.prompt", "agt-1", "young"),
            ("agent.prompt", "agt-1", "old-admitted"),
            ("agent.prompt", "agt-1", "old-dispatching"),
            ("agent.fork", "agt-1", "old-fork"),
        ] {
            assert!(
                store.get(namespace, scope, key).unwrap().is_some(),
                "{namespace}/{key} must be retained"
            );
        }
        // A swept key is reusable: claiming it again owns dispatch.
        assert!(matches!(
            store
                .claim("agent.create", "daemon", "old-create", "hash", None, NOW)
                .unwrap(),
            ReceiptClaim::Claimed(_)
        ));
        // A retained completed key still answers as the existing row.
        assert!(matches!(
            store
                .claim("agent.prompt", "agt-1", "young", "hash", None, NOW)
                .unwrap(),
            ReceiptClaim::Existing(_)
        ));
        // Sweeping again is a no-op.
        assert_eq!(
            store
                .sweep_completed_batch(&SWEPT, CUTOFF, RECEIPT_SWEEP_BATCH)
                .unwrap(),
            0
        );
    }

    #[test]
    fn sweep_batch_bound_deletes_oldest_first_and_continues() {
        let store = ReceiptStore::open_in_memory().unwrap();
        for i in 0..5 {
            seed_completed(
                &store,
                "agent.prompt",
                "agt-1",
                &format!("m{i}"),
                &format!("2026-11-0{}T00:00:00.000Z", i + 1),
            );
        }
        // Batch of 2: two oldest go, the rest stay for the
        // next batch.
        assert_eq!(store.sweep_completed_batch(&SWEPT, CUTOFF, 2).unwrap(), 2);
        assert!(store.get("agent.prompt", "agt-1", "m0").unwrap().is_none());
        assert!(store.get("agent.prompt", "agt-1", "m1").unwrap().is_none());
        assert!(store.get("agent.prompt", "agt-1", "m2").unwrap().is_some());
        assert_eq!(store.sweep_completed_batch(&SWEPT, CUTOFF, 2).unwrap(), 2);
        assert_eq!(store.sweep_completed_batch(&SWEPT, CUTOFF, 2).unwrap(), 1);
        assert_eq!(store.sweep_completed_batch(&SWEPT, CUTOFF, 2).unwrap(), 0);
        // An empty namespace list sweeps nothing.
        seed_completed(&store, "agent.prompt", "agt-1", "m9", OLD);
        assert_eq!(store.sweep_completed_batch(&[], CUTOFF, 2).unwrap(), 0);
        assert!(store.get("agent.prompt", "agt-1", "m9").unwrap().is_some());
    }

    #[test]
    fn namespace_scopes_batch_pages_by_keyset_cursor() {
        let store = ReceiptStore::open_in_memory().unwrap();
        // Out-of-order scopes, one scope with two keys (listed
        // once), and a foreign namespace that never appears.
        for (scope, key) in [
            ("agt-c", "k1"),
            ("agt-a", "k1"),
            ("agt-b", "k1"),
            ("agt-b", "k2"),
            ("agt-d", "k1"),
        ] {
            seed_completed(&store, "agent.fork", scope, key, NOW);
        }
        seed_completed(&store, "agent.prompt", "agt-a", "k1", NOW);

        let page1 = store
            .list_namespace_scopes_batch("agent.fork", None, 2)
            .unwrap();
        assert_eq!(page1, ["agt-a", "agt-b"]);
        // Deleting a listed scope mid-paging does not shift the
        // keyset window (OFFSET would skip agt-c here).
        store.delete_scope("agent.fork", "agt-a").unwrap();
        let page2 = store
            .list_namespace_scopes_batch("agent.fork", page1.last().map(String::as_str), 2)
            .unwrap();
        assert_eq!(page2, ["agt-c", "agt-d"]);
        // Cursor past the end and a zero limit both page empty;
        // a cursor naming a since-deleted scope still advances.
        assert!(store
            .list_namespace_scopes_batch("agent.fork", Some("agt-d"), 2)
            .unwrap()
            .is_empty());
        assert!(store
            .list_namespace_scopes_batch("agent.fork", None, 0)
            .unwrap()
            .is_empty());
        assert_eq!(
            store
                .list_namespace_scopes_batch("agent.fork", Some("agt-a"), 10)
                .unwrap(),
            ["agt-b", "agt-c", "agt-d"]
        );
    }

    #[test]
    fn receipts_schema_has_state_updated_at_index() {
        let store = ReceiptStore::open_in_memory().unwrap();
        let index_sql: Option<String> = store
            .connection()
            .query_row(
                "SELECT sql FROM sqlite_master \
                 WHERE type = 'index' AND tbl_name = 'agent_request_receipts' \
                   AND sql LIKE '%state%updated_at%'",
                [],
                |row| row.get(0),
            )
            .optional()
            .unwrap();
        assert!(
            index_sql.is_some(),
            "sweep needs a (state, updated_at) index, found none"
        );
    }
}
