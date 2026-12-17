//! Port of `packages/server/src/server/agent/timeline/internal/sqlite-backend.ts`.
//!
//! Byte-compatible `timeline` schema (v1+v2) on the same `paseo.db`, same
//! `schema_versions` row (`module='timeline', version=2, min_reader_version=2`).
//! Opaque timeline rows/items are stored as JSON text; streamed assistant/reasoning
//! text chunks live in `timeline_text` as JSON strings (matching TS's NUL/surrogate
//! safety). No napi binding: stateful IO exercised by Rust contract tests.

use rusqlite::{
    params, Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior,
};
use serde_json::{json, Value};
use std::path::Path;

use agents_timeline::timeline_projection::{
    coalesce_timeline_retirements, fold_timeline_row, select_projected_entries_after,
    TimelineProjection,
};

pub const DEFAULT_TIMELINE_FETCH_LIMIT: i64 = 200;

const SCHEMA_V1: &str = "
CREATE TABLE IF NOT EXISTS timeline_scopes (
  id INTEGER PRIMARY KEY,
  agent_id TEXT NOT NULL,
  subagent_id TEXT,
  epoch TEXT NOT NULL,
  next_seq INTEGER NOT NULL,
  min_seq INTEGER NOT NULL,
  active_count INTEGER NOT NULL,
  active_max_seq_end INTEGER NOT NULL,
  retirement_count INTEGER NOT NULL,
  rewind TEXT,
  descriptor TEXT,
  child_retired INTEGER NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX IF NOT EXISTS timeline_scopes_root ON timeline_scopes (agent_id) WHERE subagent_id IS NULL;
CREATE UNIQUE INDEX IF NOT EXISTS timeline_scopes_child ON timeline_scopes (agent_id, subagent_id)
  WHERE subagent_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS timeline_rows (
  scope_id INTEGER NOT NULL REFERENCES timeline_scopes (id) ON DELETE CASCADE,
  seq_start INTEGER NOT NULL,
  seq_end INTEGER NOT NULL,
  retired_by INTEGER,
  span_start INTEGER NOT NULL,
  identity TEXT,
  identity_live INTEGER NOT NULL,
  turn_id TEXT,
  turn_trigger INTEGER NOT NULL,
  item_type TEXT NOT NULL,
  client_message_id TEXT,
  row TEXT NOT NULL,
  PRIMARY KEY (scope_id, seq_start)
);
CREATE INDEX IF NOT EXISTS timeline_rows_active ON timeline_rows (scope_id, seq_start) WHERE retired_by IS NULL;
CREATE INDEX IF NOT EXISTS timeline_rows_span ON timeline_rows (scope_id, seq_start)
  WHERE retired_by IS NULL AND span_start = 1;
CREATE INDEX IF NOT EXISTS timeline_rows_identity ON timeline_rows (scope_id, identity) WHERE identity_live = 1;
CREATE INDEX IF NOT EXISTS timeline_rows_turn ON timeline_rows (scope_id, turn_id, seq_start)
  WHERE retired_by IS NULL AND turn_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS timeline_rows_type ON timeline_rows (scope_id, item_type, seq_start)
  WHERE retired_by IS NULL;
CREATE INDEX IF NOT EXISTS timeline_rows_client_message ON timeline_rows (scope_id, client_message_id)
  WHERE client_message_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS timeline_rows_retired ON timeline_rows (scope_id, retired_by, seq_start)
  WHERE retired_by IS NOT NULL;

CREATE TABLE IF NOT EXISTS timeline_text (
  scope_id INTEGER NOT NULL REFERENCES timeline_scopes (id) ON DELETE CASCADE,
  seq_start INTEGER NOT NULL,
  seq INTEGER NOT NULL,
  text_json TEXT NOT NULL,
  PRIMARY KEY (scope_id, seq_start, seq)
);

CREATE TABLE IF NOT EXISTS timeline_source_ranges (
  scope_id INTEGER NOT NULL REFERENCES timeline_scopes (id) ON DELETE CASCADE,
  start_seq INTEGER NOT NULL,
  end_seq INTEGER NOT NULL,
  row_seq_start INTEGER,
  PRIMARY KEY (scope_id, start_seq)
);

CREATE TABLE IF NOT EXISTS timeline_retirements (
  scope_id INTEGER NOT NULL REFERENCES timeline_scopes (id) ON DELETE CASCADE,
  seq INTEGER NOT NULL,
  retire_from_seq INTEGER NOT NULL,
  PRIMARY KEY (scope_id, seq)
);

CREATE TABLE IF NOT EXISTS timeline_retired_keys (
  scope_id INTEGER NOT NULL REFERENCES timeline_scopes (id) ON DELETE CASCADE,
  kind TEXT NOT NULL,
  key TEXT NOT NULL,
  PRIMARY KEY (scope_id, kind, key)
);
";

const SCOPE_COLUMNS: &str = "id, epoch, next_seq, min_seq, active_count, active_max_seq_end, retirement_count, rewind, provider_switch, active_segment_start_seq, descriptor, child_retired";
const SHAPE_COLUMNS: &str = "seq_start, turn_id, turn_trigger, item_type";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TimelineScope {
    pub agent_id: String,
    pub subagent_id: Option<String>,
}

impl TimelineScope {
    pub fn root(agent_id: impl Into<String>) -> Self {
        Self {
            agent_id: agent_id.into(),
            subagent_id: None,
        }
    }
    pub fn child(agent_id: impl Into<String>, subagent_id: impl Into<String>) -> Self {
        Self {
            agent_id: agent_id.into(),
            subagent_id: Some(subagent_id.into()),
        }
    }
}

/// One timeline entry as committed. Same shape as the source-row
/// input; the alias keeps one definition for both.
pub use agents_timeline::source_row::TimelineEntryInput as TimelineEntry;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct TimelineSeed {
    pub entries: Vec<TimelineEntry>,
    pub rows: Vec<Value>,
    pub next_seq: Option<i64>,
    pub epoch: Option<String>,
    pub timestamp: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TimelineHead {
    pub epoch: String,
    pub seq: i64,
    pub min_seq: i64,
    pub next_seq: i64,
    pub size: i64,
    pub retirement_count: i64,
    pub active_segment_start_seq: i64,
    pub rewind: Option<Value>,
    pub provider_switch: Option<Value>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TimelineChild {
    pub subagent_id: String,
    pub descriptor: Option<Value>,
    pub retired: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct AppendResult {
    pub rows: Vec<Value>,
    pub head: TimelineHead,
}

#[derive(Clone, Debug, PartialEq)]
pub struct CommitProviderSwitchResult {
    pub row: Value,
    pub head: TimelineHead,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RetireResult {
    pub retirement: Value,
    pub retired_rows: Vec<Value>,
    pub retired_child_ids: Vec<String>,
    pub head: TimelineHead,
}

#[derive(Debug)]
pub enum TimelineError {
    Sqlite(rusqlite::Error),
    UnknownTimeline(String),
    Message(String),
}

impl std::fmt::Display for TimelineError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TimelineError::Sqlite(e) => write!(f, "{e}"),
            TimelineError::UnknownTimeline(s) => write!(f, "{s}"),
            TimelineError::Message(s) => write!(f, "{s}"),
        }
    }
}

impl std::error::Error for TimelineError {}

impl From<rusqlite::Error> for TimelineError {
    fn from(value: rusqlite::Error) -> Self {
        TimelineError::Sqlite(value)
    }
}

type Result<T> = std::result::Result<T, TimelineError>;

/// Checked seq/counter advance: a stored counter at `i64::MAX`
/// (corrupt or hostile DB) must fail the transaction closed
/// instead of wrapping to a negative seq that reuses old
/// positions or panicking in debug builds.
fn checked_inc(what: &str, value: i64) -> Result<i64> {
    value.checked_add(1).ok_or_else(|| {
        TimelineError::Message(format!(
            "timeline {what} exhausted (stored counter at i64::MAX); refusing to wrap"
        ))
    })
}

#[derive(Clone, Debug)]
struct ScopeRecord {
    id: i64,
    epoch: String,
    next_seq: i64,
    min_seq: i64,
    active_count: i64,
    active_max_seq_end: i64,
    retirement_count: i64,
    rewind: Option<String>,
    provider_switch: Option<String>,
    active_segment_start_seq: i64,
    descriptor: Option<String>,
    child_retired: i64,
}

#[derive(Clone, Debug)]
struct RowRecord {
    row: String,
}

#[derive(Clone, Debug)]
struct RowShape {
    seq_start: i64,
    turn_id: Option<String>,
    turn_trigger: i64,
    item_type: String,
}

#[derive(Clone, Debug)]
struct SourceRangeRecord {
    start_seq: i64,
    end_seq: i64,
    row_seq_start: Option<i64>,
}

#[derive(Clone, Debug)]
struct RetirementRecord {
    seq: i64,
    retire_from_seq: i64,
}

pub struct SqliteTimelineBackend {
    conn: Connection,
}

impl SqliteTimelineBackend {
    pub fn open(path: &Path) -> Result<Self> {
        let conn = Connection::open(path)?;
        Self::setup(&conn)?;
        Ok(Self { conn })
    }

    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        Self::setup(&conn)?;
        Ok(Self { conn })
    }

    /// Open an existing database read-only: no file creation, no
    /// schema migration, no WAL/journal pragmas that write. The
    /// caller checks existence; a missing file or a schema this
    /// reader cannot read is an error, never a migration trigger.
    pub fn open_read_only(path: &Path) -> Result<Self> {
        let conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.busy_timeout(std::time::Duration::from_millis(5000))?;
        conn.pragma_update(None, "query_only", "ON")?;
        let min_reader: Option<i64> = conn
            .query_row(
                "SELECT min_reader_version FROM schema_versions WHERE module = ?1",
                params!["timeline"],
                |row| row.get(0),
            )
            .optional()?;
        if min_reader.is_some_and(|v| v > 2) {
            return Err(TimelineError::Message(format!(
                "timeline schema min_reader_version {} is newer than supported (2)",
                min_reader.unwrap()
            )));
        }
        Ok(Self { conn })
    }

    pub fn from_connection(conn: Connection) -> Self {
        Self { conn }
    }

    pub fn connection(&self) -> &Connection {
        &self.conn
    }

    fn setup(conn: &Connection) -> Result<()> {
        crate::apply_writer_pragmas(conn)?;
        // One IMMEDIATE transaction for check -> DDL -> stamp: a crash
        // mid-migration must not leave partial DDL with the old version
        // stamp (the next open would re-run DDL and brick the DB), and
        // two processes first-opening the same file serialize here.
        let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS schema_versions (
               module TEXT PRIMARY KEY, version INTEGER NOT NULL, min_reader_version INTEGER NOT NULL
             )",
        )?;
        let stored: Option<(i64, i64)> = tx
            .query_row(
                "SELECT version, min_reader_version FROM schema_versions WHERE module = ?1",
                params!["timeline"],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let (mut version, mut min_reader) = stored.unwrap_or((0, 0));
        // Refuse a newer schema before mutating anything.
        if min_reader > 2 {
            return Err(TimelineError::Message(format!(
                "timeline schema min_reader_version {min_reader} is newer than supported (2)"
            )));
        }
        if version == 0 {
            tx.execute_batch(SCHEMA_V1)?;
            version = 1;
            min_reader = 1;
        }
        if version == 1 {
            // Column-checked so a DB left partial by the old
            // non-transactional migration self-heals instead of
            // failing on duplicate column forever.
            let mut stmt = tx.prepare("PRAGMA table_info(timeline_scopes)")?;
            let columns: Vec<String> = stmt
                .query_map([], |row| row.get::<_, String>(1))?
                .collect::<std::result::Result<_, _>>()?;
            drop(stmt);
            if !columns.iter().any(|c| c == "provider_switch") {
                tx.execute_batch("ALTER TABLE timeline_scopes ADD COLUMN provider_switch TEXT")?;
            }
            if !columns.iter().any(|c| c == "active_segment_start_seq") {
                tx.execute_batch(
                    "ALTER TABLE timeline_scopes ADD COLUMN active_segment_start_seq INTEGER NOT NULL DEFAULT 0",
                )?;
            }
            version = 2;
            min_reader = 2;
        }
        tx.execute(
            "INSERT INTO schema_versions (module, version, min_reader_version) VALUES (?1, ?2, ?3)
             ON CONFLICT(module) DO UPDATE SET version = excluded.version, min_reader_version = excluded.min_reader_version",
            params!["timeline", version, min_reader],
        )?;
        tx.commit()?;
        Ok(())
    }

    fn begin(&self) -> Result<Transaction<'_>> {
        // IMMEDIATE, not DEFERRED: every caller mutates, and a
        // deferred read-then-write upgrade can fail with
        // SQLITE_BUSY_SNAPSHOT under a concurrent writer even
        // with a busy timeout — the write would be lost after
        // the caller already read its decision state.
        Ok(Transaction::new_unchecked(
            &self.conn,
            TransactionBehavior::Immediate,
        )?)
    }

    pub fn create(&self, scope: &TimelineScope, seed: TimelineSeed) -> Result<TimelineHead> {
        let tx = self.begin()?;
        let head = describe(&create_scope(&tx, scope, seed)?)?;
        tx.commit()?;
        Ok(head)
    }

    pub fn delete(&self, scope: &TimelineScope) -> Result<()> {
        let tx = self.begin()?;
        if scope.subagent_id.is_none() {
            tx.execute(
                "DELETE FROM timeline_scopes WHERE agent_id = ?1",
                params![scope.agent_id],
            )?;
        } else {
            tx.execute(
                "DELETE FROM timeline_scopes WHERE agent_id = ?1 AND subagent_id = ?2",
                params![scope.agent_id, scope.subagent_id],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn head(&self, scope: &TimelineScope) -> Result<Option<TimelineHead>> {
        find_scope(&self.conn, scope)?
            .map(|r| describe(&r))
            .transpose()
    }

    pub fn append(&self, scope: &TimelineScope, entries: &[TimelineEntry]) -> Result<AppendResult> {
        let tx = self.begin()?;
        let mut record = require_scope(&tx, scope)?;
        let timestamp = now_iso();
        let mut rows = Vec::with_capacity(entries.len());
        for entry in entries {
            let row = agents_timeline::source_row::build_source_row_json(
                entry,
                record.next_seq,
                &timestamp,
            );
            fold_source_row(&tx, &mut record, &row)?;
            let seq = row
                .get("seq")
                .and_then(Value::as_i64)
                .unwrap_or(record.next_seq);
            record.next_seq = checked_inc("next_seq", seq)?;
            if record.min_seq == 0 {
                record.min_seq = seq;
            }
            rows.push(row);
        }
        save_scope_counters(&tx, &record)?;
        let head = describe(&record)?;
        tx.commit()?;
        Ok(AppendResult { rows, head })
    }

    pub fn is_retired(&self, scope: &TimelineScope, entry: &TimelineEntry) -> Result<bool> {
        let record = require_scope(&self.conn, scope)?;
        if let Some(turn_id) = entry.turn_id.as_deref() {
            if has_retired_key(&self.conn, record.id, "turn", turn_id)? {
                return Ok(true);
            }
        }
        let identity = agents_timeline::timeline_identity::timeline_item_identity(&entry.item);
        let Some(identity) = identity else {
            return Ok(false);
        };
        if find_identity_row(&self.conn, record.id, &identity)?.is_some() {
            return Ok(false);
        }
        has_retired_key(&self.conn, record.id, "identity", &identity)
    }

    pub fn prompt_rows(&self, scope: &TimelineScope) -> Result<Vec<Value>> {
        let record = require_scope(&self.conn, scope)?;
        let mut stmt = self.conn.prepare(
            "SELECT row FROM timeline_rows WHERE scope_id = ? AND retired_by IS NULL AND item_type = 'user_message' ORDER BY seq_start",
        )?;
        let rows = stmt.query_map(params![record.id], |row| Ok(RowRecord { row: row.get(0)? }))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(parse_row(&row?)?);
        }
        Ok(out)
    }

    pub fn set_rewind(&self, scope: &TimelineScope, rewind: Option<Value>) -> Result<TimelineHead> {
        let tx = self.begin()?;
        let mut record = require_scope(&tx, scope)?;
        record.rewind = rewind.as_ref().map(json_string);
        tx.execute(
            "UPDATE timeline_scopes SET rewind = ?1 WHERE id = ?2",
            params![record.rewind, record.id],
        )?;
        let head = describe(&record)?;
        tx.commit()?;
        Ok(head)
    }

    pub fn set_provider_switch(
        &self,
        scope: &TimelineScope,
        provider_switch: Option<Value>,
    ) -> Result<TimelineHead> {
        let tx = self.begin()?;
        let mut record = require_scope(&tx, scope)?;
        record.provider_switch = provider_switch.as_ref().map(json_string);
        tx.execute(
            "UPDATE timeline_scopes SET provider_switch = ?1 WHERE id = ?2",
            params![record.provider_switch, record.id],
        )?;
        let head = describe(&record)?;
        tx.commit()?;
        Ok(head)
    }

    pub fn commit_provider_switch(
        &self,
        scope: &TimelineScope,
        marker_entry: &TimelineEntry,
        next_intent: Option<Value>,
    ) -> Result<CommitProviderSwitchResult> {
        let tx = self.begin()?;
        let mut record = require_scope(&tx, scope)?;
        let timestamp = now_iso();
        let row = agents_timeline::source_row::build_source_row_json(
            marker_entry,
            record.next_seq,
            &timestamp,
        );
        fold_source_row(&tx, &mut record, &row)?;
        let seq = row
            .get("seq")
            .and_then(Value::as_i64)
            .unwrap_or(record.next_seq);
        record.next_seq = checked_inc("next_seq", seq)?;
        if record.min_seq == 0 {
            record.min_seq = seq;
        }
        record.provider_switch = next_intent.map(|mut intent| {
            if let Some(obj) = intent.as_object_mut() {
                obj.insert("markerSeq".to_string(), json!(seq));
            }
            json_string(&intent)
        });
        save_scope_counters(&tx, &record)?;
        tx.execute(
            "UPDATE timeline_scopes SET provider_switch = ?1 WHERE id = ?2",
            params![record.provider_switch, record.id],
        )?;
        let head = describe(&record)?;
        tx.commit()?;
        Ok(CommitProviderSwitchResult { row, head })
    }

    pub fn retire(
        &self,
        scope: &TimelineScope,
        retire_from_seq: i64,
        retired_child_ids: &[String],
    ) -> Result<RetireResult> {
        let tx = self.begin()?;
        let mut record = require_scope(&tx, scope)?;
        let retirement = json!({ "seq": record.next_seq, "retireFromSeq": retire_from_seq });
        let retired_rows = read_active_rows(&tx, record.id, Some(retire_from_seq), None)?;
        tx.execute(
            "UPDATE timeline_rows SET retired_by = ?1, identity_live = 0 WHERE scope_id = ?2 AND retired_by IS NULL AND seq_start >= ?3",
            params![record.next_seq, record.id, retire_from_seq],
        )?;
        for row in &retired_rows {
            if row
                .get("item")
                .and_then(|i| i.get("type"))
                .and_then(Value::as_str)
                == Some("tool_call")
            {
                if let Some(call_id) = row
                    .get("item")
                    .and_then(|i| i.get("callId"))
                    .and_then(Value::as_str)
                {
                    add_retired_key(&tx, record.id, "identity", call_id)?;
                }
            }
            if let Some(turn_id) = row.get("turnId").and_then(Value::as_str) {
                if !has_active_turn(&tx, record.id, turn_id, record.active_segment_start_seq)? {
                    add_retired_key(&tx, record.id, "turn", turn_id)?;
                }
            }
        }
        tx.execute(
            "UPDATE timeline_source_ranges SET row_seq_start = NULL WHERE scope_id = ?1 AND start_seq >= ?2 AND row_seq_start >= ?3",
            params![record.id, retire_from_seq, retire_from_seq],
        )?;
        tx.execute(
            "INSERT INTO timeline_source_ranges (scope_id, start_seq, end_seq, row_seq_start) VALUES (?1, ?2, ?3, NULL)",
            params![record.id, record.next_seq, record.next_seq],
        )?;
        tx.execute(
            "INSERT INTO timeline_retirements (scope_id, seq, retire_from_seq) VALUES (?1, ?2, ?3)",
            params![record.id, record.next_seq, retire_from_seq],
        )?;
        for subagent_id in retired_child_ids {
            tx.execute(
                "UPDATE timeline_scopes SET child_retired = 1 WHERE agent_id = ?1 AND subagent_id = ?2",
                params![scope.agent_id, subagent_id],
            )?;
        }
        let retirement_seq = record.next_seq;
        record.next_seq = checked_inc("next_seq", record.next_seq)?;
        if record.min_seq == 0 {
            record.min_seq = retirement_seq;
        }
        record.retirement_count = checked_inc("retirement_count", record.retirement_count)?;
        record.active_count = record
            .active_count
            .checked_sub(retired_rows.len() as i64)
            .ok_or_else(|| {
                TimelineError::Message(
                    "timeline active_count underflow; refusing to wrap".to_string(),
                )
            })?;
        record.active_max_seq_end = active_max_seq_end(&tx, record.id)?;
        record.rewind = None;
        save_scope_counters(&tx, &record)?;
        tx.execute(
            "UPDATE timeline_scopes SET rewind = NULL WHERE id = ?1",
            params![record.id],
        )?;
        let head = describe(&record)?;
        tx.commit()?;
        Ok(RetireResult {
            retirement,
            retired_rows,
            retired_child_ids: retired_child_ids.to_vec(),
            head,
        })
    }

    pub fn children(&self, agent_id: &str) -> Result<Vec<TimelineChild>> {
        list_children(&self.conn, agent_id)
    }

    pub fn child(&self, scope: &TimelineScope) -> Result<Option<TimelineChild>> {
        let Some(subagent_id) = scope.subagent_id.as_deref() else {
            return Ok(None);
        };
        find_scope(&self.conn, scope)?
            .map(|record| to_child(subagent_id, &record))
            .transpose()
    }

    pub fn set_child(&self, scope: &TimelineScope, descriptor: Value) -> Result<()> {
        let tx = self.begin()?;
        let record = match find_scope(&tx, scope)? {
            Some(record) => record,
            None => create_scope(&tx, scope, TimelineSeed::default())?,
        };
        tx.execute(
            "UPDATE timeline_scopes SET descriptor = ?1 WHERE id = ?2",
            params![json_string(&descriptor), record.id],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn attach_provider_message_id(
        &self,
        scope: &TimelineScope,
        client_message_id: &str,
        provider_message_id: &str,
        provider_prompt_text: Option<&str>,
    ) -> Result<Option<Value>> {
        let tx = self.begin()?;
        let scope_id = require_scope(&tx, scope)?.id;
        let Some(record) = find_submitted_prompt_record(&tx, scope_id, client_message_id)? else {
            tx.commit()?;
            return Ok(None);
        };
        let mut row = parse_row(&record)?;
        if let Some(obj) = row.as_object_mut() {
            obj.insert("providerMessageId".to_string(), json!(provider_message_id));
            if let Some(text) = provider_prompt_text {
                obj.insert("providerPromptText".to_string(), json!(text));
            }
        }
        save_row(&tx, scope_id, &row)?;
        tx.commit()?;
        Ok(Some(row))
    }

    pub fn stamp_turn_metrics(
        &self,
        scope: &TimelineScope,
        metrics: &Value,
        turn_id: Option<&str>,
    ) -> Result<Option<Value>> {
        let tx = self.begin()?;
        let record = require_scope(&tx, scope)?;
        let Some(footer) =
            turn_footer_seq(&tx, record.id, turn_id, record.active_segment_start_seq)?
        else {
            tx.commit()?;
            return Ok(None);
        };
        let row_record: RowRecord = tx.query_row(
            "SELECT row FROM timeline_rows WHERE scope_id = ?1 AND seq_start = ?2",
            params![record.id, footer],
            |row| Ok(RowRecord { row: row.get(0)? }),
        )?;
        let mut row = parse_row(&row_record)?;
        if let Some(obj) = row.as_object_mut() {
            obj.insert("turnMetrics".to_string(), metrics.clone());
        }
        save_row(&tx, record.id, &row)?;
        let out = with_text(&tx, record.id, row)?;
        tx.commit()?;
        Ok(Some(out))
    }

    pub fn find_submitted_prompt(
        &self,
        scope: &TimelineScope,
        client_message_id: &str,
    ) -> Result<Option<Value>> {
        let record = require_scope(&self.conn, scope)?;
        match find_submitted_prompt_record(&self.conn, record.id, client_message_id)? {
            Some(record) => Ok(Some(parse_row(&record)?)),
            None => Ok(None),
        }
    }

    pub fn fetch(&self, scope: &TimelineScope, options: Value) -> Result<Value> {
        let record = require_scope(&self.conn, scope)?;
        let direction = options
            .get("direction")
            .and_then(Value::as_str)
            .unwrap_or("tail")
            .to_string();
        let cursor = options.get("cursor");
        let has_rows = record.min_seq != 0;
        let max_seq = record.next_seq.saturating_sub(1);
        let stale_cursor = match cursor {
            Some(cursor) => {
                let epoch_mismatch =
                    cursor.get("epoch").and_then(Value::as_str) != Some(record.epoch.as_str());
                let retirement_mismatch =
                    match cursor.get("retirementCount").and_then(Value::as_i64) {
                        Some(count) => count != record.retirement_count,
                        None => false,
                    };
                epoch_mismatch || retirement_mismatch
            }
            None => false,
        };
        let gap = if !stale_cursor && direction == "after" {
            match cursor.and_then(|c| c.get("seq").and_then(Value::as_i64)) {
                Some(cursor_seq) => {
                    (has_rows && cursor_seq < record.min_seq.saturating_sub(1))
                        || cursor_seq > max_seq
                }
                None => false,
            }
        } else {
            false
        };
        let reset = stale_cursor || gap;
        let page_options = json!({
            "bounds": { "minSeq": record.min_seq, "maxSeq": max_seq, "nextSeq": record.next_seq },
            "direction": if reset { "tail" } else { direction.as_str() },
            "cursorSeq": cursor.and_then(|c| c.get("seq")).cloned().unwrap_or(Value::Null),
            "limit": options.get("limit").cloned().unwrap_or(json!(DEFAULT_TIMELINE_FETCH_LIMIT)),
            "wholeTurns": options.get("wholeTurns").cloned().unwrap_or(Value::Null),
        });
        let page = {
            let selection = StoredPageSelection {
                sql: &self.conn,
                record: &record,
            };
            selection.select(&page_options)?
        };
        let limit_rows: Vec<Value> = page
            .get("entries")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let rows: Vec<Value> = limit_rows
            .into_iter()
            .map(|entry| {
                let mut row = entry.as_object().cloned().unwrap_or_default();
                if let Some(seq_end) = row.get("seqEnd").cloned() {
                    // TS: Object.assign({seq: entry.seqEnd}, entry, {item: limited})
                    // Key order: seq first, then entry keys overwrite it, then item.
                    // JSON object equality in tests is order-insensitive for our purposes;
                    // keep seq = seqEnd when absent (entries never carry seq in stored proj).
                    row.entry("seq").or_insert(seq_end);
                }
                Value::Object(row)
            })
            .collect();
        Ok(json!({
            "epoch": record.epoch,
            "direction": direction,
            "reset": reset,
            "staleCursor": stale_cursor,
            "gap": gap,
            "window": { "minSeq": record.min_seq, "maxSeq": max_seq, "nextSeq": record.next_seq },
            "hasOlder": page.get("hasOlder").cloned().unwrap_or(json!(false)),
            "hasNewer": page.get("hasNewer").cloned().unwrap_or(json!(false)),
            "startSeq": page.get("startSeq").cloned().unwrap_or(Value::Null),
            "endSeq": page.get("endSeq").cloned().unwrap_or(Value::Null),
            "rows": rows,
            "retirements": page.get("retirements").cloned().unwrap_or(json!([])),
            "retirementCount": record.retirement_count,
            "activeSegmentStartSeq": record.active_segment_start_seq,
        }))
    }

    pub fn read_rows(&self, scope: &TimelineScope) -> Result<Vec<Value>> {
        let record = require_scope(&self.conn, scope)?;
        read_active_rows(&self.conn, record.id, None, None)
    }

    pub fn last_item(&self, scope: &TimelineScope) -> Result<Option<Value>> {
        let record = require_scope(&self.conn, scope)?;
        let Some(last) = last_source_range(&self.conn, record.id)? else {
            return Ok(None);
        };
        if last.end_seq != record.next_seq.saturating_sub(1) {
            return Ok(None);
        }
        let Some(row_seq_start) = last.row_seq_start else {
            return Ok(None);
        };
        let row = read_row(&self.conn, record.id, row_seq_start)?;
        Ok(row.get("item").cloned())
    }

    pub fn last_assistant_message(&self, scope: &TimelineScope) -> Result<Option<String>> {
        let record = require_scope(&self.conn, scope)?;
        let last_seq_start: Option<i64> = self
            .conn
            .query_row(
                "SELECT seq_start FROM timeline_rows WHERE scope_id = ? AND retired_by IS NULL AND item_type = 'assistant_message' ORDER BY seq_start DESC LIMIT 1",
                params![record.id],
                |row| row.get(0),
            )
            .optional()?;
        let Some(last_seq_start) = last_seq_start else {
            return Ok(None);
        };
        let mut stmt = self.conn.prepare(
            "SELECT item_type, row FROM timeline_rows WHERE scope_id = ? AND retired_by IS NULL AND seq_start <= ? ORDER BY seq_start DESC",
        )?;
        let records = stmt.query_map(params![record.id, last_seq_start], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        let mut rows: Vec<Value> = Vec::new();
        for record_row in records {
            let (item_type_str, row_json) = record_row?;
            if item_type_str != "assistant_message" && item_type_str != "notification" {
                break;
            }
            let parsed: Value = parse_row_json(&row_json)?;
            rows.push(with_text(&self.conn, record.id, parsed)?);
        }
        // rows are newest-first; readLastAssistantMessage expects that order.
        Ok(last_assistant_message_from_rows(&rows))
    }

    pub fn retired_rows(&self, scope: &TimelineScope) -> Result<Vec<Value>> {
        let record = require_scope(&self.conn, scope)?;
        let mut stmt = self.conn.prepare(
            "SELECT row FROM timeline_rows WHERE scope_id = ? AND retired_by IS NOT NULL ORDER BY retired_by, seq_start",
        )?;
        let records =
            stmt.query_map(params![record.id], |row| Ok(RowRecord { row: row.get(0)? }))?;
        let mut out = Vec::new();
        for r in records {
            out.push(with_text(&self.conn, record.id, parse_row(&r?)?)?);
        }
        Ok(out)
    }
}

fn unknown_message(scope: &TimelineScope) -> TimelineError {
    let message = match &scope.subagent_id {
        None => format!("Unknown agent '{}'", scope.agent_id),
        Some(subagent_id) => format!("Unknown timeline '{}/{}'", scope.agent_id, subagent_id),
    };
    TimelineError::UnknownTimeline(message)
}

fn json_string(value: &Value) -> String {
    serde_json::to_string(value).expect("json value serializes")
}

fn parse_json(text: &str) -> Result<Value> {
    serde_json::from_str(text)
        .map_err(|e| TimelineError::Message(format!("corrupt timeline scope JSON: {e}")))
}

/// Fail-closed parse for stored timeline rows: corrupt JSON (or
/// a non-object row) is an error, never a silent `Null` row that
/// later reads as an empty/missing timeline entry.
fn parse_row_json(text: &str) -> Result<Value> {
    let value: Value = serde_json::from_str(text)
        .map_err(|e| TimelineError::Message(format!("corrupt timeline row JSON: {e}")))?;
    if !value.is_object() {
        return Err(TimelineError::Message(
            "corrupt timeline row JSON: row is not an object".into(),
        ));
    }
    Ok(value)
}

fn describe(record: &ScopeRecord) -> Result<TimelineHead> {
    Ok(TimelineHead {
        epoch: record.epoch.clone(),
        seq: record.next_seq.saturating_sub(1),
        min_seq: record.min_seq,
        next_seq: record.next_seq,
        size: record.active_count,
        retirement_count: record.retirement_count,
        active_segment_start_seq: record.active_segment_start_seq,
        rewind: record.rewind.as_deref().map(parse_json).transpose()?,
        provider_switch: record
            .provider_switch
            .as_deref()
            .map(parse_json)
            .transpose()?,
    })
}

fn to_child(subagent_id: &str, record: &ScopeRecord) -> Result<TimelineChild> {
    Ok(TimelineChild {
        subagent_id: subagent_id.to_string(),
        descriptor: record.descriptor.as_deref().map(parse_json).transpose()?,
        retired: record.child_retired == 1,
    })
}

fn read_scope_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ScopeRecord> {
    Ok(ScopeRecord {
        id: row.get(0)?,
        epoch: row.get(1)?,
        next_seq: row.get(2)?,
        min_seq: row.get(3)?,
        active_count: row.get(4)?,
        active_max_seq_end: row.get(5)?,
        retirement_count: row.get(6)?,
        rewind: row.get(7)?,
        provider_switch: row.get(8)?,
        active_segment_start_seq: row.get(9)?,
        descriptor: row.get(10)?,
        child_retired: row.get(11)?,
    })
}

fn find_scope(sql: &Connection, scope: &TimelineScope) -> Result<Option<ScopeRecord>> {
    let query = if scope.subagent_id.is_none() {
        format!("SELECT {SCOPE_COLUMNS} FROM timeline_scopes WHERE agent_id = ?1 AND subagent_id IS NULL")
    } else {
        format!(
            "SELECT {SCOPE_COLUMNS} FROM timeline_scopes WHERE agent_id = ?1 AND subagent_id = ?2"
        )
    };
    let record = match &scope.subagent_id {
        None => sql
            .query_row(&query, params![scope.agent_id], read_scope_row)
            .optional()?,
        Some(subagent_id) => sql
            .query_row(&query, params![scope.agent_id, subagent_id], read_scope_row)
            .optional()?,
    };
    if let Some(record) = &record {
        // Corrupt counters fail closed (queue store parity):
        // appending on a negative next_seq would reuse seqs.
        let valid = record.next_seq >= 1
            && record.min_seq >= 0
            && (record.min_seq == 0 || record.min_seq < record.next_seq)
            && record.active_count >= 0
            && record.active_max_seq_end >= 0
            && record.retirement_count >= 0
            && record.active_segment_start_seq >= 0
            && matches!(record.child_retired, 0 | 1);
        if !valid {
            return Err(TimelineError::Message(format!(
                "corrupt timeline scope counters for '{}'",
                scope.agent_id
            )));
        }
    }
    Ok(record)
}

fn require_scope(sql: &Connection, scope: &TimelineScope) -> Result<ScopeRecord> {
    find_scope(sql, scope)?.ok_or_else(|| unknown_message(scope))
}

fn list_children(sql: &Connection, agent_id: &str) -> Result<Vec<TimelineChild>> {
    let mut stmt = sql.prepare(&format!(
        "SELECT {SCOPE_COLUMNS}, subagent_id FROM timeline_scopes WHERE agent_id = ?1 AND subagent_id IS NOT NULL"
    ))?;
    let rows = stmt.query_map(params![agent_id], |row| {
        Ok((read_scope_row(row)?, row.get::<_, String>(12)?))
    })?;
    let mut out = Vec::new();
    for row in rows {
        let (record, subagent_id) = row?;
        out.push(to_child(&subagent_id, &record)?);
    }
    Ok(out)
}

fn read_row_record(row: &rusqlite::Row<'_>) -> rusqlite::Result<RowRecord> {
    Ok(RowRecord { row: row.get(0)? })
}

fn read_shape(row: &rusqlite::Row<'_>) -> rusqlite::Result<RowShape> {
    Ok(RowShape {
        seq_start: row.get(0)?,
        turn_id: row.get(1)?,
        turn_trigger: row.get(2)?,
        item_type: row.get(3)?,
    })
}

fn now_iso() -> String {
    // One clock sample: sampling seconds and millis separately could
    // straddle a second boundary and stamp a time ~1s off. Rendering
    // goes through the canonical JS Date port, so the format matches
    // `new Date().toISOString()` exactly.
    let millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as f64)
        .unwrap_or(0.0);
    agents_js::js_date::js_date_to_iso(millis)
        .unwrap_or_else(|| "1970-01-01T00:00:00.000Z".to_string())
}
fn default_uuid() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static CTR: AtomicU64 = AtomicU64::new(0);
    static ST: AtomicU64 = AtomicU64::new(0x9e3779b97f4a7c15);
    let n = CTR.fetch_add(1, Ordering::Relaxed);
    let seed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
        ^ ((std::process::id() as u64) << 32)
        ^ n.wrapping_mul(0x2545f4914f6cdd1d);
    let mut x = ST.load(Ordering::Relaxed) ^ seed;
    let mut nx = move || {
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        x.wrapping_mul(0x2545f4914f6cdd1d)
    };
    let a = nx();
    let b = nx();
    let lo = (a & 0xffffffff) as u32;
    let mid = ((a >> 32) & 0xffff) as u32;
    let hi = ((a >> 48) & 0x0fff) as u16 | 0x4000;
    let cs = ((b >> 48) & 0x3fff) as u16 | 0x8000;
    let node = b & 0xffffffffffff;
    format!("{lo:08x}-{mid:04x}-{hi:04x}-{cs:04x}-{node:012x}")
}
fn is_text_item_type(t: &str) -> bool {
    t == "assistant_message" || t == "reasoning"
}
fn item_text(item: &Value) -> String {
    match item.get("type").and_then(Value::as_str) {
        Some("assistant_message") | Some("reasoning") => item
            .get("text")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        _ => String::new(),
    }
}
fn continues_shape(p: &RowShape, n: &RowShape) -> bool {
    agents_timeline::timeline_turn::continues_timeline_turn(
        p.turn_id.as_deref(),
        n.turn_id.as_deref(),
        n.turn_trigger == 1,
    )
}
fn seq_of(row: &Value, k: &str) -> Option<i64> {
    row.get(k).and_then(Value::as_i64)
}
fn encode_row(row: &Value) -> String {
    let t = row
        .get("item")
        .and_then(|i| i.get("type"))
        .and_then(Value::as_str)
        .unwrap_or("");
    if !is_text_item_type(t) {
        return json_string(row);
    }
    let mut c = row.as_object().cloned().unwrap_or_default();
    if let Some(io) = c.get_mut("item").and_then(Value::as_object_mut) {
        io.insert("text".into(), json!(""));
    }
    json_string(&Value::Object(c))
}
fn parse_row(r: &RowRecord) -> Result<Value> {
    parse_row_json(&r.row)
}

fn last_source_range(sql: &Connection, scope_id: i64) -> Result<Option<SourceRangeRecord>> {
    Ok(sql.query_row("SELECT start_seq,end_seq,row_seq_start FROM timeline_source_ranges WHERE scope_id=?1 ORDER BY start_seq DESC LIMIT 1", params![scope_id], |r| Ok(SourceRangeRecord{start_seq:r.get(0)?,end_seq:r.get(1)?,row_seq_start:r.get(2)?})).optional()?)
}
fn insert_source_range(
    sql: &Connection,
    scope_id: i64,
    start: i64,
    end: i64,
    row_start: Option<i64>,
) -> Result<()> {
    sql.execute("INSERT INTO timeline_source_ranges (scope_id,start_seq,end_seq,row_seq_start) VALUES (?1,?2,?3,?4)", params![scope_id,start,end,row_start])?;
    Ok(())
}
fn save_scope_counters(sql: &Connection, rec: &ScopeRecord) -> Result<()> {
    sql.execute("UPDATE timeline_scopes SET next_seq=?1,min_seq=?2,active_count=?3,active_max_seq_end=?4,retirement_count=?5,active_segment_start_seq=?6 WHERE id=?7", params![rec.next_seq,rec.min_seq,rec.active_count,rec.active_max_seq_end,rec.retirement_count,rec.active_segment_start_seq,rec.id])?;
    Ok(())
}
fn active_max_seq_end(sql: &Connection, scope_id: i64) -> Result<i64> {
    let start: Option<i64> = sql.query_row("SELECT seq_start FROM timeline_rows WHERE scope_id=?1 AND retired_by IS NULL AND span_start=1 ORDER BY seq_start DESC LIMIT 1", params![scope_id], |r| r.get(0)).optional()?;
    let Some(start) = start else { return Ok(0) };
    Ok(sql.query_row("SELECT MAX(seq_end) FROM timeline_rows WHERE scope_id=?1 AND retired_by IS NULL AND seq_start>=?2", params![scope_id,start], |r| r.get(0))?)
}
fn insert_row(
    sql: &Connection,
    scope_id: i64,
    row: &Value,
    span_start: bool,
    identity_live: bool,
) -> Result<()> {
    let item = &row["item"];
    let cmid: Option<String> = if item.get("type").and_then(Value::as_str) == Some("user_message") {
        item.get("clientMessageId")
            .and_then(Value::as_str)
            .map(str::to_string)
    } else {
        None
    };
    sql.execute("INSERT INTO timeline_rows (scope_id,seq_start,seq_end,retired_by,span_start,identity,identity_live,turn_id,turn_trigger,item_type,client_message_id,row) VALUES (?1,?2,?3,NULL,?4,?5,?6,?7,?8,?9,?10,?11)",
      params![scope_id, seq_of(row,"seqStart").unwrap_or(0), seq_of(row,"seqEnd").unwrap_or(0), if span_start{1}else{0}, agents_timeline::timeline_identity::timeline_item_identity(item), if identity_live{1}else{0}, row.get("turnId").and_then(Value::as_str).map(str::to_string), if agents_timeline::timeline_turn::is_timeline_turn_trigger_item(item){1}else{0}, item.get("type").and_then(Value::as_str).unwrap_or(""), cmid, encode_row(row)])?;
    Ok(())
}
fn save_row(sql: &Connection, scope_id: i64, row: &Value) -> Result<()> {
    let item = &row["item"];
    sql.execute("UPDATE timeline_rows SET seq_end=?1,turn_id=?2,turn_trigger=?3,row=?4 WHERE scope_id=?5 AND seq_start=?6",
      params![seq_of(row,"seqEnd").unwrap_or(0), row.get("turnId").and_then(Value::as_str).map(str::to_string), if agents_timeline::timeline_turn::is_timeline_turn_trigger_item(item){1}else{0}, encode_row(row), scope_id, seq_of(row,"seqStart").unwrap_or(0)])?;
    Ok(())
}
fn insert_text(
    sql: &Connection,
    scope_id: i64,
    seq_start: i64,
    seq: i64,
    row: &Value,
) -> Result<()> {
    sql.execute(
        "INSERT INTO timeline_text (scope_id,seq_start,seq,text_json) VALUES (?1,?2,?3,?4)",
        params![
            scope_id,
            seq_start,
            seq,
            json_string(&json!(item_text(&row["item"])))
        ],
    )?;
    Ok(())
}
fn with_text(sql: &Connection, scope_id: i64, row: Value) -> Result<Value> {
    let t = row
        .get("item")
        .and_then(|i| i.get("type"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    if t != "assistant_message" && t != "reasoning" {
        return Ok(row);
    }
    let ss = seq_of(&row, "seqStart").unwrap_or(0);
    let mut stmt = sql.prepare(
        "SELECT text_json FROM timeline_text WHERE scope_id=?1 AND seq_start=?2 ORDER BY seq",
    )?;
    let chunks = stmt.query_map(params![scope_id, ss], |r| r.get::<_, String>(0))?;
    let mut text = String::new();
    for c in chunks {
        let cj = c?;
        let d: String = serde_json::from_str(&cj)
            .map_err(|e| TimelineError::Message(format!("corrupt timeline text JSON: {e}")))?;
        text.push_str(&d);
    }
    let mut o = row.as_object().cloned().unwrap_or_default();
    if let Some(io) = o.get_mut("item").and_then(Value::as_object_mut) {
        io.insert("text".into(), json!(text));
    }
    Ok(Value::Object(o))
}
fn read_row(sql: &Connection, scope_id: i64, seq_start: i64) -> Result<Value> {
    let rec: RowRecord = sql.query_row(
        "SELECT row FROM timeline_rows WHERE scope_id=?1 AND seq_start=?2",
        params![scope_id, seq_start],
        read_row_record,
    )?;
    with_text(sql, scope_id, parse_row(&rec)?)
}
fn read_active_rows(
    sql: &Connection,
    scope_id: i64,
    from_seq: Option<i64>,
    before_seq: Option<i64>,
) -> Result<Vec<Value>> {
    let from = from_seq.unwrap_or(i64::MIN / 4);
    let before = before_seq.unwrap_or(i64::MAX / 4);
    let mut stmt=sql.prepare("SELECT row FROM timeline_rows WHERE scope_id=?1 AND retired_by IS NULL AND seq_start>=?2 AND seq_start<?3 ORDER BY seq_start")?;
    let recs = stmt.query_map(params![scope_id, from, before], read_row_record)?;
    let mut out = Vec::new();
    for r in recs {
        out.push(with_text(sql, scope_id, parse_row(&r?)?)?);
    }
    Ok(out)
}
fn last_active_text_row(sql: &Connection, scope_id: i64) -> Result<Option<Value>> {
    let v: Option<Option<String>> = sql.query_row("SELECT CASE WHEN item_type IN ('assistant_message','reasoning') THEN row END AS row FROM timeline_rows WHERE scope_id=?1 AND retired_by IS NULL ORDER BY seq_start DESC LIMIT 1", params![scope_id], |r| r.get(0)).optional()?;
    Ok(match v {
        Some(Some(t)) => Some(parse_row_json(&t)?),
        _ => None,
    })
}
fn find_identity_row(sql: &Connection, scope_id: i64, identity: &str) -> Result<Option<RowRecord>> {
    Ok(sql
        .query_row(
            "SELECT row FROM timeline_rows WHERE scope_id=?1 AND identity=?2 AND identity_live=1",
            params![scope_id, identity],
            read_row_record,
        )
        .optional()?)
}
fn find_submitted_prompt_record(
    sql: &Connection,
    scope_id: i64,
    cmid: &str,
) -> Result<Option<RowRecord>> {
    Ok(sql.query_row("SELECT row FROM timeline_rows WHERE scope_id=?1 AND client_message_id=?2 AND retired_by IS NULL ORDER BY seq_start LIMIT 1", params![scope_id,cmid], read_row_record).optional()?)
}
fn has_active_turn(sql: &Connection, scope_id: i64, turn_id: &str, seg: i64) -> Result<bool> {
    Ok(sql.query_row("SELECT 1 FROM timeline_rows WHERE scope_id=?1 AND retired_by IS NULL AND seq_start>?2 AND turn_id=?3 LIMIT 1", params![scope_id,seg,turn_id], |r| r.get::<_,i64>(0)).optional()?.is_some())
}
fn has_retired_key(sql: &Connection, scope_id: i64, kind: &str, key: &str) -> Result<bool> {
    Ok(sql
        .query_row(
            "SELECT 1 FROM timeline_retired_keys WHERE scope_id=?1 AND kind=?2 AND key=?3",
            params![scope_id, kind, key],
            |r| r.get::<_, i64>(0),
        )
        .optional()?
        .is_some())
}
fn add_retired_key(sql: &Connection, scope_id: i64, kind: &str, key: &str) -> Result<()> {
    sql.execute(
        "INSERT OR IGNORE INTO timeline_retired_keys (scope_id,kind,key) VALUES (?1,?2,?3)",
        params![scope_id, kind, key],
    )?;
    Ok(())
}
fn cover_source_seq(sql: &Connection, rec: &mut ScopeRecord, seq: i64, row: &Value) -> Result<()> {
    rec.active_max_seq_end = rec
        .active_max_seq_end
        .max(seq_of(row, "seqEnd").unwrap_or(0));
    let rss = seq_of(row, "seqStart").unwrap_or(0);
    if let Some(last) = last_source_range(sql, rec.id)? {
        if last.row_seq_start == Some(rss) && last.end_seq.checked_add(1) == Some(seq) {
            sql.execute(
                "UPDATE timeline_source_ranges SET end_seq=?1 WHERE scope_id=?2 AND start_seq=?3",
                params![seq, rec.id, last.start_seq],
            )?;
            return Ok(());
        }
    }
    insert_source_range(sql, rec.id, seq, seq, Some(rss))
}

fn create_scope(
    sql: &Connection,
    scope: &TimelineScope,
    seed: TimelineSeed,
) -> Result<ScopeRecord> {
    if let Some(existing) = find_scope(sql, scope)? {
        sql.execute(
            "DELETE FROM timeline_scopes WHERE id = ?1",
            params![existing.id],
        )?;
    }
    // Destructure the seed by value: `seed.rows` moves into
    // the projection instead of cloning the whole source
    // history beside it (the JSONL migration path), and the
    // projected rows move back out via `into_rows`.
    let TimelineSeed {
        entries,
        rows: seed_rows,
        next_seq: seed_next_seq,
        epoch: seed_epoch,
        timestamp: seed_timestamp,
    } = seed;
    let timestamp = seed_timestamp.unwrap_or_else(now_iso);
    let start_seq = seed_next_seq.unwrap_or(1);
    let source_rows: Vec<Value> = if !seed_rows.is_empty() {
        seed_rows
    } else {
        let mut rows = Vec::with_capacity(entries.len());
        for (index, entry) in entries.iter().enumerate() {
            let seq = start_seq.checked_add(index as i64).ok_or_else(|| {
                TimelineError::Message("timeline seed seq exhausted; refusing to wrap".to_string())
            })?;
            rows.push(agents_timeline::source_row::build_source_row_json(
                entry, seq, &timestamp,
            ));
        }
        rows
    };
    let mut next_seq = start_seq;
    for row in &source_rows {
        let candidate = checked_inc("next_seq", seq_of(row, "seq").unwrap_or(0))?;
        next_seq = next_seq.max(candidate);
    }
    let projection = TimelineProjection::from_owned_rows(source_rows);
    let active_segment_start_seq = projection.get_active_segment_start_seq();
    let rows = projection.into_rows();
    let mut record = ScopeRecord {
        id: 0,
        epoch: seed_epoch.unwrap_or_else(default_uuid),
        next_seq,
        min_seq: rows
            .first()
            .and_then(|row| seq_of(row, "seqStart"))
            .unwrap_or(0),
        active_count: rows.len() as i64,
        active_max_seq_end: 0,
        retirement_count: 0,
        rewind: None,
        provider_switch: None,
        active_segment_start_seq,
        descriptor: None,
        child_retired: 0,
    };
    record.id = sql.query_row(
        "INSERT INTO timeline_scopes (agent_id, subagent_id, epoch, next_seq, min_seq, active_count, active_max_seq_end, retirement_count, active_segment_start_seq) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0, 0, ?7) RETURNING id",
        params![
            scope.agent_id,
            scope.subagent_id,
            record.epoch,
            record.next_seq,
            record.min_seq,
            record.active_count,
            record.active_segment_start_seq
        ],
        |row| row.get(0),
    )?;

    let mut live_identity_at: std::collections::HashMap<String, i64> =
        std::collections::HashMap::new();
    for row in &rows {
        if let Some(identity) =
            agents_timeline::timeline_identity::timeline_item_identity(&row["item"])
        {
            if row["item"].get("type").and_then(Value::as_str) == Some("tool_call")
                && seq_of(row, "seqStart").unwrap_or(0) <= active_segment_start_seq
            {
                continue;
            }
            live_identity_at.insert(identity, seq_of(row, "seqStart").unwrap_or(0));
        }
    }

    let mut ranges: Vec<(i64, i64, i64)> = Vec::new();
    for row in &rows {
        let seq_start = seq_of(row, "seqStart").unwrap_or(0);
        let identity = agents_timeline::timeline_identity::timeline_item_identity(&row["item"]);
        insert_row(
            sql,
            record.id,
            row,
            record.active_max_seq_end < seq_start,
            identity
                .as_ref()
                .is_some_and(|id| live_identity_at.get(id) == Some(&seq_start)),
        )?;
        let item_type = row["item"]
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("");
        if is_text_item_type(item_type) {
            insert_text(sql, record.id, seq_start, seq_start, row)?;
        }
        record.active_max_seq_end = record
            .active_max_seq_end
            .max(seq_of(row, "seqEnd").unwrap_or(0));
        if let Some(source_ranges) = row.get("sourceSeqRanges").and_then(Value::as_array) {
            for range in source_ranges {
                ranges.push((
                    range.get("startSeq").and_then(Value::as_i64).unwrap_or(0),
                    range.get("endSeq").and_then(Value::as_i64).unwrap_or(0),
                    seq_start,
                ));
            }
        }
    }
    ranges.sort_by_key(|(start, _, _)| *start);
    for (start, end, row_seq_start) in ranges {
        insert_source_range(sql, record.id, start, end, Some(row_seq_start))?;
    }
    save_scope_counters(sql, &record)?;
    Ok(record)
}

fn continues_assistant_rows(previous: &Value, next: &Value) -> bool {
    agents_timeline::assistant_message::continues_assistant_message(
        &agents_timeline::assistant_message::MessageRowInput {
            item_type: previous["item"]
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            turn_id: previous
                .get("turnId")
                .and_then(Value::as_str)
                .map(str::to_string),
            message_id: previous["item"]
                .get("messageId")
                .and_then(Value::as_str)
                .map(str::to_string),
            text: previous["item"]
                .get("text")
                .and_then(Value::as_str)
                .map(str::to_string),
        },
        &agents_timeline::assistant_message::MessageRowInput {
            item_type: next["item"]
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            turn_id: next
                .get("turnId")
                .and_then(Value::as_str)
                .map(str::to_string),
            message_id: next["item"]
                .get("messageId")
                .and_then(Value::as_str)
                .map(str::to_string),
            text: next["item"]
                .get("text")
                .and_then(Value::as_str)
                .map(str::to_string),
        },
    )
}

fn find_steered_assistant_row(
    sql: &Connection,
    scope_id: i64,
    entry: &Value,
) -> Result<Option<Value>> {
    let candidate: Option<(i64, String, String)> = sql
        .query_row(
            "SELECT seq_start, item_type, row FROM timeline_rows WHERE scope_id = ?1 AND retired_by IS NULL AND item_type != 'user_message' ORDER BY seq_start DESC LIMIT 1",
            params![scope_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    let Some((candidate_seq_start, candidate_type, candidate_row_json)) = candidate else {
        return Ok(None);
    };
    if candidate_type != "assistant_message" {
        return Ok(None);
    }
    let max_end: Option<i64> = sql.query_row(
        "SELECT MAX(seq_end) FROM timeline_rows WHERE scope_id = ?1 AND retired_by IS NULL AND seq_start >= ?2",
        params![scope_id, candidate_seq_start],
        |row| row.get(0),
    )?;
    let Some(max_end) = max_end else {
        return Ok(None);
    };
    if max_end.checked_add(1) != Some(seq_of(entry, "seqStart").unwrap_or(0)) {
        return Ok(None);
    }
    let previous = parse_row_json(&candidate_row_json)?;
    Ok(continues_assistant_rows(&previous, entry).then_some(previous))
}

fn fold_source_row(sql: &Connection, record: &mut ScopeRecord, row: &Value) -> Result<()> {
    let identity = agents_timeline::timeline_identity::timeline_item_identity(&row["item"]);
    if let Some(identity_name) = identity.as_deref() {
        if let Some(identity_record) = find_identity_row(sql, record.id, identity_name)? {
            let identity_row = parse_row(&identity_record)?;
            let fold = fold_timeline_row(row, Some(&identity_row), None);
            if fold.get("kind").and_then(Value::as_str) == Some("identity") {
                let folded_row = fold["row"].clone();
                save_row(sql, record.id, &folded_row)?;
                sql.execute(
                    "UPDATE timeline_rows SET span_start = 0 WHERE scope_id = ?1 AND retired_by IS NULL AND span_start = 1 AND seq_start > ?2 AND seq_start <= ?3",
                    params![
                        record.id,
                        seq_of(&folded_row, "seqStart").unwrap_or(0),
                        seq_of(&folded_row, "seqEnd").unwrap_or(0)
                    ],
                )?;
                cover_source_seq(sql, record, seq_of(row, "seq").unwrap_or(0), &folded_row)?;
                return Ok(());
            }
        }
    }

    let item_type = row["item"]
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let last_row = if is_text_item_type(&item_type) {
        last_active_text_row(sql, record.id)?
    } else {
        None
    };
    let fold = fold_timeline_row(row, None, last_row.as_ref());
    if fold.get("kind").and_then(Value::as_str) == Some("adjacent") {
        let folded_row = fold["row"].clone();
        insert_text(
            sql,
            record.id,
            seq_of(&folded_row, "seqStart").unwrap_or(0),
            seq_of(row, "seq").unwrap_or(0),
            &folded_row,
        )?;
        save_row(sql, record.id, &folded_row)?;
        cover_source_seq(sql, record, seq_of(row, "seq").unwrap_or(0), &folded_row)?;
        return Ok(());
    }
    let folded_row = fold["row"].clone();

    if folded_row["item"].get("type").and_then(Value::as_str) == Some("assistant_message")
        && folded_row["item"].get("messageId").is_some()
    {
        if let Some(steered) = find_steered_assistant_row(sql, record.id, &folded_row)? {
            let merged = agents_timeline::assistant_entry_merge::merge_assistant_entries(
                &steered,
                &folded_row,
            );
            let mut updated = merged.as_object().cloned().unwrap_or_default();
            updated.insert(
                "seq".to_string(),
                json!(seq_of(&merged, "seqEnd").unwrap_or(0)),
            );
            let updated_value = Value::Object(updated);
            insert_text(
                sql,
                record.id,
                seq_of(&updated_value, "seqStart").unwrap_or(0),
                seq_of(row, "seq").unwrap_or(0),
                &updated_value,
            )?;
            save_row(sql, record.id, &updated_value)?;
            sql.execute(
                "UPDATE timeline_rows SET span_start = 0 WHERE scope_id = ?1 AND retired_by IS NULL AND span_start = 1 AND seq_start > ?2 AND seq_start <= ?3",
                params![
                    record.id,
                    seq_of(&updated_value, "seqStart").unwrap_or(0),
                    seq_of(&updated_value, "seqEnd").unwrap_or(0)
                ],
            )?;
            cover_source_seq(sql, record, seq_of(row, "seq").unwrap_or(0), &updated_value)?;
            return Ok(());
        }
    }

    if folded_row["item"].get("type").and_then(Value::as_str) == Some("provider_switch") {
        record.active_segment_start_seq = seq_of(&folded_row, "seqStart").unwrap_or(0);
        sql.execute(
            "UPDATE timeline_rows SET identity_live = 0 WHERE scope_id = ?1 AND identity_live = 1 AND item_type = 'tool_call'",
            params![record.id],
        )?;
        sql.execute(
            "DELETE FROM timeline_retired_keys WHERE scope_id = ?1",
            params![record.id],
        )?;
    }
    if let Some(identity_name) = identity.as_deref() {
        sql.execute(
            "UPDATE timeline_rows SET identity_live = 0 WHERE scope_id = ?1 AND identity = ?2 AND identity_live = 1",
            params![record.id, identity_name],
        )?;
    }
    let span_start = record.active_max_seq_end < seq_of(&folded_row, "seqStart").unwrap_or(0);
    insert_row(sql, record.id, &folded_row, span_start, identity.is_some())?;
    if is_text_item_type(&item_type) {
        insert_text(
            sql,
            record.id,
            seq_of(&folded_row, "seqStart").unwrap_or(0),
            seq_of(row, "seq").unwrap_or(0),
            &folded_row,
        )?;
    }
    record.active_count = checked_inc("active_count", record.active_count)?;
    cover_source_seq(sql, record, seq_of(row, "seq").unwrap_or(0), &folded_row)
}

fn turn_footer_seq(
    sql: &Connection,
    scope_id: i64,
    turn_id: Option<&str>,
    active_segment_start_seq: i64,
) -> Result<Option<i64>> {
    let tail: Option<RowShape> = sql
        .query_row(
            &format!("SELECT {SHAPE_COLUMNS} FROM timeline_rows WHERE scope_id = ?1 AND retired_by IS NULL ORDER BY seq_start DESC LIMIT 1"),
            params![scope_id],
            read_shape,
        )
        .optional()?;
    let Some(tail_shape) = tail else {
        return Ok(None);
    };
    let mut last = tail_shape.clone();
    if let Some(turn_id_value) = turn_id {
        let found: Option<RowShape> = sql
            .query_row(
                &format!("SELECT {SHAPE_COLUMNS} FROM timeline_rows WHERE scope_id = ?1 AND retired_by IS NULL AND seq_start > ?2 AND turn_id = ?3 ORDER BY seq_start DESC LIMIT 1"),
                params![scope_id, active_segment_start_seq, turn_id_value],
                read_shape,
            )
            .optional()?;
        last = match found {
            Some(shape) => shape,
            None => {
                if tail_shape.seq_start > active_segment_start_seq && tail_shape.turn_id.is_none() {
                    tail_shape
                } else {
                    return Ok(None);
                }
            }
        };
    }
    let mut stmt = sql.prepare(
        &format!("SELECT {SHAPE_COLUMNS} FROM timeline_rows WHERE scope_id = ?1 AND retired_by IS NULL AND seq_start <= ?2 ORDER BY seq_start DESC"),
    )?;
    let shapes = stmt.query_map(params![scope_id, last.seq_start], read_shape)?;
    let mut next: Option<RowShape> = None;
    for shape in shapes {
        let row_shape = shape?;
        if let Some(next_shape) = next.as_ref() {
            if !continues_shape(&row_shape, next_shape) {
                break;
            }
        }
        if row_shape.item_type == "assistant_message" {
            return Ok(Some(row_shape.seq_start));
        }
        next = Some(row_shape);
    }
    Ok(if last.item_type == "tool_call" {
        Some(last.seq_start)
    } else {
        None
    })
}

fn last_assistant_message_from_rows(rows: &[Value]) -> Option<String> {
    let mut chunks: Vec<String> = Vec::new();
    let mut next: Option<Value> = None;
    for row in rows {
        if let Some(next_row) = next.as_ref() {
            if !continues_assistant_rows(row, next_row) {
                let is_notification =
                    row["item"].get("type").and_then(Value::as_str) == Some("notification");
                if is_notification
                    && next_row["item"].get("messageId").is_some()
                    && (row.get("turnId").is_none() || row.get("turnId") == next_row.get("turnId"))
                {
                    continue;
                }
                break;
            }
        }
        if row["item"].get("type").and_then(Value::as_str) == Some("assistant_message") {
            chunks.push(item_text(&row["item"]));
            next = Some(row.clone());
        }
    }
    if chunks.is_empty() {
        None
    } else {
        chunks.reverse();
        Some(chunks.join(""))
    }
}

struct StoredPageSelection<'a> {
    sql: &'a Connection,
    record: &'a ScopeRecord,
}

fn page_json(
    entries: Vec<Value>,
    start_seq: Option<i64>,
    end_seq: Option<i64>,
    has_older: bool,
    has_newer: bool,
    retirements: Vec<Value>,
) -> Value {
    json!({
        "entries": entries,
        "startSeq": start_seq.map(|value| json!(value)).unwrap_or(Value::Null),
        "endSeq": end_seq.map(|value| json!(value)).unwrap_or(Value::Null),
        "hasOlder": has_older,
        "hasNewer": has_newer,
        "retirements": retirements,
    })
}

impl StoredPageSelection<'_> {
    fn select(&self, input: &Value) -> Result<Value> {
        let bounds = &input["bounds"];
        let min_seq = bounds.get("minSeq").and_then(Value::as_i64).unwrap_or(0);
        let max_seq = bounds.get("maxSeq").and_then(Value::as_i64).unwrap_or(0);
        let direction = input
            .get("direction")
            .and_then(Value::as_str)
            .unwrap_or("tail");
        let has_rows = self.record.active_count > 0;
        if !has_rows && last_source_range(self.sql, self.record.id)?.is_some() {
            if direction == "after" {
                return self.select_after(input, min_seq, max_seq);
            }
            if direction == "tail" {
                return Ok(page_json(
                    vec![],
                    Some(min_seq),
                    Some(max_seq),
                    false,
                    false,
                    self.retirements_in_span(min_seq, max_seq)?,
                ));
            }
        }
        if !has_rows {
            let cursor = input.get("cursorSeq").and_then(Value::as_i64).unwrap_or(
                if direction == "before" {
                    max_seq.saturating_add(1)
                } else {
                    min_seq.saturating_sub(1)
                },
            );
            let has_older = if direction == "after" {
                cursor >= min_seq
            } else {
                direction == "before" && cursor > min_seq
            };
            let has_newer = if direction == "after" {
                cursor < max_seq
            } else {
                direction == "before" && cursor <= max_seq
            };
            return Ok(page_json(vec![], None, None, has_older, has_newer, vec![]));
        }
        match direction {
            "tail" => self.select_tail(input, max_seq),
            "after" => self.select_after(input, min_seq, max_seq),
            _ => self.select_before(input, min_seq, max_seq),
        }
    }

    fn first_active(&self) -> Result<i64> {
        Ok(self.sql.query_row(
            "SELECT seq_start FROM timeline_rows WHERE scope_id = ?1 AND retired_by IS NULL ORDER BY seq_start LIMIT 1",
            params![self.record.id],
            |row| row.get(0),
        )?)
    }

    fn nth_active_from_end(&self, n: i64, at_or_before: i64) -> Result<Option<i64>> {
        Ok(self
            .sql
            .query_row(
                "SELECT seq_start FROM timeline_rows WHERE scope_id = ?1 AND retired_by IS NULL AND seq_start <= ?2 ORDER BY seq_start DESC LIMIT 1 OFFSET ?3",
                params![self.record.id, at_or_before, n - 1],
                |row| row.get(0),
            )
            .optional()?)
    }

    fn span_start_at_or_before(&self, seq_start: i64) -> Result<i64> {
        Ok(self.sql.query_row(
            "SELECT seq_start FROM timeline_rows WHERE scope_id = ?1 AND retired_by IS NULL AND span_start = 1 AND seq_start <= ?2 ORDER BY seq_start DESC LIMIT 1",
            params![self.record.id, seq_start],
            |row| row.get(0),
        )?)
    }

    fn has_active_anchor_in(&self, start_seq: i64, end_seq: i64) -> Result<bool> {
        let found: Option<i64> = self
            .sql
            .query_row(
                "SELECT 1 FROM timeline_rows WHERE scope_id = ?1 AND retired_by IS NULL AND seq_start >= ?2 AND seq_start < ?3 LIMIT 1",
                params![self.record.id, start_seq, end_seq],
                |row| row.get(0),
            )
            .optional()?;
        Ok(found.is_some())
    }

    fn shape(&self, seq_start: i64) -> Result<RowShape> {
        Ok(self.sql.query_row(
            &format!(
                "SELECT {SHAPE_COLUMNS} FROM timeline_rows WHERE scope_id = ?1 AND seq_start = ?2"
            ),
            params![self.record.id, seq_start],
            read_shape,
        )?)
    }

    fn whole_turn_window_start(&self, requested: i64) -> Result<i64> {
        let mut start = requested;
        loop {
            let mut next = self.shape(start)?;
            let mut stmt = self.sql.prepare(
                &format!("SELECT {SHAPE_COLUMNS} FROM timeline_rows WHERE scope_id = ?1 AND retired_by IS NULL AND seq_start < ?2 ORDER BY seq_start DESC"),
            )?;
            let shapes = stmt.query_map(params![self.record.id, start], read_shape)?;
            for shape in shapes {
                let row_shape = shape?;
                if !continues_shape(&row_shape, &next) {
                    break;
                }
                start = row_shape.seq_start;
                next = row_shape;
            }
            let covered = self.span_start_at_or_before(start)?;
            if covered == start {
                return Ok(start);
            }
            start = covered;
        }
    }

    fn retirements_in_span(&self, start_seq: i64, end_seq: i64) -> Result<Vec<Value>> {
        let mut stmt = self.sql.prepare(
            "SELECT seq, retire_from_seq FROM timeline_retirements WHERE scope_id = ?1 AND seq >= ?2 AND seq <= ?3 ORDER BY seq",
        )?;
        let records = stmt.query_map(params![self.record.id, start_seq, end_seq], |row| {
            Ok(RetirementRecord {
                seq: row.get(0)?,
                retire_from_seq: row.get(1)?,
            })
        })?;
        let mut retirements = Vec::new();
        for record in records {
            let record = record?;
            retirements.push(json!({ "seq": record.seq, "retireFromSeq": record.retire_from_seq }));
        }
        let has_anchor = |start: i64, end: i64| -> bool {
            self.has_active_anchor_in(start, end).unwrap_or(false)
        };
        Ok(coalesce_timeline_retirements(&retirements, &has_anchor))
    }

    fn coalesce(&self, retirements: &[Value]) -> Result<Vec<Value>> {
        let has_anchor = |start: i64, end: i64| -> bool {
            self.has_active_anchor_in(start, end).unwrap_or(false)
        };
        Ok(coalesce_timeline_retirements(retirements, &has_anchor))
    }
}

impl StoredPageSelection<'_> {
    fn is_whole_turns(input: &Value) -> bool {
        input.get("wholeTurns") == Some(&Value::Bool(true))
    }

    fn select_tail(&self, input: &Value, max_seq: i64) -> Result<Value> {
        let limit = input
            .get("limit")
            .and_then(Value::as_i64)
            .unwrap_or(0)
            .max(0);
        let requested = if limit > 0 {
            match self.nth_active_from_end(limit, i64::MAX / 4)? {
                Some(value) => value,
                None => self.first_active()?,
            }
        } else {
            self.first_active()?
        };
        let covered = self.span_start_at_or_before(requested)?;
        let start = if Self::is_whole_turns(input) {
            self.whole_turn_window_start(covered)?
        } else {
            covered
        };
        Ok(page_json(
            read_active_rows(self.sql, self.record.id, Some(start), None)?,
            Some(start),
            Some(max_seq),
            self.has_active_anchor_in(i64::MIN / 4, start)?,
            false,
            self.retirements_in_span(start, max_seq)?,
        ))
    }

    fn select_after(&self, input: &Value, min_seq: i64, max_seq: i64) -> Result<Value> {
        let start_seq = min_seq.max(
            input
                .get("cursorSeq")
                .and_then(Value::as_i64)
                .map(|cursor| cursor.saturating_add(1))
                .unwrap_or(min_seq),
        );
        let limit = input
            .get("limit")
            .and_then(Value::as_i64)
            .unwrap_or(0)
            .max(0);
        let mut anchors: Vec<i64> = Vec::new();
        let mut covered: Vec<Value> = Vec::new();
        let mut retirements: Vec<Value> = Vec::new();
        let first: i64 = self
            .sql
            .query_row(
                "SELECT start_seq FROM timeline_source_ranges WHERE scope_id = ?1 AND start_seq <= ?2 ORDER BY start_seq DESC LIMIT 1",
                params![self.record.id, start_seq],
                |row| row.get(0),
            )
            .optional()?
            .unwrap_or(i64::MIN / 4);
        let mut stmt = self.sql.prepare(
            "SELECT start_seq, end_seq, row_seq_start FROM timeline_source_ranges WHERE scope_id = ?1 AND start_seq >= ?2 ORDER BY start_seq",
        )?;
        let ranges = stmt.query_map(params![self.record.id, first], |row| {
            Ok(SourceRangeRecord {
                start_seq: row.get(0)?,
                end_seq: row.get(1)?,
                row_seq_start: row.get(2)?,
            })
        })?;
        for range in ranges {
            let range = range?;
            if range.end_seq < start_seq {
                continue;
            }
            if range.start_seq > max_seq {
                break;
            }
            if let Some(row_seq_start) = range.row_seq_start {
                if !anchors.contains(&row_seq_start) {
                    anchors.push(row_seq_start);
                }
            } else {
                covered.push(
                    json!({ "startSeq": range.start_seq.max(start_seq), "endSeq": range.end_seq }),
                );
                let retirement: Option<RetirementRecord> = self
                    .sql
                    .query_row(
                        "SELECT seq, retire_from_seq FROM timeline_retirements WHERE scope_id = ?1 AND seq = ?2",
                        params![self.record.id, range.start_seq],
                        |row| Ok(RetirementRecord { seq: row.get(0)?, retire_from_seq: row.get(1)? }),
                    )
                    .optional()?;
                if let Some(retirement) = retirement {
                    retirements.push(json!({ "seq": retirement.seq, "retireFromSeq": retirement.retire_from_seq }));
                }
            }
            if limit > 0 && (anchors.len() + retirements.len()) as i64 >= limit {
                break;
            }
        }
        anchors.sort_unstable();
        let mut entries = Vec::new();
        for anchor in anchors {
            entries.push(read_row(self.sql, self.record.id, anchor)?);
        }
        let selected =
            select_projected_entries_after(&entries, &covered, start_seq, max_seq, limit);
        let end_seq = selected.get("endSeq").and_then(Value::as_i64);
        let page_retirements = match end_seq {
            None => Vec::new(),
            Some(end) => {
                let filtered: Vec<Value> = retirements
                    .into_iter()
                    .filter(|retirement| seq_of(retirement, "seq").unwrap_or(0) <= end)
                    .collect();
                self.coalesce(&filtered)?
            }
        };
        Ok(page_json(
            selected
                .get("entries")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default(),
            end_seq.map(|_| start_seq),
            end_seq,
            start_seq > min_seq,
            end_seq.is_some_and(|end| end < max_seq),
            page_retirements,
        ))
    }

    fn select_before(&self, input: &Value, min_seq: i64, max_seq: i64) -> Result<Value> {
        let end_seq = max_seq.min(
            input
                .get("cursorSeq")
                .and_then(Value::as_i64)
                .map(|cursor| cursor.saturating_sub(1))
                .unwrap_or(max_seq),
        );
        let last_in_page: Option<RowShape> = self
            .sql
            .query_row(
                &format!("SELECT {SHAPE_COLUMNS} FROM timeline_rows WHERE scope_id = ?1 AND retired_by IS NULL AND seq_start <= ?2 ORDER BY seq_start DESC LIMIT 1"),
                params![self.record.id, end_seq],
                read_shape,
            )
            .optional()?;
        if end_seq < min_seq || last_in_page.is_none() {
            return Ok(page_json(vec![], None, None, false, true, vec![]));
        }
        let last_in_page = last_in_page.expect("checked above");
        let limit = input
            .get("limit")
            .and_then(Value::as_i64)
            .unwrap_or(0)
            .max(0);
        let requested = if limit > 0 {
            match self.nth_active_from_end(limit, end_seq)? {
                Some(value) => value,
                None => self.first_active()?,
            }
        } else {
            self.first_active()?
        };
        let whole_turns = Self::is_whole_turns(input);
        let start = if whole_turns {
            self.whole_turn_window_start(requested)?
        } else {
            requested
        };
        let mut after: Option<RowShape> = self
            .sql
            .query_row(
                &format!("SELECT {SHAPE_COLUMNS} FROM timeline_rows WHERE scope_id = ?1 AND retired_by IS NULL AND seq_start > ?2 ORDER BY seq_start LIMIT 1"),
                params![self.record.id, end_seq],
                read_shape,
            )
            .optional()?;
        if whole_turns && after.is_some() {
            let mut previous = last_in_page;
            after = None;
            let mut stmt = self.sql.prepare(
                &format!("SELECT {SHAPE_COLUMNS} FROM timeline_rows WHERE scope_id = ?1 AND retired_by IS NULL AND seq_start > ?2 ORDER BY seq_start"),
            )?;
            let shapes = stmt.query_map(params![self.record.id, end_seq], read_shape)?;
            for shape in shapes {
                let row_shape = shape?;
                if !continues_shape(&previous, &row_shape) {
                    after = Some(row_shape);
                    break;
                }
                previous = row_shape;
            }
        }
        let selected_end = if whole_turns {
            after
                .as_ref()
                .map(|shape| shape.seq_start - 1)
                .unwrap_or(max_seq)
        } else {
            end_seq
        };
        Ok(page_json(
            read_active_rows(
                self.sql,
                self.record.id,
                Some(start),
                after.as_ref().map(|shape| shape.seq_start),
            )?,
            Some(start),
            Some(selected_end),
            self.has_active_anchor_in(i64::MIN / 4, start)?,
            selected_end < max_seq,
            self.retirements_in_span(start, selected_end)?,
        ))
    }
}

#[cfg(test)]
mod corrupt_tests {
    use super::*;

    fn seeded() -> SqliteTimelineBackend {
        let b = SqliteTimelineBackend::open_in_memory().unwrap();
        let scope = TimelineScope::root("agent");
        b.create(
            &scope,
            TimelineSeed {
                epoch: Some("e".into()),
                ..Default::default()
            },
        )
        .unwrap();
        b.append(
            &scope,
            &[TimelineEntry::with_turn(
                json!({"type":"assistant_message","text":"hello"}),
                "t1",
                "2026-11-25T10:00:00.000Z",
            )],
        )
        .unwrap();
        b
    }

    #[test]
    fn corrupt_row_json_fails_closed() {
        let b = seeded();
        b.conn
            .execute("UPDATE timeline_rows SET row = '{not json'", [])
            .unwrap();
        let err = b.read_rows(&TimelineScope::root("agent")).unwrap_err();
        assert!(err.to_string().contains("corrupt timeline row"), "{err}");
        // Non-object row is corrupt too, not an empty entry.
        b.conn
            .execute("UPDATE timeline_rows SET row = 'null'", [])
            .unwrap();
        assert!(b.read_rows(&TimelineScope::root("agent")).is_err());
    }

    #[test]
    fn corrupt_text_json_fails_closed() {
        let b = seeded();
        b.conn
            .execute("UPDATE timeline_text SET text_json = '{bad'", [])
            .unwrap();
        let err = b.read_rows(&TimelineScope::root("agent")).unwrap_err();
        assert!(err.to_string().contains("corrupt timeline text"), "{err}");
    }
}
