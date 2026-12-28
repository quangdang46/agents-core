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
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use agents_timeline::timeline_projection::{
    coalesce_timeline_retirements, fold_timeline_row, fold_timeline_row_owned,
    select_projected_entries_after,
};

pub const DEFAULT_TIMELINE_FETCH_LIMIT: i64 = 200;

/// Per-agent durable active-history budget (loop 59 H3,
/// owner-approved 256MiB/agent): when an agent's active
/// (non-retired) durable payload — stored row JSON plus
/// streamed text chunks — exceeds this, the oldest whole
/// turns are dropped and `min_seq` advances. The newest
/// turn is never dropped, so a single turn may exceed the
/// budget on its own (per-turn bounds are a separate unit).
pub const MAX_ACTIVE_TIMELINE_BYTES_PER_AGENT: usize = 256 * 1024 * 1024;

/// How many retirements' payloads stay recoverable per
/// agent (loop 59 H3): payloads retired by older
/// retirements are purged in `finalize_retire`. Retirement
/// records, retired keys, and source ranges are kept, so
/// stale-cursor reset and late-arrival dedupe are
/// unaffected; only the dead rows' payload storage goes.
pub const RETIRED_PAYLOAD_RETENTION: usize = 8;

/// Safety ceiling on one `wholeTurns` fetch page's
/// estimated wire payload bytes (loop 59 M3,
/// owner-approved 64MiB/page): whole-turn expansion
/// stops at the last whole-turn boundary that fits,
/// shedding whole turns from the page's older end. A
/// page still contains only whole turns, and a single
/// turn larger than the ceiling is returned alone
/// rather than splitting it or returning an empty page.
///
/// The estimate counts the durable payload (stored row
/// JSON plus text chunk bytes, the H3 accounting)
/// twice plus per-row framing, because the
/// `agent.logs` payload carries every row in both its
/// legacy `items` and its fetch-page `rows` arrays with
/// text inlined in each. Measuring durable bytes alone
/// would admit pages whose wire form passes the
/// daemon's 64MiB outbound budget, and the socket would
/// close instead of delivering the page.
pub const MAX_WHOLE_TURN_PAGE_BYTES: usize = 64 * 1024 * 1024;

/// Per-row framing allowance in the `wholeTurns` page
/// wire estimate: seq/timestamp/turn keys and array
/// punctuation across both payload copies of a row.
const WIRE_ROW_OVERHEAD_BYTES: i64 = 256;

/// Estimated `agent.logs` wire bytes for `rows` rows
/// holding `durable` payload bytes (see
/// [`MAX_WHOLE_TURN_PAGE_BYTES`]).
fn wire_estimate(durable: i64, rows: i64) -> i64 {
    durable
        .saturating_mul(2)
        .saturating_add(rows.saturating_mul(WIRE_ROW_OVERHEAD_BYTES))
}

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

/// A targeted rewind cut: the first active user row carrying
/// the message id (its full projected row), how many active
/// user rows precede it (the provider ordinal), and how many
/// active typed rows retire at/after it.
#[derive(Clone, Debug, PartialEq)]
pub struct RewindCut {
    pub row: Value,
    pub ordinal: i64,
    pub removed: i64,
    /// Joined provider text when the cut row heads a joined
    /// batch (loop 59 unit 6): the provider received the
    /// members as one user message, so fork resolution must
    /// match the joined text, not the head member's own.
    pub text: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RetireResult {
    pub retirement: Value,
    pub retired_rows: Vec<Value>,
    pub retired_child_ids: Vec<String>,
    pub head: TimelineHead,
}

/// [`SqliteTimelineBackend::retire_light`] outcome: the same
/// retirement as [`RetireResult`] without materializing the
/// retired rows (the core caller only ever kept the head).
#[derive(Clone, Debug, PartialEq)]
pub struct RetireLightResult {
    pub retirement: Value,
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
    /// Fold state, not persisted: the last source range this
    /// record covered, so `cover_source_seq` does not re-query
    /// it per row during a batch append or staged import.
    /// `None` until the first cover in this operation loads it
    /// from the database; records are re-read per operation,
    /// and covers within one operation run in ascending seq
    /// order under the write transaction, so the cached range
    /// is always the latest by start seq.
    last_covered_range: Option<SourceRangeRecord>,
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
    /// Writer connection (loop 59 M5): every mutation runs
    /// under this lock; reads use `read_conn` when present
    /// so WAL readers never queue behind a writer.
    conn: std::sync::Mutex<Connection>,
    /// Read-only connection for file-backed stores; `None`
    /// for in-memory / caller-supplied connections, where
    /// reads share the writer connection.
    read_conn: Option<std::sync::Mutex<Connection>>,
    /// A staged replace is in progress on this connection.
    /// Staging handles borrow the backend shared, so without
    /// this guard a second `begin_staged_replace` would drop
    /// the first handle's staging table out from under it.
    staging_active: std::sync::atomic::AtomicBool,
    /// Commits landed on this connection (commit hook).
    /// Diagnostics/test instrumentation: batching work is
    /// only real if N appends stop costing N transactions,
    /// and this counter is how tests prove it on the real
    /// connection instead of counting calls.
    commits: Arc<AtomicUsize>,
    /// Durable active-history budget enforced on append
    /// (see [`MAX_ACTIVE_TIMELINE_BYTES_PER_AGENT`]).
    /// Injectable so tests can exercise truncation at
    /// small sizes.
    active_history_budget_bytes: usize,
    /// Retirements whose payloads are retained (see
    /// [`RETIRED_PAYLOAD_RETENTION`]). Injectable for tests.
    retired_payload_retention: usize,
    /// `wholeTurns` page safety ceiling (see
    /// [`MAX_WHOLE_TURN_PAGE_BYTES`]). Injectable so tests
    /// can exercise page shedding at small sizes.
    whole_turn_page_ceiling_bytes: usize,
}

/// Register the commit counter on a fresh connection.
fn install_commit_counter(conn: &mut Connection) -> Result<Arc<AtomicUsize>> {
    let commits = Arc::new(AtomicUsize::new(0));
    let counter = commits.clone();
    conn.commit_hook(Some(move || {
        counter.fetch_add(1, Ordering::Relaxed);
        false
    }))?;
    Ok(commits)
}

impl SqliteTimelineBackend {
    pub fn open(path: &Path) -> Result<Self> {
        let mut conn = Connection::open(path)?;
        let commits = install_commit_counter(&mut conn)?;
        Self::setup(&conn)?;
        let read_conn = crate::open_read_connection(path)?;
        Ok(Self {
            conn: std::sync::Mutex::new(conn),
            read_conn: Some(std::sync::Mutex::new(read_conn)),
            staging_active: std::sync::atomic::AtomicBool::new(false),
            commits,
            active_history_budget_bytes: MAX_ACTIVE_TIMELINE_BYTES_PER_AGENT,
            retired_payload_retention: RETIRED_PAYLOAD_RETENTION,
            whole_turn_page_ceiling_bytes: MAX_WHOLE_TURN_PAGE_BYTES,
        })
    }

    pub fn open_in_memory() -> Result<Self> {
        let mut conn = Connection::open_in_memory()?;
        let commits = install_commit_counter(&mut conn)?;
        Self::setup(&conn)?;
        Ok(Self {
            conn: std::sync::Mutex::new(conn),
            read_conn: None,
            staging_active: std::sync::atomic::AtomicBool::new(false),
            commits,
            active_history_budget_bytes: MAX_ACTIVE_TIMELINE_BYTES_PER_AGENT,
            retired_payload_retention: RETIRED_PAYLOAD_RETENTION,
            whole_turn_page_ceiling_bytes: MAX_WHOLE_TURN_PAGE_BYTES,
        })
    }

    /// Open an existing database read-only: no file creation, no
    /// schema migration, no WAL/journal pragmas that write. The
    /// caller checks existence; a missing file or a schema this
    /// reader cannot read is an error, never a migration trigger.
    pub fn open_read_only(path: &Path) -> Result<Self> {
        let mut conn = Connection::open_with_flags(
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
        let commits = install_commit_counter(&mut conn)?;
        let read_conn = crate::open_read_connection(path)?;
        Ok(Self {
            conn: std::sync::Mutex::new(conn),
            read_conn: Some(std::sync::Mutex::new(read_conn)),
            staging_active: std::sync::atomic::AtomicBool::new(false),
            commits,
            active_history_budget_bytes: MAX_ACTIVE_TIMELINE_BYTES_PER_AGENT,
            retired_payload_retention: RETIRED_PAYLOAD_RETENTION,
            whole_turn_page_ceiling_bytes: MAX_WHOLE_TURN_PAGE_BYTES,
        })
    }

    pub fn from_connection(mut conn: Connection) -> Self {
        // Best effort: a caller-supplied connection that
        // refuses the hook still works, its counter just
        // stays at zero.
        let commits =
            install_commit_counter(&mut conn).unwrap_or_else(|_| Arc::new(AtomicUsize::new(0)));
        Self {
            conn: std::sync::Mutex::new(conn),
            read_conn: None,
            staging_active: std::sync::atomic::AtomicBool::new(false),
            commits,
            active_history_budget_bytes: MAX_ACTIVE_TIMELINE_BYTES_PER_AGENT,
            retired_payload_retention: RETIRED_PAYLOAD_RETENTION,
            whole_turn_page_ceiling_bytes: MAX_WHOLE_TURN_PAGE_BYTES,
        }
    }

    pub fn connection(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.writer()
    }

    /// Read-connection guard for read-only queries that
    /// must not take (or re-enter) the writer lock.
    pub fn read_connection(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.reader()
    }

    fn writer(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.conn.lock().expect("timeline writer lock poisoned")
    }

    /// Read connection guard: the dedicated read-only
    /// connection for file-backed stores, else the writer
    /// connection. WAL snapshot isolation applies: a read
    /// sees the newest committed state at its first
    /// statement; it never sees uncommitted writer state
    /// and never waits for the writer lock.
    fn reader(&self) -> std::sync::MutexGuard<'_, Connection> {
        match &self.read_conn {
            Some(read) => read.lock().expect("timeline read lock poisoned"),
            None => self.writer(),
        }
    }

    /// Shared count of commits landed on this connection
    /// since open. Tests snapshot/reset it around an
    /// operation to pin its transaction count.
    pub fn commit_counter(&self) -> Arc<AtomicUsize> {
        self.commits.clone()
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

    fn begin_on<'c>(conn: &'c Connection) -> Result<Transaction<'c>> {
        // IMMEDIATE, not DEFERRED: every caller mutates, and a
        // deferred read-then-write upgrade can fail with
        // SQLITE_BUSY_SNAPSHOT under a concurrent writer even
        // with a busy timeout — the write would be lost after
        // the caller already read its decision state.
        Ok(Transaction::new_unchecked(
            conn,
            TransactionBehavior::Immediate,
        )?)
    }

    pub fn create(&self, scope: &TimelineScope, seed: TimelineSeed) -> Result<TimelineHead> {
        // Seeds stream through the staged replace like
        // migration does: source rows stage one at a time
        // into the TEMP table (seq-keyed, so ascending order
        // and later-duplicate-wins canonicalization match
        // the JSONL load), then one transaction folds them
        // into the fresh scope. No in-RAM projection of the
        // seeded history is built. The seed's epoch and
        // `next_seq` floor carry into the new scope; a seed
        // row with a corrupt or missing seq fails closed
        // before the existing scope is touched.
        let TimelineSeed {
            entries,
            rows: seed_rows,
            next_seq: seed_next_seq,
            epoch: seed_epoch,
            timestamp: seed_timestamp,
        } = seed;
        let timestamp = seed_timestamp.unwrap_or_else(now_iso);
        let start_seq = seed_next_seq.unwrap_or(1);
        let mut staging = self.begin_staged_replace()?;
        if let Some(epoch) = seed_epoch {
            staging = staging.with_epoch(epoch);
        }
        staging = staging.with_next_seq_floor(start_seq);
        if !seed_rows.is_empty() {
            for row in seed_rows {
                let Some(seq) = seq_of(&row, "seq") else {
                    return Err(TimelineError::Message(
                        "timeline seed row has no integer seq".to_string(),
                    ));
                };
                staging.stage_source_row(seq, &json_string(&row))?;
            }
        } else {
            for (index, entry) in entries.iter().enumerate() {
                let seq = start_seq.checked_add(index as i64).ok_or_else(|| {
                    TimelineError::Message(
                        "timeline seed seq exhausted; refusing to wrap".to_string(),
                    )
                })?;
                let row =
                    agents_timeline::source_row::build_source_row_json(entry, seq, &timestamp);
                staging.stage_source_row(seq, &json_string(&row))?;
            }
        }
        Ok(staging.commit_replace(scope)?.head)
    }

    /// Begin a staged scope replace: source rows stream into a
    /// TEMP staging table on this connection (see
    /// [`StagedTimelineReplace`]) instead of being retained in
    /// RAM, and the existing scope is only touched by
    /// [`StagedTimelineReplace::commit_replace`] once every row
    /// has been staged and validated by the caller.
    pub fn begin_staged_replace(&self) -> Result<StagedTimelineReplace<'_>> {
        // Claim exclusivity before the writer lock: a
        // second attempt must fail fast with the
        // already-in-progress error, not queue behind the
        // first handle's writer lock.
        if self
            .staging_active
            .swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(TimelineError::Message(
                "a staged timeline replace is already in progress on this connection".into(),
            ));
        }
        // The handle holds the writer lock for the staging
        // duration (the TEMP table lives on the writer
        // connection); reads proceed on the read connection.
        let conn = self.writer();
        if !conn.is_autocommit() {
            self.staging_active
                .store(false, std::sync::atomic::Ordering::SeqCst);
            return Err(TimelineError::Message(
                "staged timeline replace cannot start inside a transaction".into(),
            ));
        }
        // A leftover staging table can only be this connection's
        // own aborted attempt (TEMP tables are per-connection);
        // drop it so a retry starts empty.
        if let Err(e) = conn.execute_batch(&format!(
            "DROP TABLE IF EXISTS temp.{STAGING_TABLE};
             CREATE TEMP TABLE {STAGING_TABLE} (
               seq INTEGER PRIMARY KEY,
               row_json TEXT NOT NULL
             )"
        )) {
            self.staging_active
                .store(false, std::sync::atomic::Ordering::SeqCst);
            return Err(e.into());
        }
        Ok(StagedTimelineReplace {
            backend: self,
            conn,
            tx_open: false,
            pending_rows: 0,
            pending_bytes: 0,
            cleaned: false,
            epoch: None,
            next_seq_floor: None,
        })
    }

    pub fn delete(&self, scope: &TimelineScope) -> Result<()> {
        let conn = self.writer();
        let tx = Self::begin_on(&conn)?;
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
        let conn = self.reader();
        find_scope(&conn, scope)?.map(|r| describe(&r)).transpose()
    }

    /// Read-path head: served from the backend's read
    /// connection so it never queues behind (or observes
    /// uncommitted state from) the writer connection.
    pub fn head_read(&self, scope: &TimelineScope) -> Result<Option<TimelineHead>> {
        self.head(scope)
    }

    pub fn append(&self, scope: &TimelineScope, entries: &[TimelineEntry]) -> Result<AppendResult> {
        let conn = self.writer();
        let tx = Self::begin_on(&conn)?;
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
        enforce_active_history_budget(&tx, &mut record, self.active_history_budget_bytes)?;
        save_scope_counters(&tx, &record)?;
        let head = describe(&record)?;
        tx.commit()?;
        Ok(AppendResult { rows, head })
    }

    pub fn is_retired(&self, scope: &TimelineScope, entry: &TimelineEntry) -> Result<bool> {
        let conn = self.reader();
        let record = require_scope(&conn, scope)?;
        if let Some(turn_id) = entry.turn_id.as_deref() {
            if has_retired_key(&conn, record.id, "turn", turn_id)? {
                return Ok(true);
            }
        }
        let identity = agents_timeline::timeline_identity::timeline_item_identity(&entry.item);
        let Some(identity) = identity else {
            return Ok(false);
        };
        if find_identity_row(&conn, record.id, &identity)?.is_some() {
            return Ok(false);
        }
        has_retired_key(&conn, record.id, "identity", &identity)
    }

    pub fn set_rewind(&self, scope: &TimelineScope, rewind: Option<Value>) -> Result<TimelineHead> {
        let conn = self.writer();
        let tx = Self::begin_on(&conn)?;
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
        let conn = self.writer();
        let tx = Self::begin_on(&conn)?;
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
        let conn = self.writer();
        let tx = Self::begin_on(&conn)?;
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
        enforce_active_history_budget(&tx, &mut record, self.active_history_budget_bytes)?;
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
        let conn = self.writer();
        let tx = Self::begin_on(&conn)?;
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
        let retired_count = retired_rows.len() as i64;
        let head = finalize_retire(
            &tx,
            &mut record,
            scope,
            retire_from_seq,
            retired_child_ids,
            retired_count,
            self.retired_payload_retention,
        )?;
        tx.commit()?;
        Ok(RetireResult {
            retirement,
            retired_rows,
            retired_child_ids: retired_child_ids.to_vec(),
            head,
        })
    }

    /// Retire without materializing the retired suffix: the
    /// core path discards `retired_rows`, so reading every
    /// retired row (plus its streamed text) only to recover
    /// each tool `callId` and `turnId` made a rewind cost
    /// O(suffix bytes). The retired keys are instead derived
    /// in SQL from the light columns the fold already
    /// maintains (`seq_start` / `item_type` / `identity` —
    /// the tool `callId` — / `turn_id`): identity keys for
    /// the suffix's tool calls, and a turn key per distinct
    /// suffix `turn_id` that has no active row left after
    /// the active segment start and before the cut (the
    /// `seq_start < retire_from_seq` bound is what the
    /// post-update active check in [`retire`](Self::retire)
    /// sees, evaluated here before the update). Everything
    /// else — source ranges, retirement record, child flags,
    /// counters, head — is the shared `finalize_retire` tail,
    /// so the two paths land identical state on rows the
    /// fold wrote. `retire` stays the contract path: it
    /// returns the retired rows and reads `callId`/`turnId`
    /// from the row JSON itself.
    pub fn retire_light(
        &self,
        scope: &TimelineScope,
        retire_from_seq: i64,
        retired_child_ids: &[String],
    ) -> Result<RetireLightResult> {
        let conn = self.writer();
        let tx = Self::begin_on(&conn)?;
        let mut record = require_scope(&tx, scope)?;
        let retirement = json!({ "seq": record.next_seq, "retireFromSeq": retire_from_seq });
        // Identity keys: one INSERT..SELECT over the active
        // suffix; OR IGNORE absorbs duplicate callIds.
        tx.execute(
            "INSERT OR IGNORE INTO timeline_retired_keys (scope_id, kind, key) \
             SELECT scope_id, 'identity', identity FROM timeline_rows \
             WHERE scope_id = ?1 AND retired_by IS NULL AND seq_start >= ?2 \
             AND item_type = 'tool_call' AND identity IS NOT NULL",
            params![record.id, retire_from_seq],
        )?;
        // Turn keys: dedupe the suffix turn ids first, then
        // keep only those with no surviving active row in
        // (active_segment_start_seq, retire_from_seq) — a
        // turn active only at/before the segment start does
        // not keep its key alive, matching `has_active_turn`.
        tx.execute(
            "INSERT OR IGNORE INTO timeline_retired_keys (scope_id, kind, key) \
             SELECT ?1, 'turn', turn_id FROM ( \
               SELECT DISTINCT turn_id FROM timeline_rows \
               WHERE scope_id = ?1 AND retired_by IS NULL AND seq_start >= ?2 \
               AND turn_id IS NOT NULL \
             ) AS suffix_turns \
             WHERE NOT EXISTS ( \
               SELECT 1 FROM timeline_rows AS active \
               WHERE active.scope_id = ?1 AND active.retired_by IS NULL \
               AND active.seq_start > ?3 AND active.seq_start < ?2 \
               AND active.turn_id = suffix_turns.turn_id \
             )",
            params![record.id, retire_from_seq, record.active_segment_start_seq],
        )?;
        let retired_count = tx.execute(
            "UPDATE timeline_rows SET retired_by = ?1, identity_live = 0 WHERE scope_id = ?2 AND retired_by IS NULL AND seq_start >= ?3",
            params![record.next_seq, record.id, retire_from_seq],
        )? as i64;
        let head = finalize_retire(
            &tx,
            &mut record,
            scope,
            retire_from_seq,
            retired_child_ids,
            retired_count,
            self.retired_payload_retention,
        )?;
        tx.commit()?;
        Ok(RetireLightResult {
            retirement,
            retired_child_ids: retired_child_ids.to_vec(),
            head,
        })
    }

    pub fn children(&self, agent_id: &str) -> Result<Vec<TimelineChild>> {
        let conn = self.reader();
        list_children(&conn, agent_id)
    }

    pub fn child(&self, scope: &TimelineScope) -> Result<Option<TimelineChild>> {
        let Some(subagent_id) = scope.subagent_id.as_deref() else {
            return Ok(None);
        };
        let conn = self.reader();
        find_scope(&conn, scope)?
            .map(|record| to_child(subagent_id, &record))
            .transpose()
    }

    pub fn set_child(&self, scope: &TimelineScope, descriptor: Value) -> Result<()> {
        let conn = self.writer();
        let tx = Self::begin_on(&conn)?;
        let record = match find_scope(&tx, scope)? {
            Some(record) => record,
            None => create_empty_scope(&tx, scope)?,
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
        let conn = self.writer();
        let tx = Self::begin_on(&conn)?;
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
        let conn = self.writer();
        let tx = Self::begin_on(&conn)?;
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
        let conn = self.reader();
        let record = require_scope(&conn, scope)?;
        match find_submitted_prompt_record(&conn, record.id, client_message_id)? {
            Some(record) => Ok(Some(parse_row(&record)?)),
            None => Ok(None),
        }
    }

    pub fn fetch(&self, scope: &TimelineScope, options: Value) -> Result<Value> {
        let conn = self.reader();
        // One deferred snapshot for the whole page read:
        // scope counters and rows come from the same
        // committed state even while a writer commits
        // mid-fetch.
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Deferred)?;
        let record = require_scope(&tx, scope)?;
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
                sql: &tx,
                record: &record,
                whole_turn_ceiling_bytes: self.whole_turn_page_ceiling_bytes,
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
        let conn = self.reader();
        let record = require_scope(&conn, scope)?;
        read_active_rows(&conn, record.id, None, None)
    }

    /// Targeted rewind cut for `message_id` without loading
    /// the timeline: candidates come from the
    /// `timeline_rows_client_message` index, plus — for
    /// foreign rows whose writer never populated that column
    /// (only `messageId`/`message_id` inside the item) — a
    /// `json_extract` match over the null-column user rows
    /// (the type index bounds that scan to user rows).
    /// Candidates are verified in seq order against the typed
    /// id precedence (`message_id`, then `messageId`, then
    /// `clientMessageId` — the order the typed reader
    /// resolves), so a column match whose item id resolves
    /// elsewhere is skipped and the first true duplicate
    /// wins. `ordinal` counts active user rows before the
    /// cut; `removed` counts active rows at/after it whose
    /// type is in `known_item_types` (unknown foreign rows
    /// are not typed rows and never counted, matching the
    /// typed full load this replaces). `Ok(None)` when no
    /// active user row carries the id — an assistant row
    /// with the same id is not a rewind point.
    pub fn rewind_cut(
        &self,
        scope: &TimelineScope,
        message_id: &str,
        known_item_types: &[&str],
    ) -> Result<Option<RewindCut>> {
        let conn = self.reader();
        let record = require_scope(&conn, scope)?;
        // Indexed candidates first; the foreign-row fallback
        // then only needs rows before the first verified
        // indexed candidate (an earlier foreign duplicate
        // would win), so its scan is bounded by the cut.
        // Candidates stream in seq order and verification
        // stops at the first true match.
        let find_verified =
            |sql: &str, binds: &[rusqlite::types::Value]| -> Result<Option<(i64, Value)>> {
                let mut stmt = conn.prepare(sql)?;
                let mut rows = stmt.query(rusqlite::params_from_iter(binds.iter().cloned()))?;
                while let Some(row) = rows.next()? {
                    let seq_start: i64 = row.get(0)?;
                    let row_json: String = row.get(1)?;
                    let parsed = parse_row_json(&row_json)?;
                    let item = parsed.get("item");
                    let typed_id = item
                        .and_then(|item| {
                            item.get("message_id")
                                .or_else(|| item.get("messageId"))
                                .or_else(|| item.get("clientMessageId"))
                        })
                        .and_then(Value::as_str);
                    if typed_id == Some(message_id) {
                        return Ok(Some((seq_start, parsed)));
                    }
                }
                Ok(None)
            };
        let indexed_cut = find_verified(
            "SELECT seq_start, row FROM timeline_rows \
             WHERE scope_id = ? AND retired_by IS NULL AND item_type = 'user_message' \
             AND client_message_id = ? ORDER BY seq_start",
            &[record.id.into(), message_id.to_string().into()],
        )?;
        let before = indexed_cut.as_ref().map_or(i64::MAX, |(seq, _)| *seq);
        let foreign_cut = find_verified(
            "SELECT seq_start, row FROM timeline_rows \
             WHERE scope_id = ? AND retired_by IS NULL AND item_type = 'user_message' \
             AND client_message_id IS NULL AND seq_start < ? \
             AND COALESCE(json_extract(row, '$.item.message_id'), \
                          json_extract(row, '$.item.messageId'), \
                          json_extract(row, '$.item.clientMessageId')) = ? \
             ORDER BY seq_start",
            &[
                record.id.into(),
                before.into(),
                message_id.to_string().into(),
            ],
        )?;
        let cut = foreign_cut.or(indexed_cut);
        let Some((cut_seq, row)) = cut else {
            return Ok(None);
        };
        // Grouped ordinal (loop 59 unit 6): consecutive user
        // rows sharing a batch id count as the one provider
        // user message the joined dispatch was, so the
        // ordinal matches the provider-side user-message
        // ordinal fork resolution counts. A non-head member's
        // ordinal is its group's index (the head counted in
        // the group starts before it).
        let mut ordinal: i64 = conn.query_row(
            "SELECT COUNT(*) FROM ( \
               SELECT json_extract(row, '$.item.batch_id') AS batch_id, \
                      LAG(json_extract(row, '$.item.batch_id')) OVER (ORDER BY seq_start) AS prev_batch \
               FROM timeline_rows \
               WHERE scope_id = ?1 AND retired_by IS NULL \
               AND item_type = 'user_message' AND seq_start < ?2) \
             WHERE batch_id IS NULL OR prev_batch IS NULL OR batch_id <> prev_batch",
            params![record.id, cut_seq],
            |row| row.get(0),
        )?;
        {
            let target_batch = row
                .get("item")
                .and_then(|item| item.get("batch_id"))
                .and_then(Value::as_str);
            if let Some(target_batch) = target_batch {
                let prev_batch: Option<Option<String>> = conn
                    .query_row(
                        "SELECT json_extract(row, '$.item.batch_id') FROM timeline_rows \
                         WHERE scope_id = ?1 AND retired_by IS NULL \
                         AND item_type = 'user_message' AND seq_start < ?2 \
                         ORDER BY seq_start DESC LIMIT 1",
                        params![record.id, cut_seq],
                        |row| row.get(0),
                    )
                    .ok();
                if prev_batch.flatten().as_deref() == Some(target_batch) {
                    ordinal -= 1;
                }
            }
        }
        // Batch head: the joined provider text (members in
        // seq order). A non-head member keeps its own text —
        // providers cannot fork inside a joined message and
        // refuse it by text mismatch.
        let text = {
            let batch_id = row
                .get("item")
                .and_then(|item| item.get("batch_id"))
                .and_then(Value::as_str)
                .map(str::to_string);
            match batch_id {
                None => None,
                Some(batch_id) => {
                    let prev_batch: Option<Option<String>> = conn
                        .query_row(
                            "SELECT json_extract(row, '$.item.batch_id') FROM timeline_rows \
                             WHERE scope_id = ?1 AND retired_by IS NULL \
                             AND item_type = 'user_message' AND seq_start < ?2 \
                             ORDER BY seq_start DESC LIMIT 1",
                            params![record.id, cut_seq],
                            |row| row.get(0),
                        )
                        .ok();
                    if prev_batch.flatten().as_deref() == Some(batch_id.as_str()) {
                        None
                    } else {
                        let mut stmt = conn.prepare(
                            "SELECT json_extract(row, '$.item.text') FROM timeline_rows \
                             WHERE scope_id = ?1 AND retired_by IS NULL \
                             AND item_type = 'user_message' AND seq_start >= ?2 \
                             AND json_extract(row, '$.item.batch_id') = ?3 \
                             ORDER BY seq_start",
                        )?;
                        let texts = stmt
                            .query_map(params![record.id, cut_seq, batch_id], |row| {
                                row.get::<_, Option<String>>(0)
                            })?
                            .collect::<std::result::Result<Vec<_>, _>>()?;
                        let texts: Vec<String> = texts.into_iter().flatten().collect();
                        (texts.len() > 1).then(|| texts.join("\n"))
                    }
                }
            }
        };
        let removed = Self::count_active_known_from(&conn, record.id, cut_seq, known_item_types)?;
        Ok(Some(RewindCut {
            row,
            ordinal,
            removed,
            text,
        }))
    }

    fn count_active_known_from(
        conn: &Connection,
        scope_id: i64,
        from_seq: i64,
        known_item_types: &[&str],
    ) -> Result<i64> {
        if known_item_types.is_empty() {
            return Ok(0);
        }
        let placeholders = vec!["?"; known_item_types.len()].join(",");
        let sql = format!(
            "SELECT COUNT(*) FROM timeline_rows \
             WHERE scope_id = ? AND retired_by IS NULL AND seq_start >= ? \
             AND item_type IN ({placeholders})"
        );
        let mut binds: Vec<rusqlite::types::Value> = vec![scope_id.into(), from_seq.into()];
        binds.extend(
            known_item_types
                .iter()
                .map(|t| rusqlite::types::Value::Text((*t).to_string())),
        );
        Ok(conn.query_row(&sql, rusqlite::params_from_iter(binds), |row| row.get(0))?)
    }

    /// Whether any active typed row sits at/after `from_seq`
    /// (journal reconcile: is there anything left to retire?).
    /// Unknown foreign rows do not count, matching the typed
    /// load the reconcile used to scan.
    pub fn has_active_from(
        &self,
        scope: &TimelineScope,
        from_seq: i64,
        known_item_types: &[&str],
    ) -> Result<bool> {
        let conn = self.reader();
        let record = require_scope(&conn, scope)?;
        if known_item_types.is_empty() {
            return Ok(false);
        }
        let placeholders = vec!["?"; known_item_types.len()].join(",");
        let sql = format!(
            "SELECT EXISTS(SELECT 1 FROM timeline_rows \
             WHERE scope_id = ? AND retired_by IS NULL AND seq_start >= ? \
             AND item_type IN ({placeholders}))"
        );
        let mut binds: Vec<rusqlite::types::Value> = vec![record.id.into(), from_seq.into()];
        binds.extend(
            known_item_types
                .iter()
                .map(|t| rusqlite::types::Value::Text((*t).to_string())),
        );
        let exists: i64 =
            conn.query_row(&sql, rusqlite::params_from_iter(binds), |row| row.get(0))?;
        Ok(exists != 0)
    }

    /// One page of the active tail: the `limit` newest active
    /// rows after skipping `offset` newest, returned
    /// oldest-first with streamed text folded in (the mirror
    /// rebuild after a retire). Callers page with a growing
    /// offset when unknown foreign rows in a page leave the
    /// typed tail short of its cap.
    pub fn read_rows_tail_page(
        &self,
        scope: &TimelineScope,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<Value>> {
        let conn = self.reader();
        let record = require_scope(&conn, scope)?;
        let mut stmt = conn.prepare_cached(
            "SELECT row FROM timeline_rows \
             WHERE scope_id = ?1 AND retired_by IS NULL \
             ORDER BY seq_start DESC LIMIT ?2 OFFSET ?3",
        )?;
        let records = stmt.query_map(
            params![
                record.id,
                i64::try_from(limit).unwrap_or(i64::MAX),
                i64::try_from(offset).unwrap_or(i64::MAX)
            ],
            read_row_record,
        )?;
        let mut rows = Vec::new();
        for r in records {
            rows.push(parse_row(&r?)?);
        }
        drop(stmt);
        let mut out = with_text_batch(&conn, record.id, rows)?;
        out.reverse();
        Ok(out)
    }

    /// One forward page of active rows: the `limit` oldest
    /// active rows with `seq_start` past `after_seq_start`
    /// (`None` reads from the first row, including any foreign
    /// row at a non-positive seq), oldest-first with streamed
    /// text folded in. The fork copy pages a whole history
    /// through this cursor instead of loading it at once; the
    /// caller advances the cursor to the last returned row's
    /// `seqStart`, so unknown foreign rows in a page are
    /// paged past exactly once even though typed readers skip
    /// them.
    pub fn read_rows_page_after(
        &self,
        scope: &TimelineScope,
        after_seq_start: Option<i64>,
        limit: usize,
    ) -> Result<Vec<Value>> {
        let conn = self.reader();
        let record = require_scope(&conn, scope)?;
        let mut stmt = conn.prepare_cached(
            "SELECT row FROM timeline_rows \
             WHERE scope_id = ?1 AND retired_by IS NULL AND seq_start > ?2 \
             ORDER BY seq_start LIMIT ?3",
        )?;
        let records = stmt.query_map(
            params![
                record.id,
                after_seq_start.unwrap_or(i64::MIN),
                i64::try_from(limit).unwrap_or(i64::MAX)
            ],
            read_row_record,
        )?;
        let mut rows = Vec::new();
        for r in records {
            rows.push(parse_row(&r?)?);
        }
        drop(stmt);
        with_text_batch(&conn, record.id, rows)
    }

    pub fn last_item(&self, scope: &TimelineScope) -> Result<Option<Value>> {
        let conn = self.reader();
        let record = require_scope(&conn, scope)?;
        let Some(last) = last_source_range(&conn, record.id)? else {
            return Ok(None);
        };
        if last.end_seq != record.next_seq.saturating_sub(1) {
            return Ok(None);
        }
        let Some(row_seq_start) = last.row_seq_start else {
            return Ok(None);
        };
        let row = read_row(&conn, record.id, row_seq_start)?;
        Ok(row.get("item").cloned())
    }

    /// The last assistant message text, if any.
    ///
    /// Deprecated: no production caller. Page the tail with
    /// [`Self::read_rows_tail_page`] instead. Removal (or a
    /// cfg gate) is an owner decision; the helper stays
    /// available, warning only.
    ///
    /// Scan bound: the backward walk stops at the first
    /// non-assistant/notification row and, mirroring
    /// `last_assistant_message_from_rows`, at the first row
    /// that does not continue the newest assistant message
    /// (a skippable notification does not stop it) — older
    /// history past that break is never read. What remains
    /// unbounded is the trailing run itself: a last message
    /// split into arbitrarily many continuing chunks, or
    /// arbitrarily many skippable notifications interleaved
    /// with them, is materialized whole, because any cap
    /// there would silently truncate the returned text.
    /// Callers that need a hard bound must page the tail
    /// and apply their own budget.
    #[deprecated(note = "no production caller; page the tail with read_rows_tail_page instead")]
    pub fn last_assistant_message(&self, scope: &TimelineScope) -> Result<Option<String>> {
        let conn = self.reader();
        let record = require_scope(&conn, scope)?;
        let last_seq_start: Option<i64> = conn.query_row(
                "SELECT seq_start FROM timeline_rows WHERE scope_id = ? AND retired_by IS NULL AND item_type = 'assistant_message' ORDER BY seq_start DESC LIMIT 1",
                params![record.id],
                |row| row.get(0),
            )
            .optional()?;
        let Some(last_seq_start) = last_seq_start else {
            return Ok(None);
        };
        let mut stmt = conn.prepare_cached(
            "SELECT item_type, row FROM timeline_rows WHERE scope_id = ? AND retired_by IS NULL AND seq_start <= ? ORDER BY seq_start DESC",
        )?;
        let records = stmt.query_map(params![record.id, last_seq_start], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        let mut parsed_rows: Vec<Value> = Vec::new();
        // Newest assistant row collected so far; the scan
        // stops where `last_assistant_message_from_rows`
        // would break, instead of parsing (and text-assembling)
        // the whole trailing assistant/notification run only
        // for that fold to discard everything past the break.
        let mut next_assistant: Option<Value> = None;
        for record_row in records {
            let (item_type_str, row_json) = record_row?;
            if item_type_str != "assistant_message" && item_type_str != "notification" {
                break;
            }
            let row = parse_row_json(&row_json)?;
            if let Some(next_row) = next_assistant.as_ref() {
                if !continues_assistant_rows(&row, next_row) {
                    let is_notification =
                        row["item"].get("type").and_then(Value::as_str) == Some("notification");
                    let skippable = is_notification
                        && next_row["item"].get("messageId").is_some()
                        && (row.get("turnId").is_none()
                            || row.get("turnId") == next_row.get("turnId"));
                    if !skippable {
                        break;
                    }
                }
            }
            if row["item"].get("type").and_then(Value::as_str) == Some("assistant_message") {
                next_assistant = Some(row.clone());
            }
            parsed_rows.push(row);
        }
        drop(stmt);
        let rows = with_text_batch(&conn, record.id, parsed_rows)?;
        // rows are newest-first; readLastAssistantMessage expects that order.
        Ok(last_assistant_message_from_rows(&rows))
    }

    pub fn retired_rows(&self, scope: &TimelineScope) -> Result<Vec<Value>> {
        let conn = self.reader();
        let record = require_scope(&conn, scope)?;
        let mut stmt = conn.prepare_cached(
            "SELECT row FROM timeline_rows WHERE scope_id = ? AND retired_by IS NOT NULL ORDER BY retired_by, seq_start",
        )?;
        let records = stmt.query_map(params![record.id], read_row_record)?;
        let mut rows = Vec::new();
        for r in records {
            rows.push(parse_row(&r?)?);
        }
        drop(stmt);
        with_text_batch(&conn, record.id, rows)
    }
}

/// TEMP staging table for [`StagedTimelineReplace`]. Qualified
/// with `temp.` at every use so it can never shadow (or be
/// shadowed by) a main-database table of the same name.
pub(crate) const STAGING_TABLE: &str = "agents_timeline_migration_staging";

const STAGING_INSERT_SQL: &str =
    "INSERT OR REPLACE INTO temp.agents_timeline_migration_staging (seq, row_json) VALUES (?1, ?2)";

/// Staging inserts commit in batches bounded by both row count
/// and staged bytes, so neither a huge row count nor a few huge
/// rows hold one transaction (or its page cache) open for the
/// whole stream. A single row larger than the byte bound still
/// stages alone in its batch.
const STAGING_BATCH_ROWS: usize = 8192;
const STAGING_BATCH_BYTES: usize = 16 * 1024 * 1024;

/// What a committed [`StagedTimelineReplace`] did.
#[derive(Clone, Debug, PartialEq)]
pub struct StagedReplaceOutcome {
    pub head: TimelineHead,
    /// Unique staged seqs folded into the scope.
    pub rows_staged: usize,
    /// Highest staged seq, or 0 when nothing was staged.
    pub max_seq: i64,
    /// `max_seq + 1` (1 when nothing was staged).
    pub next_seq: i64,
}

/// Streaming replace of one timeline scope, staged on disk
/// instead of in RAM.
///
/// The caller parses/validates its source one row at a time and
/// hands each kernel source row to
/// [`stage_source_row`](Self::stage_source_row), which
/// `INSERT OR REPLACE`s it into a TEMP staging table keyed by
/// `seq` (a later row with the same seq wins) in batched
/// transactions. The existing scope is untouched while staging,
/// so a validation failure anywhere in the source leaves it
/// exactly as it was. [`commit_replace`](Self::commit_replace)
/// then, in one IMMEDIATE transaction, deletes the old scope
/// and cursor-iterates the staging table in ascending `seq`
/// order, folding each row incrementally through the same
/// `fold_source_row` the append path uses — identity folds,
/// assistant/reasoning continuation, steered merge,
/// provider-switch segment reset, span and source-range
/// coverage all land exactly as if the rows had been appended
/// in seq order. RAM stays O(one row plus fold state)
/// regardless of history size; the staging table spills through
/// SQLite's page cache to its temp file.
///
/// Dropping the handle without committing aborts: the pending
/// batch rolls back and the staging table is dropped.
pub struct StagedTimelineReplace<'a> {
    backend: &'a SqliteTimelineBackend,
    /// Writer lock held for the staging duration; the TEMP
    /// staging table lives on this connection.
    conn: std::sync::MutexGuard<'a, Connection>,
    /// A deferred batch transaction is open on `conn`
    /// (managed with explicit BEGIN/COMMIT because the
    /// transaction spans `stage_source_row` calls).
    tx_open: bool,
    pending_rows: usize,
    pending_bytes: usize,
    cleaned: bool,
    /// Epoch for the replacement scope; `None` mints a
    /// fresh one at commit (migration). Seeded creates pin
    /// the seed's epoch instead.
    epoch: Option<String>,
    /// Lower bound for the replacement scope's `next_seq`;
    /// `None` means `max_seq + 1`. Seeded creates pass the
    /// seed floor so a gap before the first append survives.
    next_seq_floor: Option<i64>,
}

impl StagedTimelineReplace<'_> {
    /// Pin the replacement scope's epoch (seeded creates).
    pub fn with_epoch(mut self, epoch: String) -> Self {
        self.epoch = Some(epoch);
        self
    }

    /// Pin the replacement scope's `next_seq` floor (seeded
    /// creates): the committed `next_seq` is the floor when
    /// nothing was staged, else `max(floor, max_seq + 1)`.
    pub fn with_next_seq_floor(mut self, floor: i64) -> Self {
        self.next_seq_floor = Some(floor);
        self
    }
    /// Stage one kernel source row (`{"seq", "timestamp",
    /// "turnId"?, "item"}` as JSON text). A row staged later
    /// with the same `seq` replaces the earlier one.
    pub fn stage_source_row(&mut self, seq: i64, row_json: &str) -> Result<()> {
        // Seqs are 1-based and `next_seq = max_seq + 1` must
        // stay representable (migration validates with line
        // context first; this keeps the invariant for any
        // caller).
        if !(1..i64::MAX).contains(&seq) {
            return Err(TimelineError::Message(format!(
                "staged timeline row has corrupt seq {seq}"
            )));
        }
        if !self.tx_open {
            // DEFERRED: staging writes only the TEMP database,
            // so parsing a large source must not hold the main
            // database's write lock between batches. The final
            // replace takes the IMMEDIATE transaction.
            self.conn.execute_batch("BEGIN DEFERRED")?;
            self.tx_open = true;
        }
        {
            let mut stmt = self.conn.prepare_cached(STAGING_INSERT_SQL)?;
            stmt.execute(params![seq, row_json])?;
        }
        self.pending_rows += 1;
        self.pending_bytes = self.pending_bytes.saturating_add(row_json.len());
        if self.pending_rows >= STAGING_BATCH_ROWS || self.pending_bytes >= STAGING_BATCH_BYTES {
            self.flush_batch()?;
        }
        Ok(())
    }

    fn flush_batch(&mut self) -> Result<()> {
        if self.tx_open {
            self.conn.execute_batch("COMMIT")?;
            self.tx_open = false;
        }
        self.pending_rows = 0;
        self.pending_bytes = 0;
        Ok(())
    }

    /// Replace `scope` with the staged rows in one transaction:
    /// delete the old scope, then fold the staging cursor in
    /// ascending `seq` order into a fresh scope (new epoch
    /// unless pinned with [`Self::with_epoch`], counters
    /// reset, `next_seq` after the highest staged seq or at
    /// the [`Self::with_next_seq_floor`] floor). Any failure
    /// rolls the whole replace back, leaving the pre-existing
    /// scope untouched; the staging table is dropped either
    /// way.
    pub fn commit_replace(mut self, scope: &TimelineScope) -> Result<StagedReplaceOutcome> {
        let result = self.commit_replace_inner(scope);
        self.cleanup();
        result
    }

    fn commit_replace_inner(&mut self, scope: &TimelineScope) -> Result<StagedReplaceOutcome> {
        self.flush_batch()?;
        let (rows_staged, max_seq): (i64, i64) = self.conn.query_row(
            &format!("SELECT COUNT(*), COALESCE(MAX(seq), 0) FROM temp.{STAGING_TABLE}"),
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let next_seq = if rows_staged == 0 {
            self.next_seq_floor.unwrap_or(1)
        } else {
            checked_inc("next_seq", max_seq)?.max(self.next_seq_floor.unwrap_or(1))
        };
        let tx = SqliteTimelineBackend::begin_on(&self.conn)?;
        if let Some(existing) = find_scope(&tx, scope)? {
            // Explicit dependent deletes, not FK cascade alone:
            // the replace must clear the old scope's rows even
            // on a connection where foreign_keys is off, and a
            // reused scope id must never collide with orphans.
            for table in [
                "timeline_rows",
                "timeline_text",
                "timeline_source_ranges",
                "timeline_retirements",
                "timeline_retired_keys",
            ] {
                tx.execute(
                    &format!("DELETE FROM {table} WHERE scope_id = ?1"),
                    params![existing.id],
                )?;
            }
            tx.execute(
                "DELETE FROM timeline_scopes WHERE id = ?1",
                params![existing.id],
            )?;
        }
        let mut record = ScopeRecord {
            id: 0,
            epoch: self.epoch.clone().unwrap_or_else(default_uuid),
            next_seq,
            min_seq: 0,
            active_count: 0,
            active_max_seq_end: 0,
            retirement_count: 0,
            rewind: None,
            provider_switch: None,
            active_segment_start_seq: 0,
            descriptor: None,
            child_retired: 0,
            last_covered_range: None,
        };
        record.id = tx.query_row(
            "INSERT INTO timeline_scopes (agent_id, subagent_id, epoch, next_seq, min_seq, active_count, active_max_seq_end, retirement_count, active_segment_start_seq) VALUES (?1, ?2, ?3, ?4, 0, 0, 0, 0, 0) RETURNING id",
            params![scope.agent_id, scope.subagent_id, record.epoch, record.next_seq],
            |row| row.get(0),
        )?;
        // Cursor-iterate the staging table in seq order, one
        // row in RAM at a time, folding into the new scope.
        // Writes go to the main tables, never the table being
        // read, so the cursor stays valid across each fold.
        {
            let mut stmt = tx.prepare(&format!(
                "SELECT seq, row_json FROM temp.{STAGING_TABLE} ORDER BY seq"
            ))?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                let (seq, row_json): (i64, String) = (row.get(0)?, row.get(1)?);
                // Re-parse of staged rows pays the shared parse
                // budget too; refusal rolls the replace back.
                let _parse_guard = agents_js::parse_budget::shared_parse_budget()
                    .try_acquire_json(row_json.as_bytes())
                    .ok_or_else(|| {
                        TimelineError::Message(
                            "staged timeline row exceeds the shared JSON parse budget".into(),
                        )
                    })?;
                let source: Value = serde_json::from_str(&row_json).map_err(|e| {
                    TimelineError::Message(format!(
                        "corrupt staged timeline row JSON: {}",
                        crate::bound_store_parse_error(&e)
                    ))
                })?;
                if seq_of(&source, "seq") != Some(seq) {
                    return Err(TimelineError::Message(format!(
                        "staged timeline row seq mismatch: staged under {seq}"
                    )));
                }
                if record.min_seq == 0 {
                    record.min_seq = seq;
                }
                fold_source_row_owned(&tx, &mut record, source)?;
            }
        }
        save_scope_counters(&tx, &record)?;
        let head = describe(&record)?;
        tx.commit()?;
        Ok(StagedReplaceOutcome {
            head,
            rows_staged: usize::try_from(rows_staged).unwrap_or(usize::MAX),
            max_seq,
            next_seq,
        })
    }

    /// Roll back any pending batch and drop the staging table.
    /// Best-effort: a leftover table is dropped by the next
    /// `begin_staged_replace` on this connection, and TEMP
    /// tables die with the connection regardless.
    fn cleanup(&mut self) {
        if self.cleaned {
            return;
        }
        self.cleaned = true;
        if self.tx_open {
            let _ = self.conn.execute_batch("ROLLBACK");
            self.tx_open = false;
        }
        self.backend
            .staging_active
            .store(false, std::sync::atomic::Ordering::SeqCst);
        let _ = self
            .conn
            .execute_batch(&format!("DROP TABLE IF EXISTS temp.{STAGING_TABLE}"));
    }
}

impl Drop for StagedTimelineReplace<'_> {
    fn drop(&mut self) {
        self.cleanup();
    }
}

fn unknown_message(scope: &TimelineScope) -> TimelineError {
    // Caller-supplied ids: bounded + sanitized like every
    // other log field, so a planted id cannot forge log
    // lines or build a megabyte error.
    let agent_id =
        agents_text::log_sanitize::log_field_capped(&scope.agent_id, crate::MAX_STORE_ECHO_BYTES);
    let message = match &scope.subagent_id {
        None => format!("Unknown agent '{agent_id}'"),
        Some(subagent_id) => format!(
            "Unknown timeline '{agent_id}/{}'",
            agents_text::log_sanitize::log_field_capped(subagent_id, crate::MAX_STORE_ECHO_BYTES)
        ),
    };
    TimelineError::UnknownTimeline(message)
}

fn json_string(value: &Value) -> String {
    serde_json::to_string(value).expect("json value serializes")
}

fn parse_json(text: &str) -> Result<Value> {
    serde_json::from_str(text).map_err(|e| {
        TimelineError::Message(format!(
            "corrupt timeline scope JSON: {}",
            crate::bound_store_parse_error(&e)
        ))
    })
}

/// Fail-closed parse for stored timeline rows: corrupt JSON (or
/// a non-object row) is an error, never a silent `Null` row that
/// later reads as an empty/missing timeline entry.
fn parse_row_json(text: &str) -> Result<Value> {
    let value: Value = serde_json::from_str(text).map_err(|e| {
        TimelineError::Message(format!(
            "corrupt timeline row JSON: {}",
            crate::bound_store_parse_error(&e)
        ))
    })?;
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
        last_covered_range: None,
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
                agents_text::log_sanitize::log_field_capped(
                    &scope.agent_id,
                    crate::MAX_STORE_ECHO_BYTES
                )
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

/// Execute through the connection's prepared-statement cache:
/// the fold path runs these statements once per source row, and
/// re-parsing the SQL per row dominates a large staged import
/// (and a large append batch) in debug builds.
fn exec_cached(sql: &Connection, statement: &str, params: impl rusqlite::Params) -> Result<()> {
    let mut stmt = sql.prepare_cached(statement)?;
    stmt.execute(params)?;
    Ok(())
}

/// `query_row` through the prepared-statement cache, for the
/// fixed-shape point queries the fetch page selection runs on
/// every page. Returns the rusqlite result so callers keep
/// `.optional()` for the no-row case.
fn query_row_cached<T>(
    sql: &Connection,
    statement: &str,
    params: impl rusqlite::Params,
    f: impl FnOnce(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    let mut stmt = sql.prepare_cached(statement)?;
    stmt.query_row(params, f)
}

fn last_source_range(sql: &Connection, scope_id: i64) -> Result<Option<SourceRangeRecord>> {
    let mut stmt = sql.prepare_cached("SELECT start_seq,end_seq,row_seq_start FROM timeline_source_ranges WHERE scope_id=?1 ORDER BY start_seq DESC LIMIT 1")?;
    Ok(stmt
        .query_row(params![scope_id], |r| {
            Ok(SourceRangeRecord {
                start_seq: r.get(0)?,
                end_seq: r.get(1)?,
                row_seq_start: r.get(2)?,
            })
        })
        .optional()?)
}
fn insert_source_range(
    sql: &Connection,
    scope_id: i64,
    start: i64,
    end: i64,
    row_start: Option<i64>,
) -> Result<()> {
    exec_cached(sql, "INSERT INTO timeline_source_ranges (scope_id,start_seq,end_seq,row_seq_start) VALUES (?1,?2,?3,?4)", params![scope_id,start,end,row_start])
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
    exec_cached(sql, "INSERT INTO timeline_rows (scope_id,seq_start,seq_end,retired_by,span_start,identity,identity_live,turn_id,turn_trigger,item_type,client_message_id,row) VALUES (?1,?2,?3,NULL,?4,?5,?6,?7,?8,?9,?10,?11)",
      params![scope_id, seq_of(row,"seqStart").unwrap_or(0), seq_of(row,"seqEnd").unwrap_or(0), if span_start{1}else{0}, agents_timeline::timeline_identity::timeline_item_identity(item), if identity_live{1}else{0}, row.get("turnId").and_then(Value::as_str).map(str::to_string), if agents_timeline::timeline_turn::is_timeline_turn_trigger_item(item){1}else{0}, item.get("type").and_then(Value::as_str).unwrap_or(""), cmid, encode_row(row)])
}
fn save_row(sql: &Connection, scope_id: i64, row: &Value) -> Result<()> {
    let item = &row["item"];
    exec_cached(sql, "UPDATE timeline_rows SET seq_end=?1,turn_id=?2,turn_trigger=?3,row=?4 WHERE scope_id=?5 AND seq_start=?6",
      params![seq_of(row,"seqEnd").unwrap_or(0), row.get("turnId").and_then(Value::as_str).map(str::to_string), if agents_timeline::timeline_turn::is_timeline_turn_trigger_item(item){1}else{0}, encode_row(row), scope_id, seq_of(row,"seqStart").unwrap_or(0)])
}
fn insert_text(
    sql: &Connection,
    scope_id: i64,
    seq_start: i64,
    seq: i64,
    row: &Value,
) -> Result<()> {
    exec_cached(
        sql,
        "INSERT INTO timeline_text (scope_id,seq_start,seq,text_json) VALUES (?1,?2,?3,?4)",
        params![
            scope_id,
            seq_start,
            seq,
            json_string(&json!(item_text(&row["item"])))
        ],
    )
}
/// Bind-list chunk for batched `IN (...)` reads: well under
/// SQLite's variable limit on every build, large enough that
/// a fetch page (default limit 200) is a single query.
const BATCH_IN_CHUNK: usize = 500;

fn in_placeholders(count: usize) -> String {
    vec!["?"; count].join(",")
}

/// Fold streamed text into one row (single-row callers:
/// turn-metrics stamp, last item). Page reads use
/// [`with_text_batch`] instead of paying a prepare + query
/// per assistant/reasoning row.
fn with_text(sql: &Connection, scope_id: i64, row: Value) -> Result<Value> {
    Ok(with_text_batch(sql, scope_id, vec![row])?
        .into_iter()
        .next()
        .expect("one row in, one row out"))
}

/// Fold streamed text into a page of rows with one batched
/// `timeline_text` query per [`BATCH_IN_CHUNK`] text rows
/// instead of a prepare + query per row. The `IN` list is
/// exactly the assistant/reasoning rows' `seqStart`s, so the
/// chunk set read is the same set the per-row queries read:
/// chunks of retired or non-text rows in the same seq span
/// are never touched (a corrupt chunk there cannot fail the
/// page), a text row with no chunks assembles to `""`, and
/// chunks concatenate in `seq` order per row.
fn with_text_batch(sql: &Connection, scope_id: i64, mut rows: Vec<Value>) -> Result<Vec<Value>> {
    let mut text_seq_starts: Vec<i64> = Vec::new();
    let mut seen: std::collections::HashSet<i64> = std::collections::HashSet::new();
    let mut duplicate_text_seq_start = false;
    for row in &rows {
        let item_type = row
            .get("item")
            .and_then(|item| item.get("type"))
            .and_then(Value::as_str)
            .unwrap_or("");
        if is_text_item_type(item_type) {
            let seq_start = seq_of(row, "seqStart").unwrap_or(0);
            if seen.insert(seq_start) {
                text_seq_starts.push(seq_start);
            } else {
                duplicate_text_seq_start = true;
            }
        }
    }
    if text_seq_starts.is_empty() {
        return Ok(rows);
    }
    let mut text_by_seq_start: std::collections::HashMap<i64, String> =
        std::collections::HashMap::with_capacity(text_seq_starts.len());
    for chunk in text_seq_starts.chunks(BATCH_IN_CHUNK) {
        let query = format!(
            "SELECT seq_start, text_json FROM timeline_text \
             WHERE scope_id = ? AND seq_start IN ({}) ORDER BY seq_start, seq",
            in_placeholders(chunk.len())
        );
        let mut stmt = sql.prepare_cached(&query)?;
        let mut binds: Vec<rusqlite::types::Value> = Vec::with_capacity(chunk.len() + 1);
        binds.push(scope_id.into());
        binds.extend(chunk.iter().copied().map(rusqlite::types::Value::from));
        let chunks = stmt.query_map(rusqlite::params_from_iter(binds), |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
        })?;
        for chunk_row in chunks {
            let (seq_start, text_json) = chunk_row?;
            let text: String = serde_json::from_str(&text_json).map_err(|e| {
                TimelineError::Message(format!(
                    "corrupt timeline text JSON: {}",
                    crate::bound_store_parse_error(&e)
                ))
            })?;
            text_by_seq_start
                .entry(seq_start)
                .or_default()
                .push_str(&text);
        }
    }
    for row in &mut rows {
        let item_type = row
            .get("item")
            .and_then(|item| item.get("type"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        if !is_text_item_type(&item_type) {
            continue;
        }
        let seq_start = seq_of(row, "seqStart").unwrap_or(0);
        // Move the assembled text out on the unique-row fast
        // path; a duplicate seqStart (foreign rows sharing an
        // anchor) clones so every copy carries the full text,
        // as the per-row fold gave each of them.
        let text = if duplicate_text_seq_start {
            text_by_seq_start
                .get(&seq_start)
                .cloned()
                .unwrap_or_default()
        } else {
            text_by_seq_start.remove(&seq_start).unwrap_or_default()
        };
        if let Some(item) = row
            .as_object_mut()
            .and_then(|object| object.get_mut("item"))
            .and_then(Value::as_object_mut)
        {
            item.insert("text".into(), json!(text));
        }
    }
    Ok(rows)
}

fn read_row(sql: &Connection, scope_id: i64, seq_start: i64) -> Result<Value> {
    let mut stmt =
        sql.prepare_cached("SELECT row FROM timeline_rows WHERE scope_id=?1 AND seq_start=?2")?;
    let rec: RowRecord = stmt.query_row(params![scope_id, seq_start], read_row_record)?;
    with_text(sql, scope_id, parse_row(&rec)?)
}

/// Batch-read rows by `seq_start` (the `select_after`
/// anchors, sorted ascending and deduped by the caller):
/// one `IN` query per chunk plus the batched text fold,
/// returned in anchor order. A missing anchor row is the
/// same `QueryReturnedNoRows` the per-anchor `read_row`
/// raised — corrupt source ranges fail closed instead of
/// silently dropping an entry from the page.
fn read_rows_by_seq_start(
    sql: &Connection,
    scope_id: i64,
    seq_starts: &[i64],
) -> Result<Vec<Value>> {
    let mut rows: Vec<Value> = Vec::with_capacity(seq_starts.len());
    for chunk in seq_starts.chunks(BATCH_IN_CHUNK) {
        let query = format!(
            "SELECT seq_start, row FROM timeline_rows \
             WHERE scope_id = ? AND seq_start IN ({}) ORDER BY seq_start",
            in_placeholders(chunk.len())
        );
        let mut stmt = sql.prepare_cached(&query)?;
        let mut binds: Vec<rusqlite::types::Value> = Vec::with_capacity(chunk.len() + 1);
        binds.push(scope_id.into());
        binds.extend(chunk.iter().copied().map(rusqlite::types::Value::from));
        let records = stmt.query_map(rusqlite::params_from_iter(binds), |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
        })?;
        let mut found: Vec<(i64, String)> = Vec::with_capacity(chunk.len());
        for record in records {
            found.push(record?);
        }
        if found.len() != chunk.len()
            || found
                .iter()
                .zip(chunk.iter())
                .any(|((found_seq, _), anchor)| found_seq != anchor)
        {
            return Err(TimelineError::Sqlite(rusqlite::Error::QueryReturnedNoRows));
        }
        for (_, row_json) in found {
            rows.push(parse_row_json(&row_json)?);
        }
    }
    with_text_batch(sql, scope_id, rows)
}

fn read_active_rows(
    sql: &Connection,
    scope_id: i64,
    from_seq: Option<i64>,
    before_seq: Option<i64>,
) -> Result<Vec<Value>> {
    let from = from_seq.unwrap_or(i64::MIN / 4);
    let before = before_seq.unwrap_or(i64::MAX / 4);
    let mut stmt = sql.prepare_cached("SELECT row FROM timeline_rows WHERE scope_id=?1 AND retired_by IS NULL AND seq_start>=?2 AND seq_start<?3 ORDER BY seq_start")?;
    let records = stmt.query_map(params![scope_id, from, before], read_row_record)?;
    let mut rows = Vec::new();
    for record in records {
        rows.push(parse_row(&record?)?);
    }
    drop(stmt);
    with_text_batch(sql, scope_id, rows)
}
fn last_active_text_row(sql: &Connection, scope_id: i64) -> Result<Option<Value>> {
    let mut stmt = sql.prepare_cached("SELECT CASE WHEN item_type IN ('assistant_message','reasoning') THEN row END AS row FROM timeline_rows WHERE scope_id=?1 AND retired_by IS NULL ORDER BY seq_start DESC LIMIT 1")?;
    let v: Option<Option<String>> = stmt.query_row(params![scope_id], |r| r.get(0)).optional()?;
    Ok(match v {
        Some(Some(t)) => Some(parse_row_json(&t)?),
        _ => None,
    })
}
fn find_identity_row(sql: &Connection, scope_id: i64, identity: &str) -> Result<Option<RowRecord>> {
    let mut stmt = sql.prepare_cached(
        "SELECT row FROM timeline_rows WHERE scope_id=?1 AND identity=?2 AND identity_live=1",
    )?;
    Ok(stmt
        .query_row(params![scope_id, identity], read_row_record)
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

/// Delete retired rows' payload storage (rows + text
/// chunks) for every retirement older than the newest
/// `retention` retirements of this scope (loop 59 H3a).
/// Retirement records, retired keys, and source ranges
/// stay: stale-cursor clients still reset on the
/// retirement-count mismatch, late arrivals still dedupe
/// on the keys, and `select_after` coverage is unchanged
/// (retired ranges were already nulled at retire time).
/// Only the dead payloads — unrecoverable by design past
/// the retention window — go.
fn purge_retired_payloads(tx: &Transaction<'_>, scope_id: i64, retention: usize) -> Result<()> {
    let retention = i64::try_from(retention).unwrap_or(i64::MAX);
    tx.execute(
        "DELETE FROM timeline_text WHERE scope_id = ?1 AND seq_start IN ( \
           SELECT seq_start FROM timeline_rows \
           WHERE scope_id = ?1 AND retired_by IS NOT NULL AND retired_by NOT IN ( \
             SELECT seq FROM timeline_retirements WHERE scope_id = ?1 ORDER BY seq DESC LIMIT ?2 \
           ) \
         )",
        params![scope_id, retention],
    )?;
    tx.execute(
        "DELETE FROM timeline_rows \
         WHERE scope_id = ?1 AND retired_by IS NOT NULL AND retired_by NOT IN ( \
           SELECT seq FROM timeline_retirements WHERE scope_id = ?1 ORDER BY seq DESC LIMIT ?2 \
         )",
        params![scope_id, retention],
    )?;
    Ok(())
}

/// Durable active payload bytes for one scope: stored row
/// JSON bytes plus streamed text chunk bytes of active
/// rows. `CAST(... AS BLOB)` makes `LENGTH` count bytes,
/// not characters.
fn active_durable_bytes(sql: &Connection, scope_id: i64) -> Result<i64> {
    let rows: i64 = sql.query_row(
        "SELECT COALESCE(SUM(LENGTH(CAST(row AS BLOB))),0) FROM timeline_rows \
         WHERE scope_id = ?1 AND retired_by IS NULL",
        params![scope_id],
        |row| row.get(0),
    )?;
    let text: i64 = sql.query_row(
        "SELECT COALESCE(SUM(LENGTH(CAST(t.text_json AS BLOB))),0) \
         FROM timeline_text t JOIN timeline_rows r \
           ON r.scope_id = t.scope_id AND r.seq_start = t.seq_start \
         WHERE t.scope_id = ?1 AND r.retired_by IS NULL",
        params![scope_id],
        |row| row.get(0),
    )?;
    Ok(rows.saturating_add(text))
}

/// One turn segment of active history: consecutive rows
/// linked by `continues_timeline_turn` (the same grouping
/// `whole_turn_window_start` walks), with the segment's
/// durable bytes and its furthest folded `seq_end`.
struct TurnSegment {
    start_seq: i64,
    max_seq_end: i64,
    bytes: i64,
    rows: i64,
}

/// Enforce the per-agent active-history budget (loop 59
/// H3b) inside the caller's append transaction: while
/// active durable bytes exceed `budget_bytes`, drop the
/// oldest whole turn segments and advance `min_seq` to
/// the first kept row. Rules that keep reads coherent:
///
/// - The newest segment is never dropped, so the
///   in-flight turn (always the newest segment) survives
///   whole; a single turn may exceed the budget alone.
/// - A segment is droppable only when every row's folded
///   `seq_end` ends before the next segment starts. An
///   identity-folded row (tool completion landing in a
///   later turn) reaches across the boundary; dropping
///   its segment would orphan the later turn's source
///   coverage, so dropping stops there and the history
///   stays over budget rather than incoherent.
/// - Dropping deletes the rows, their text chunks, and
///   source ranges that end before the cut or anchor a
///   dropped row; the first kept row becomes a span
///   start so span walks (`span_start_at_or_before`)
///   still land. `next_seq`, retirement records, and
///   retired keys are untouched, and clients holding a
///   pre-truncation cursor hit the existing gap/reset
///   path (`cursor_seq < min_seq - 1`).
/// - Kept history always starts at a turn boundary (a
///   trigger row or a turn-id change), so provider
///   history rebuilt from the truncated timeline still
///   opens with a user turn, never mid-turn. A later
///   identity fold for a dropped row simply anchors a
///   fresh row at its own seq, as a post-retire fold does.
///
/// Counters on `record` are updated in place; the caller
/// persists them with `save_scope_counters` as usual.
fn enforce_active_history_budget(
    tx: &Transaction<'_>,
    record: &mut ScopeRecord,
    budget_bytes: usize,
) -> Result<()> {
    let budget = i64::try_from(budget_bytes).unwrap_or(i64::MAX);
    let mut total = active_durable_bytes(tx, record.id)?;
    if total <= budget {
        return Ok(());
    }
    let mut text_bytes: std::collections::HashMap<i64, i64> = std::collections::HashMap::new();
    {
        let mut stmt = tx.prepare_cached(
            "SELECT seq_start, SUM(LENGTH(CAST(text_json AS BLOB))) FROM timeline_text \
             WHERE scope_id = ?1 GROUP BY seq_start",
        )?;
        let chunks = stmt.query_map(params![record.id], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
        })?;
        for chunk in chunks {
            let (seq_start, bytes) = chunk?;
            text_bytes.insert(seq_start, bytes);
        }
    }
    let mut segments: Vec<TurnSegment> = Vec::new();
    {
        let mut stmt = tx.prepare_cached(
            "SELECT seq_start, seq_end, turn_id, turn_trigger, LENGTH(CAST(row AS BLOB)) \
             FROM timeline_rows WHERE scope_id = ?1 AND retired_by IS NULL ORDER BY seq_start",
        )?;
        let rows = stmt.query_map(params![record.id], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, i64>(4)?,
            ))
        })?;
        let mut previous_turn: Option<Option<String>> = None;
        for row in rows {
            let (seq_start, seq_end, turn_id, turn_trigger, row_bytes) = row?;
            let bytes = row_bytes.saturating_add(text_bytes.get(&seq_start).copied().unwrap_or(0));
            let continues = match &previous_turn {
                None => false,
                Some(previous) => agents_timeline::timeline_turn::continues_timeline_turn(
                    previous.as_deref(),
                    turn_id.as_deref(),
                    turn_trigger == 1,
                ),
            };
            if continues {
                let segment = segments.last_mut().expect("continues implies a segment");
                segment.max_seq_end = segment.max_seq_end.max(seq_end);
                segment.bytes = segment.bytes.saturating_add(bytes);
                segment.rows += 1;
            } else {
                segments.push(TurnSegment {
                    start_seq: seq_start,
                    max_seq_end: seq_end,
                    bytes,
                    rows: 1,
                });
            }
            previous_turn = Some(turn_id);
        }
    }
    let mut cut: Option<i64> = None;
    let mut dropped_rows: i64 = 0;
    let mut remaining = segments.len();
    for segment in &segments {
        if total <= budget || remaining <= 1 {
            break;
        }
        let next_start = segments[segments.len() - remaining + 1].start_seq;
        if segment.max_seq_end >= next_start {
            break;
        }
        total -= segment.bytes;
        dropped_rows += segment.rows;
        cut = Some(next_start);
        remaining -= 1;
    }
    let Some(cut) = cut else {
        return Ok(());
    };
    tx.execute(
        "DELETE FROM timeline_text WHERE scope_id = ?1 AND seq_start IN ( \
           SELECT seq_start FROM timeline_rows \
           WHERE scope_id = ?1 AND retired_by IS NULL AND seq_start < ?2 \
         )",
        params![record.id, cut],
    )?;
    tx.execute(
        "DELETE FROM timeline_rows WHERE scope_id = ?1 AND retired_by IS NULL AND seq_start < ?2",
        params![record.id, cut],
    )?;
    tx.execute(
        "DELETE FROM timeline_source_ranges WHERE scope_id = ?1 \
         AND (end_seq < ?2 OR (row_seq_start IS NOT NULL AND row_seq_start < ?2))",
        params![record.id, cut],
    )?;
    tx.execute(
        "UPDATE timeline_rows SET span_start = 1 WHERE scope_id = ?1 AND seq_start = ?2",
        params![record.id, cut],
    )?;
    record.min_seq = cut;
    record.active_count = record
        .active_count
        .checked_sub(dropped_rows)
        .ok_or_else(|| {
            TimelineError::Message("timeline active_count underflow; refusing to wrap".to_string())
        })?;
    record.active_max_seq_end = active_max_seq_end(tx, record.id)?;
    Ok(())
}

/// Shared retire tail for `retire` / `retire_light`, run
/// inside the caller's transaction after the suffix rows are
/// marked retired and their retired keys recorded: null the
/// suffix source ranges, record the retirement range and
/// row, flag retired children, advance the counters by
/// `retired_count`, and return the new head. Any error
/// (counter exhaustion, active_count underflow) rolls the
/// whole retire back with the transaction.
fn finalize_retire(
    tx: &Transaction<'_>,
    record: &mut ScopeRecord,
    scope: &TimelineScope,
    retire_from_seq: i64,
    retired_child_ids: &[String],
    retired_count: i64,
    retired_payload_retention: usize,
) -> Result<TimelineHead> {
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
    purge_retired_payloads(tx, record.id, retired_payload_retention)?;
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
        .checked_sub(retired_count)
        .ok_or_else(|| {
            TimelineError::Message("timeline active_count underflow; refusing to wrap".to_string())
        })?;
    record.active_max_seq_end = active_max_seq_end(tx, record.id)?;
    record.rewind = None;
    save_scope_counters(tx, record)?;
    tx.execute(
        "UPDATE timeline_scopes SET rewind = NULL WHERE id = ?1",
        params![record.id],
    )?;
    describe(record)
}
fn cover_source_seq(sql: &Connection, rec: &mut ScopeRecord, seq: i64, row: &Value) -> Result<()> {
    rec.active_max_seq_end = rec
        .active_max_seq_end
        .max(seq_of(row, "seqEnd").unwrap_or(0));
    let rss = seq_of(row, "seqStart").unwrap_or(0);
    let last = match &rec.last_covered_range {
        Some(last) => Some(last.clone()),
        None => last_source_range(sql, rec.id)?,
    };
    if let Some(last) = last {
        if last.row_seq_start == Some(rss) && last.end_seq.checked_add(1) == Some(seq) {
            exec_cached(
                sql,
                "UPDATE timeline_source_ranges SET end_seq=?1 WHERE scope_id=?2 AND start_seq=?3",
                params![seq, rec.id, last.start_seq],
            )?;
            rec.last_covered_range = Some(SourceRangeRecord {
                end_seq: seq,
                ..last
            });
            return Ok(());
        }
    }
    insert_source_range(sql, rec.id, seq, seq, Some(rss))?;
    rec.last_covered_range = Some(SourceRangeRecord {
        start_seq: seq,
        end_seq: seq,
        row_seq_start: Some(rss),
    });
    Ok(())
}

/// Insert a fresh empty scope inside the caller's
/// transaction (child-scope creation). Seeded creates go
/// through [`SqliteTimelineBackend::create`], which streams
/// the seed through the staged replace instead.
fn create_empty_scope(sql: &Connection, scope: &TimelineScope) -> Result<ScopeRecord> {
    let mut record = ScopeRecord {
        id: 0,
        epoch: default_uuid(),
        next_seq: 1,
        min_seq: 0,
        active_count: 0,
        active_max_seq_end: 0,
        retirement_count: 0,
        rewind: None,
        provider_switch: None,
        active_segment_start_seq: 0,
        descriptor: None,
        child_retired: 0,
        last_covered_range: None,
    };
    record.id = sql.query_row(
        "INSERT INTO timeline_scopes (agent_id, subagent_id, epoch, next_seq, min_seq, active_count, active_max_seq_end, retirement_count, active_segment_start_seq) VALUES (?1, ?2, ?3, ?4, 0, 0, 0, 0, 0) RETURNING id",
        params![scope.agent_id, scope.subagent_id, record.epoch, record.next_seq],
        |row| row.get(0),
    )?;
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
    let seq = seq_of(row, "seq").unwrap_or(0);
    if let Some(identity_name) = identity.as_deref() {
        if let Some(identity_record) = find_identity_row(sql, record.id, identity_name)? {
            let identity_row = parse_row(&identity_record)?;
            let fold = fold_timeline_row(row, Some(&identity_row), None);
            if fold.get("kind").and_then(Value::as_str) == Some("identity") {
                return land_folded_source_row(
                    sql,
                    record,
                    seq,
                    "",
                    identity.as_deref(),
                    "identity",
                    fold["row"].clone(),
                );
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
    let kind = if fold.get("kind").and_then(Value::as_str) == Some("adjacent") {
        "adjacent"
    } else {
        "new"
    };
    land_folded_source_row(
        sql,
        record,
        seq,
        &item_type,
        identity.as_deref(),
        kind,
        fold["row"].clone(),
    )
}

/// By-value [`fold_source_row`] for the staged import: the
/// cursor owns each source row, so it moves through the fold
/// instead of being deep-cloned beside the folded copy (the
/// borrowed fold clones the row several times, which dominates
/// a large import). One owned fold call covers the identity
/// and adjacent probes the borrowed path makes separately:
/// identity-bearing types (tool_call/plugin) are never text
/// types, so the adjacent probe only ever runs when the
/// identity probe did not land, exactly as in
/// `fold_source_row`.
fn fold_source_row_owned(sql: &Connection, record: &mut ScopeRecord, row: Value) -> Result<()> {
    let identity = agents_timeline::timeline_identity::timeline_item_identity(&row["item"]);
    let seq = seq_of(&row, "seq").unwrap_or(0);
    let item_type = row["item"]
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let identity_row = match identity.as_deref() {
        Some(identity_name) => match find_identity_row(sql, record.id, identity_name)? {
            Some(identity_record) => Some(parse_row(&identity_record)?),
            None => None,
        },
        None => None,
    };
    let last_row = if is_text_item_type(&item_type) {
        last_active_text_row(sql, record.id)?
    } else {
        None
    };
    let (kind, folded_row) = fold_timeline_row_owned(row, identity_row.as_ref(), last_row.as_ref());
    land_folded_source_row(
        sql,
        record,
        seq,
        &item_type,
        identity.as_deref(),
        kind,
        folded_row,
    )
}

/// Land one folded source row: identity/adjacent replacement,
/// steered assistant merge, provider-switch segment reset,
/// then a fresh insert. `seq` is the source row's seq,
/// `item_type` its item type, `kind` the fold kind
/// (`identity` / `adjacent` / `new`).
fn land_folded_source_row(
    sql: &Connection,
    record: &mut ScopeRecord,
    seq: i64,
    item_type: &str,
    identity: Option<&str>,
    kind: &str,
    folded_row: Value,
) -> Result<()> {
    if kind == "identity" {
        save_row(sql, record.id, &folded_row)?;
        exec_cached(
            sql,
            "UPDATE timeline_rows SET span_start = 0 WHERE scope_id = ?1 AND retired_by IS NULL AND span_start = 1 AND seq_start > ?2 AND seq_start <= ?3",
            params![
                record.id,
                seq_of(&folded_row, "seqStart").unwrap_or(0),
                seq_of(&folded_row, "seqEnd").unwrap_or(0)
            ],
        )?;
        cover_source_seq(sql, record, seq, &folded_row)?;
        return Ok(());
    }
    if kind == "adjacent" {
        insert_text(
            sql,
            record.id,
            seq_of(&folded_row, "seqStart").unwrap_or(0),
            seq,
            &folded_row,
        )?;
        save_row(sql, record.id, &folded_row)?;
        cover_source_seq(sql, record, seq, &folded_row)?;
        return Ok(());
    }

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
                seq,
                &updated_value,
            )?;
            save_row(sql, record.id, &updated_value)?;
            exec_cached(
                sql,
                "UPDATE timeline_rows SET span_start = 0 WHERE scope_id = ?1 AND retired_by IS NULL AND span_start = 1 AND seq_start > ?2 AND seq_start <= ?3",
                params![
                    record.id,
                    seq_of(&updated_value, "seqStart").unwrap_or(0),
                    seq_of(&updated_value, "seqEnd").unwrap_or(0)
                ],
            )?;
            cover_source_seq(sql, record, seq, &updated_value)?;
            return Ok(());
        }
    }

    if folded_row["item"].get("type").and_then(Value::as_str) == Some("provider_switch") {
        record.active_segment_start_seq = seq_of(&folded_row, "seqStart").unwrap_or(0);
        exec_cached(
            sql,
            "UPDATE timeline_rows SET identity_live = 0 WHERE scope_id = ?1 AND identity_live = 1 AND item_type = 'tool_call'",
            params![record.id],
        )?;
        exec_cached(
            sql,
            "DELETE FROM timeline_retired_keys WHERE scope_id = ?1",
            params![record.id],
        )?;
    }
    if let Some(identity_name) = identity {
        exec_cached(
            sql,
            "UPDATE timeline_rows SET identity_live = 0 WHERE scope_id = ?1 AND identity = ?2 AND identity_live = 1",
            params![record.id, identity_name],
        )?;
    }
    let span_start = record.active_max_seq_end < seq_of(&folded_row, "seqStart").unwrap_or(0);
    insert_row(sql, record.id, &folded_row, span_start, identity.is_some())?;
    if is_text_item_type(item_type) {
        insert_text(
            sql,
            record.id,
            seq_of(&folded_row, "seqStart").unwrap_or(0),
            seq,
            &folded_row,
        )?;
    }
    record.active_count = checked_inc("active_count", record.active_count)?;
    cover_source_seq(sql, record, seq, &folded_row)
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
    /// `wholeTurns` page safety ceiling in estimated wire
    /// payload bytes (see [`MAX_WHOLE_TURN_PAGE_BYTES`]).
    whole_turn_ceiling_bytes: usize,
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
        Ok(query_row_cached(
            self.sql,
            "SELECT seq_start FROM timeline_rows WHERE scope_id = ?1 AND retired_by IS NULL ORDER BY seq_start LIMIT 1",
            params![self.record.id],
            |row| row.get(0),
        )?)
    }

    fn nth_active_from_end(&self, n: i64, at_or_before: i64) -> Result<Option<i64>> {
        Ok(query_row_cached(
            self.sql,
            "SELECT seq_start FROM timeline_rows WHERE scope_id = ?1 AND retired_by IS NULL AND seq_start <= ?2 ORDER BY seq_start DESC LIMIT 1 OFFSET ?3",
            params![self.record.id, at_or_before, n - 1],
            |row| row.get(0),
        )
        .optional()?)
    }

    fn span_start_at_or_before(&self, seq_start: i64) -> Result<i64> {
        Ok(query_row_cached(
            self.sql,
            "SELECT seq_start FROM timeline_rows WHERE scope_id = ?1 AND retired_by IS NULL AND span_start = 1 AND seq_start <= ?2 ORDER BY seq_start DESC LIMIT 1",
            params![self.record.id, seq_start],
            |row| row.get(0),
        )?)
    }

    fn has_active_anchor_in(&self, start_seq: i64, end_seq: i64) -> Result<bool> {
        let found: Option<i64> = query_row_cached(
            self.sql,
            "SELECT 1 FROM timeline_rows WHERE scope_id = ?1 AND retired_by IS NULL AND seq_start >= ?2 AND seq_start < ?3 LIMIT 1",
            params![self.record.id, start_seq, end_seq],
            |row| row.get(0),
        )
        .optional()?;
        Ok(found.is_some())
    }

    fn shape(&self, seq_start: i64) -> Result<RowShape> {
        Ok(query_row_cached(
            self.sql,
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
            let mut stmt = self.sql.prepare_cached(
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

    /// Advance a wholeTurns window start past whole turns
    /// until the window's estimated wire payload fits the
    /// page ceiling (loop 59 M3). `start` is a turn boundary
    /// and `end` the window's last seq; the returned start
    /// is a later turn boundary, or `start` itself when
    /// the window fits or holds a single turn.
    ///
    /// Shedding drops whole turns from the window's older
    /// end, so the page keeps its newest anchor (the tail
    /// head, or the `before` cursor's turn) and backward
    /// continuation from the returned start covers exactly
    /// the shed turns. The window's last turn is never
    /// shed: a lone oversized turn forms its own page
    /// rather than splitting or emptying it, mirroring
    /// the H3 in-flight-segment rule. Bytes use the wire
    /// estimate over the H3 durable accounting (stored
    /// row JSON plus text chunk bytes, counted for both
    /// payload copies), measured in SQL so an
    /// over-ceiling window is never materialized to be
    /// measured.
    fn cap_whole_turn_start(&self, start: i64, end: i64) -> Result<i64> {
        let ceiling = i64::try_from(self.whole_turn_ceiling_bytes).unwrap_or(i64::MAX);
        let total = self.window_wire_bytes(start, end)?;
        if total <= ceiling {
            return Ok(start);
        }
        let mut text_bytes: std::collections::HashMap<i64, i64> = std::collections::HashMap::new();
        {
            let mut stmt = self.sql.prepare_cached(
                "SELECT seq_start, SUM(LENGTH(CAST(text_json AS BLOB))) FROM timeline_text \
                 WHERE scope_id = ?1 AND seq_start >= ?2 AND seq_start <= ?3 GROUP BY seq_start",
            )?;
            let chunks = stmt.query_map(params![self.record.id, start, end], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
            })?;
            for chunk in chunks {
                let (seq_start, bytes) = chunk?;
                text_bytes.insert(seq_start, bytes);
            }
        }
        // (segment start seq, segment wire-estimate
        // bytes); the window start is a turn boundary, so
        // the first row opens the first segment.
        let mut segments: Vec<(i64, i64)> = Vec::new();
        {
            let mut stmt = self.sql.prepare_cached(
                "SELECT seq_start, turn_id, turn_trigger, LENGTH(CAST(row AS BLOB)) \
                 FROM timeline_rows WHERE scope_id = ?1 AND retired_by IS NULL \
                 AND seq_start >= ?2 AND seq_start <= ?3 ORDER BY seq_start",
            )?;
            let rows = stmt.query_map(params![self.record.id, start, end], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                ))
            })?;
            let mut previous_turn: Option<Option<String>> = None;
            for row in rows {
                let (seq_start, turn_id, turn_trigger, row_bytes) = row?;
                let durable =
                    row_bytes.saturating_add(text_bytes.get(&seq_start).copied().unwrap_or(0));
                let bytes = wire_estimate(durable, 1);
                let continues = match &previous_turn {
                    None => false,
                    Some(previous) => agents_timeline::timeline_turn::continues_timeline_turn(
                        previous.as_deref(),
                        turn_id.as_deref(),
                        turn_trigger == 1,
                    ),
                };
                if continues {
                    let segment = segments.last_mut().expect("continues implies a segment");
                    segment.1 = segment.1.saturating_add(bytes);
                } else {
                    segments.push((seq_start, bytes));
                }
                previous_turn = Some(turn_id);
            }
        }
        let mut remaining = total;
        let mut first_kept = 0;
        while remaining > ceiling && segments.len() - first_kept > 1 {
            remaining -= segments[first_kept].1;
            first_kept += 1;
        }
        Ok(segments
            .get(first_kept)
            .map(|segment| segment.0)
            .unwrap_or(start))
    }

    /// Estimated wire payload bytes of active rows with
    /// `seq_start` in `[start, end]`: the H3 durable
    /// accounting (stored row JSON plus streamed text
    /// chunk bytes, windowed) run through
    /// [`wire_estimate`].
    fn window_wire_bytes(&self, start: i64, end: i64) -> Result<i64> {
        let (rows, row_count): (i64, i64) = query_row_cached(
            self.sql,
            "SELECT COALESCE(SUM(LENGTH(CAST(row AS BLOB))),0), COUNT(*) FROM timeline_rows \
             WHERE scope_id = ?1 AND retired_by IS NULL AND seq_start >= ?2 AND seq_start <= ?3",
            params![self.record.id, start, end],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let text: i64 = query_row_cached(
            self.sql,
            "SELECT COALESCE(SUM(LENGTH(CAST(t.text_json AS BLOB))),0) \
             FROM timeline_text t JOIN timeline_rows r \
               ON r.scope_id = t.scope_id AND r.seq_start = t.seq_start \
             WHERE t.scope_id = ?1 AND r.retired_by IS NULL \
               AND t.seq_start >= ?2 AND t.seq_start <= ?3",
            params![self.record.id, start, end],
            |row| row.get(0),
        )?;
        Ok(wire_estimate(rows.saturating_add(text), row_count))
    }

    fn retirements_in_span(&self, start_seq: i64, end_seq: i64) -> Result<Vec<Value>> {
        let mut stmt = self.sql.prepare_cached(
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
        drop(stmt);
        self.coalesce(&retirements)
    }

    /// Coalesce with the active-anchor predicate answered
    /// from one batched anchor load + binary search instead
    /// of a query per neighbouring retirement pair. Every
    /// predicate interval is `[prev_seq, retire_from)`, so
    /// anchors in `[min seq, max retire_from)` cover them
    /// all; outside that span no interval can reach.
    fn coalesce(&self, retirements: &[Value]) -> Result<Vec<Value>> {
        if retirements.len() < 2 {
            return Ok(retirements.to_vec());
        }
        let lo = retirements.iter().filter_map(|r| seq_of(r, "seq")).min();
        let hi = retirements
            .iter()
            .filter_map(|r| seq_of(r, "retireFromSeq"))
            .max();
        let mut anchors: Vec<i64> = Vec::new();
        if let (Some(lo), Some(hi)) = (lo, hi) {
            if hi > lo {
                let mut stmt = self.sql.prepare_cached(
                    "SELECT seq_start FROM timeline_rows WHERE scope_id = ?1 AND retired_by IS NULL AND seq_start >= ?2 AND seq_start < ?3 ORDER BY seq_start",
                )?;
                let records =
                    stmt.query_map(params![self.record.id, lo, hi], |row| row.get::<_, i64>(0))?;
                for record in records {
                    anchors.push(record?);
                }
            }
        }
        let has_anchor = |start: i64, end: i64| -> bool {
            let index = anchors.partition_point(|anchor| *anchor < start);
            anchors.get(index).is_some_and(|anchor| *anchor < end)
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
            let expanded = self.whole_turn_window_start(covered)?;
            self.cap_whole_turn_start(expanded, max_seq)?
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
        // HashSet, not a Vec scan: a page anchored by many
        // source ranges (identity-folded tool rows repeat
        // their anchor) made dedupe O(limit^2).
        let mut anchors: std::collections::HashSet<i64> = std::collections::HashSet::new();
        let mut covered: Vec<Value> = Vec::new();
        let mut retirements: Vec<Value> = Vec::new();
        let first_range_start: Option<i64> = query_row_cached(
            self.sql,
            "SELECT start_seq FROM timeline_source_ranges WHERE scope_id = ?1 AND start_seq <= ?2 ORDER BY start_seq DESC LIMIT 1",
            params![self.record.id, start_seq],
            |row| row.get(0),
        )
        .optional()?;
        let first = first_range_start.unwrap_or(i64::MIN / 4);
        // One batched retirement load for the span the range
        // scan can reach, instead of a point query per
        // covered range. The scan only looks a retirement up
        // by its range's start_seq, and only for ranges in
        // [first, max_seq], so this map answers every lookup
        // (and the limit break below still counts exactly the
        // covered ranges that carry a retirement).
        let retirement_by_seq: std::collections::HashMap<i64, i64> = {
            let mut stmt = self.sql.prepare_cached(
                "SELECT seq, retire_from_seq FROM timeline_retirements WHERE scope_id = ?1 AND seq >= ?2 AND seq <= ?3 ORDER BY seq",
            )?;
            let records = stmt.query_map(
                params![
                    self.record.id,
                    first_range_start.unwrap_or(start_seq),
                    max_seq
                ],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
            )?;
            let mut map = std::collections::HashMap::new();
            for record in records {
                let (seq, retire_from_seq) = record?;
                map.insert(seq, retire_from_seq);
            }
            map
        };
        let mut stmt = self.sql.prepare_cached(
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
                anchors.insert(row_seq_start);
            } else {
                covered.push(
                    json!({ "startSeq": range.start_seq.max(start_seq), "endSeq": range.end_seq }),
                );
                if let Some(retire_from_seq) = retirement_by_seq.get(&range.start_seq) {
                    retirements
                        .push(json!({ "seq": range.start_seq, "retireFromSeq": retire_from_seq }));
                }
            }
            if limit > 0 && (anchors.len() + retirements.len()) as i64 >= limit {
                break;
            }
        }
        drop(stmt);
        let mut anchors: Vec<i64> = anchors.into_iter().collect();
        anchors.sort_unstable();
        let entries = read_rows_by_seq_start(self.sql, self.record.id, &anchors)?;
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
        let last_in_page: Option<RowShape> = query_row_cached(
            self.sql,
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
        let mut after: Option<RowShape> = query_row_cached(
            self.sql,
            &format!("SELECT {SHAPE_COLUMNS} FROM timeline_rows WHERE scope_id = ?1 AND retired_by IS NULL AND seq_start > ?2 ORDER BY seq_start LIMIT 1"),
            params![self.record.id, end_seq],
            read_shape,
        )
        .optional()?;
        if whole_turns && after.is_some() {
            let mut previous = last_in_page;
            after = None;
            let mut stmt = self.sql.prepare_cached(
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
        let start = if whole_turns {
            self.cap_whole_turn_start(start, selected_end)?
        } else {
            start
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
        b.connection()
            .execute("UPDATE timeline_rows SET row = '{not json'", [])
            .unwrap();
        let err = b.read_rows(&TimelineScope::root("agent")).unwrap_err();
        assert!(err.to_string().contains("corrupt timeline row"), "{err}");
        // Non-object row is corrupt too, not an empty entry.
        b.connection()
            .execute("UPDATE timeline_rows SET row = 'null'", [])
            .unwrap();
        assert!(b.read_rows(&TimelineScope::root("agent")).is_err());
    }

    #[test]
    fn corrupt_and_unknown_echoes_are_capped() {
        // Unknown-id echoes bound + sanitize caller ids;
        // ordinary ids render exactly as before.
        let err = unknown_message(&TimelineScope::root("agent")).to_string();
        assert_eq!(err, "Unknown agent 'agent'");
        let err = unknown_message(&TimelineScope::child(
            format!("a\u{1b}\n{}", "b".repeat(4096)),
            "c".repeat(4096),
        ))
        .to_string();
        assert!(!err.contains('\u{1b}'), "{err}");
        assert!(!err.contains('\n'), "{err}");
        assert!(err.contains("[truncated]"), "{err}");
        assert!(err.len() < 512, "{} bytes: {err}", err.len());
        // Corrupt-row parse errors cap at the parse sites.
        let err = parse_row_json("{bad").unwrap_err().to_string();
        assert!(err.contains("corrupt timeline row JSON:"), "{err}");
        let long = format!("{{\"k\": {}", "9".repeat(4096));
        let err = parse_row_json(&long).unwrap_err().to_string();
        assert!(err.len() < 512, "{} bytes: {err}", err.len());
    }

    #[test]
    fn corrupt_text_json_fails_closed() {
        let b = seeded();
        b.connection()
            .execute("UPDATE timeline_text SET text_json = '{bad'", [])
            .unwrap();
        let err = b.read_rows(&TimelineScope::root("agent")).unwrap_err();
        assert!(err.to_string().contains("corrupt timeline text"), "{err}");
    }

    #[test]
    fn staged_replace_is_exclusive_and_abort_drops_staging() {
        let b = seeded();
        let mut staging = b.begin_staged_replace().unwrap();
        // A second handle must not drop the first one's
        // staging table out from under it.
        let err = match b.begin_staged_replace() {
            Ok(_) => panic!("second staged replace must be refused"),
            Err(err) => err,
        };
        assert!(err.to_string().contains("already in progress"), "{err}");
        staging
            .stage_source_row(
                1,
                r#"{"seq":1,"timestamp":"2026-11-25T10:00:00.000Z","item":{"type":"system","text":"staged"}}"#,
            )
            .unwrap();
        // Dropping without committing aborts: staging table
        // gone, existing scope untouched, next attempt allowed.
        drop(staging);
        let staged_tables: i64 = b
            .connection()
            .query_row(
                "SELECT COUNT(*) FROM sqlite_temp_master WHERE type = 'table' AND name = ?1",
                params![STAGING_TABLE],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(staged_tables, 0);
        assert_eq!(
            b.read_rows(&TimelineScope::root("agent")).unwrap()[0]["item"]["text"],
            "hello"
        );
        let staging = b.begin_staged_replace().unwrap();
        let outcome = staging
            .commit_replace(&TimelineScope::root("agent"))
            .unwrap();
        assert_eq!(outcome.rows_staged, 0);
        assert_eq!(outcome.head.size, 0);
        assert_eq!(outcome.next_seq, 1);
    }
}

#[cfg(test)]
#[allow(deprecated)] // tests exercise the deprecated latent helper
mod fetch_retire_batch_tests {
    use super::*;

    fn entry(item: Value, turn: &str) -> TimelineEntry {
        TimelineEntry::with_turn(item, turn, "2026-11-25T10:00:00.000Z")
    }

    fn user(text: &str, id: &str, turn: &str) -> TimelineEntry {
        entry(
            json!({"type":"user_message","text":text,"messageId":id,"clientMessageId":id}),
            turn,
        )
    }

    fn assistant(text: &str, turn: &str) -> TimelineEntry {
        entry(json!({"type":"assistant_message","text":text}), turn)
    }

    fn tool(call_id: &str, status: &str, turn: &str) -> TimelineEntry {
        entry(
            json!({"type":"tool_call","callId":call_id,"name":"shell","status":status,"error":null,"detail":{"type":"plain_text","label":call_id}}),
            turn,
        )
    }

    fn backend_with(agent: &str) -> (SqliteTimelineBackend, TimelineScope) {
        let b = SqliteTimelineBackend::open_in_memory().unwrap();
        let scope = TimelineScope::root(agent);
        b.create(
            &scope,
            TimelineSeed {
                epoch: Some("e".into()),
                ..Default::default()
            },
        )
        .unwrap();
        (b, scope)
    }

    fn texts(rows: &[Value]) -> Vec<String> {
        rows.iter()
            .map(|row| row["item"]["text"].as_str().unwrap_or("<none>").to_string())
            .collect()
    }

    fn seq_starts(rows: &[Value]) -> Vec<i64> {
        rows.iter()
            .map(|row| row["seqStart"].as_i64().unwrap())
            .collect()
    }

    /// Row identity without timestamps (two scopes appended
    /// in sequence can straddle a clock tick).
    fn projection(rows: &[Value]) -> Vec<Value> {
        rows.iter()
            .map(|row| {
                json!({
                    "seqStart": row["seqStart"],
                    "seqEnd": row["seqEnd"],
                    "turnId": row["turnId"],
                    "item": row["item"],
                })
            })
            .collect()
    }

    #[test]
    fn batched_text_assembly_multi_chunk_empty_interleaved() {
        let (b, scope) = backend_with("agent");
        b.append(
            &scope,
            &[
                user("q1", "m1", "t1"),                                  // 1
                assistant("Hel", "t1"),                                  // 2
                assistant("lo ", "t1"),                                  // 3, folds into 2
                entry(json!({"type":"reasoning","text":"think"}), "t1"), // 4
                entry(json!({"type":"reasoning","text":"ing"}), "t1"),   // 5, folds into 4
                tool("c1", "running", "t1"),                             // 6
                assistant("", "t1"),                                     // 7, empty text row
                user("q2", "m2", "t2"),                                  // 8
                assistant("A", "t2"),                                    // 9
                assistant("", "t2"),                                     // 10, empty chunk
                assistant("B", "t2"),                                    // 11, folds into 9
            ],
        )
        .unwrap();
        // Extra chunks for row 2 inserted out of order (one
        // empty), the empty row's chunk deleted entirely, and
        // corrupt chunks planted on non-text rows: the batch
        // IN list names only text rows, so assembly orders by
        // chunk seq, a chunkless text row reads "", and the
        // corrupt non-text chunks are never read.
        b.connection()
            .execute_batch(
                "INSERT INTO timeline_text (scope_id, seq_start, seq, text_json)
                   SELECT id, 2, 100, '\"!\"' FROM timeline_scopes;
                 INSERT INTO timeline_text (scope_id, seq_start, seq, text_json)
                   SELECT id, 2, 50, '\"\"' FROM timeline_scopes;
                 INSERT INTO timeline_text (scope_id, seq_start, seq, text_json)
                   SELECT id, 2, 60, '\"?\"' FROM timeline_scopes;
                 DELETE FROM timeline_text WHERE seq_start = 7;
                 INSERT INTO timeline_text (scope_id, seq_start, seq, text_json)
                   SELECT id, 1, 1, '{bad' FROM timeline_scopes;
                 INSERT INTO timeline_text (scope_id, seq_start, seq, text_json)
                   SELECT id, 6, 6, '{bad' FROM timeline_scopes;",
            )
            .unwrap();

        let rows = b.read_rows(&scope).unwrap();
        assert_eq!(seq_starts(&rows), vec![1, 2, 4, 6, 7, 8, 9]);
        assert_eq!(
            texts(&rows),
            vec!["q1", "Hello ?!", "thinking", "<none>", "", "q2", "AB"]
        );
        assert_eq!(
            b.last_assistant_message(&scope).unwrap().as_deref(),
            Some("AB")
        );

        // Every page shape assembles the same text as the
        // full read.
        let tail = b
            .fetch(&scope, json!({"direction":"tail","limit":3}))
            .unwrap();
        assert_eq!(seq_starts(tail["rows"].as_array().unwrap()), vec![7, 8, 9]);
        assert_eq!(
            texts(tail["rows"].as_array().unwrap()),
            vec!["", "q2", "AB"]
        );

        let after = b
            .fetch(
                &scope,
                json!({"direction":"after","limit":10,"cursor":{"epoch":"e","seq":1,"retirementCount":0}}),
            )
            .unwrap();
        assert_eq!(
            projection(after["rows"].as_array().unwrap()),
            projection(&rows[1..])
        );
        assert_eq!(after["endSeq"], 11);

        let before = b
            .fetch(
                &scope,
                json!({"direction":"before","limit":3,"cursor":{"epoch":"e","seq":8,"retirementCount":0}}),
            )
            .unwrap();
        assert_eq!(
            seq_starts(before["rows"].as_array().unwrap()),
            vec![4, 6, 7]
        );
        assert_eq!(
            texts(before["rows"].as_array().unwrap()),
            vec!["thinking", "<none>", ""]
        );

        assert_eq!(
            projection(&b.read_rows_page_after(&scope, None, 100).unwrap()),
            projection(&rows)
        );
        let tail_page = b.read_rows_tail_page(&scope, 3, 0).unwrap();
        assert_eq!(texts(&tail_page), vec!["", "q2", "AB"]);
        assert!(b.retired_rows(&scope).unwrap().is_empty());
    }

    #[test]
    fn last_assistant_message_scan_stops_at_continuity_break() {
        // The backward scan stops where the fold breaks: an
        // older assistant message from another turn is never
        // read, so even a corrupt text chunk planted on it
        // cannot fail (or join) the last message. A skippable
        // notification between continuing chunks of the last
        // message is still crossed.
        let (b, scope) = backend_with("agent");
        b.append(
            &scope,
            &[
                user("q1", "m1", "t1"), // 1
                assistant("old", "t1"), // 2
                entry(
                    json!({"type":"assistant_message","text":"Hel","messageId":"m9"}),
                    "t2",
                ), // 3
                entry(
                    json!({"type":"notification","level":"info","message":"hi"}),
                    "t2",
                ), // 4
                entry(
                    json!({"type":"assistant_message","text":"lo","messageId":"m9"}),
                    "t2",
                ), // 5
            ],
        )
        .unwrap();
        b.connection()
            .execute_batch(
                "INSERT INTO timeline_text (scope_id, seq_start, seq, text_json)
                   SELECT id, 2, 100, '{bad' FROM timeline_scopes;",
            )
            .unwrap();
        assert_eq!(
            b.last_assistant_message(&scope).unwrap().as_deref(),
            Some("Hello")
        );
    }

    #[test]
    fn batched_reads_cross_the_in_chunk_boundary() {
        // 600 rows: the anchor batch and the text batch both
        // span more than one IN chunk.
        let (b, scope) = backend_with("agent");
        let mut entries = Vec::new();
        for i in 0..300 {
            entries.push(user(&format!("q{i}"), &format!("m{i}"), &format!("t{i}")));
            entries.push(assistant(&format!("a{i}"), &format!("t{i}")));
        }
        b.append(&scope, &entries).unwrap();

        let rows = b.read_rows(&scope).unwrap();
        assert_eq!(rows.len(), 600);
        assert_eq!(rows[1]["item"]["text"], "a0");
        assert_eq!(rows[599]["item"]["text"], "a299");

        let after = b
            .fetch(
                &scope,
                json!({"direction":"after","limit":1000,"cursor":{"epoch":"e","seq":0,"retirementCount":0}}),
            )
            .unwrap();
        let page = after["rows"].as_array().unwrap();
        assert_eq!(page.len(), 600);
        assert_eq!(projection(page), projection(&rows));
        assert_eq!(after["endSeq"], 600);
        assert_eq!(after["hasNewer"], false);
    }

    #[test]
    fn select_after_duplicate_anchor_and_across_retirement() {
        let (b, scope) = backend_with("agent");
        b.append(
            &scope,
            &[
                user("q1", "m1", "t1"),         // 1
                assistant("old", "t1"),         // 2
                tool("dup", "running", "t1"),   // 3
                user("q2", "m2", "t2"),         // 4
                tool("dup", "completed", "t1"), // 5, identity-folds into 3
                assistant("newer", "t2"),       // 6
            ],
        )
        .unwrap();
        // The tool row is anchored by two source ranges; the
        // page carries it once, with the folded status.
        let after = b
            .fetch(
                &scope,
                json!({"direction":"after","limit":10,"cursor":{"epoch":"e","seq":0,"retirementCount":0}}),
            )
            .unwrap();
        let page = after["rows"].as_array().unwrap();
        assert_eq!(seq_starts(page), vec![1, 2, 3, 4, 6]);
        assert_eq!(page[2]["item"]["status"], "completed");
        assert_eq!(after["endSeq"], 6);

        // Retire from 4 (rows 4 and 6; the tool row anchored
        // at 3 survives), then append a fresh turn.
        b.retire(&scope, 4, &[]).unwrap(); // retirement seq 7
        b.append(
            &scope,
            &[
                user("q3", "m3", "t3"),                                // 8
                assistant("fre", "t3"),                                // 9
                assistant("sh", "t3"),                                 // 10, folds into 9
                entry(json!({"type":"reasoning","text":"why"}), "t3"), // 11
            ],
        )
        .unwrap();

        let after = b
            .fetch(
                &scope,
                json!({"direction":"after","limit":10,"cursor":{"epoch":"e","seq":2,"retirementCount":1}}),
            )
            .unwrap();
        let page = after["rows"].as_array().unwrap();
        assert_eq!(seq_starts(page), vec![3, 8, 9, 11]);
        assert_eq!(texts(page), vec!["<none>", "q3", "fresh", "why"]);
        assert_eq!(after["retirements"], json!([{"seq":7,"retireFromSeq":4}]));
        assert_eq!(after["endSeq"], 11);
        assert_eq!(after["hasNewer"], false);

        // The retirement counts toward the page limit: with
        // limit 2 the scan stops at the retirement range
        // (tool anchor + retirement), so the fresh user row
        // is not pulled into the page and the cursor ends at
        // the retirement seq.
        let limited = b
            .fetch(
                &scope,
                json!({"direction":"after","limit":2,"cursor":{"epoch":"e","seq":2,"retirementCount":1}}),
            )
            .unwrap();
        assert_eq!(seq_starts(limited["rows"].as_array().unwrap()), vec![3]);
        assert_eq!(limited["endSeq"], 7);
        assert_eq!(limited["retirements"], json!([{"seq":7,"retireFromSeq":4}]));
        assert_eq!(limited["hasNewer"], true);
    }

    fn retired_keys(b: &SqliteTimelineBackend, agent: &str) -> Vec<(String, String)> {
        let conn = b.connection();
        let mut stmt = conn
            .prepare(
                "SELECT kind, key FROM timeline_retired_keys
                 WHERE scope_id = (SELECT id FROM timeline_scopes
                                   WHERE agent_id = ?1 AND subagent_id IS NULL)
                 ORDER BY kind, key",
            )
            .unwrap();
        let rows = stmt
            .query_map(params![agent], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .unwrap();
        rows.collect::<std::result::Result<_, _>>().unwrap()
    }

    #[test]
    fn retire_light_matches_contract_retire_including_pre_segment_turn() {
        // Identical histories on two scopes: one retires via
        // the contract path, one via the light path. The cut
        // at 8 retires a turn active only before the provider
        // segment (t_old: key recorded despite surviving
        // pre-segment rows), a turn still active after the
        // segment before the cut (t_keep: no key), and a turn
        // wholly in the suffix (t_gone: key recorded).
        let b = SqliteTimelineBackend::open_in_memory().unwrap();
        let history = vec![
            user("before", "m0", "t_old"),       // 1
            assistant("old answer", "t_old"),    // 2
            tool("c_old", "completed", "t_old"), // 3
            entry(
                json!({"type":"provider_switch","fromProvider":"a","toProvider":"b"}),
                "t_switch",
            ), // 4, segment start
            user("keep q", "m1", "t_keep"),      // 5
            assistant("keep a", "t_keep"),       // 6
            tool("c_keep", "completed", "t_keep"), // 7
            user("again old turn", "m2", "t_old"), // 8
            assistant("suffix old", "t_old"),    // 9
            tool("c_suffix1", "completed", "t_old"), // 10
            user("suffix keep", "m3", "t_keep"), // 11
            assistant("suffix keep a", "t_keep"), // 12
            tool("c_suffix2", "completed", "t_keep"), // 13
            user("gone", "m4", "t_gone"),        // 14
            assistant("gone a", "t_gone"),       // 15
            tool("c_suffix3", "completed", "t_gone"), // 16
        ];
        let mut scopes = Vec::new();
        for agent in ["light", "contract"] {
            let scope = TimelineScope::root(agent);
            b.create(
                &scope,
                TimelineSeed {
                    epoch: Some("e".into()),
                    ..Default::default()
                },
            )
            .unwrap();
            b.append(&scope, &history).unwrap();
            b.set_child(&TimelineScope::child(agent, "child"), json!({"id":"child"}))
                .unwrap();
            scopes.push(scope);
        }
        let (light_scope, contract_scope) = (&scopes[0], &scopes[1]);

        let light = b
            .retire_light(light_scope, 8, &["child".to_string()])
            .unwrap();
        let contract = b.retire(contract_scope, 8, &["child".to_string()]).unwrap();

        assert_eq!(contract.retired_rows.len(), 9);
        assert_eq!(light.retirement, contract.retirement);
        assert_eq!(light.retirement, json!({"seq":17,"retireFromSeq":8}));
        assert_eq!(light.retired_child_ids, contract.retired_child_ids);
        assert_eq!(light.head, contract.head);
        assert_eq!(light.head.size, 7);
        assert_eq!(light.head.seq, 17);
        assert_eq!(light.head.retirement_count, 1);
        assert_eq!(light.head.active_segment_start_seq, 4);

        let expected_keys: Vec<(String, String)> = [
            ("identity", "c_suffix1"),
            ("identity", "c_suffix2"),
            ("identity", "c_suffix3"),
            ("turn", "t_gone"),
            ("turn", "t_old"),
        ]
        .iter()
        .map(|(kind, key)| (kind.to_string(), key.to_string()))
        .collect();
        assert_eq!(retired_keys(&b, "light"), expected_keys);
        assert_eq!(retired_keys(&b, "contract"), expected_keys);

        assert_eq!(
            projection(&b.read_rows(light_scope).unwrap()),
            projection(&b.read_rows(contract_scope).unwrap())
        );
        assert_eq!(
            seq_starts(&b.read_rows(light_scope).unwrap()),
            vec![1, 2, 3, 4, 5, 6, 7]
        );
        assert_eq!(
            projection(&b.retired_rows(light_scope).unwrap()),
            projection(&b.retired_rows(contract_scope).unwrap())
        );
        for scope in [light_scope, contract_scope] {
            assert!(
                b.child(&TimelineScope::child(&scope.agent_id, "child"))
                    .unwrap()
                    .unwrap()
                    .retired
            );
            // Late arrivals: suffix tool/turns are retired,
            // the surviving keep turn and its tool are not.
            assert!(b
                .is_retired(scope, &tool("c_suffix1", "completed", "t_new"))
                .unwrap());
            assert!(b.is_retired(scope, &user("late", "mx", "t_old")).unwrap());
            assert!(b.is_retired(scope, &user("late", "mx", "t_gone")).unwrap());
            assert!(!b.is_retired(scope, &user("late", "mx", "t_keep")).unwrap());
            assert!(!b
                .is_retired(scope, &tool("c_keep", "completed", "t_keep"))
                .unwrap());
        }

        // An empty-suffix light retire still records the
        // retirement and advances the head, keys untouched.
        let empty = b.retire_light(light_scope, 999, &[]).unwrap();
        assert_eq!(empty.head.size, 7);
        assert_eq!(empty.head.seq, 18);
        assert_eq!(empty.head.retirement_count, 2);
        assert_eq!(retired_keys(&b, "light"), expected_keys);
    }

    #[test]
    fn retire_light_never_reads_suffix_row_or_text_json() {
        // The light path derives keys from columns, so a
        // corrupt row/text JSON in the suffix cannot block
        // the core rewind (the contract path, which returns
        // the rows, still fails closed on it).
        let (b, scope) = backend_with("agent");
        b.append(
            &scope,
            &[
                user("q", "m1", "t1"),
                assistant("answer", "t1"),
                tool("c_x", "completed", "t1"),
            ],
        )
        .unwrap();
        b.connection()
            .execute_batch(
                "UPDATE timeline_rows SET row = '{bad' WHERE seq_start = 3;
                 UPDATE timeline_text SET text_json = '{bad';",
            )
            .unwrap();
        let light = b.retire_light(&scope, 1, &[]).unwrap();
        assert_eq!(light.head.size, 0);
        assert_eq!(light.head.retirement_count, 1);
        assert!(b
            .is_retired(&scope, &tool("c_x", "completed", "t2"))
            .unwrap());
        assert!(b.is_retired(&scope, &user("late", "mx", "t1")).unwrap());
    }
}

#[cfg(test)]
mod seed_create_tests {
    use super::*;

    fn source_row(seq: i64, item: Value) -> Value {
        json!({
            "seq": seq,
            "timestamp": "2026-11-25T10:00:00.000Z",
            "turnId": "t1",
            "item": item,
        })
    }

    fn tool_row(seq: i64, status: &str, input: Option<Value>) -> Value {
        let mut item = json!({
            "type": "tool_call",
            "callId": "c1",
            "name": "shell",
            "status": status,
            "error": null,
        });
        if let Some(input) = input {
            item["input"] = input;
        }
        source_row(seq, item)
    }

    /// A non-empty `rows` seed in ascending seq order lands
    /// exactly as the folded history it describes: assistant
    /// chunks continue, tool identity folds, a provider
    /// switch resets the segment and re-anchors the same
    /// callId, and the seed's epoch and `next_seq` floor
    /// survive into the head.
    #[test]
    fn create_with_seed_rows_folds_and_honors_epoch_and_floor() {
        let b = SqliteTimelineBackend::open_in_memory().unwrap();
        let scope = TimelineScope::root("agent");
        let head = b
            .create(
                &scope,
                TimelineSeed {
                    rows: vec![
                        source_row(
                            1,
                            json!({"type":"user_message","clientMessageId":"m1","messageId":"m1","text":"start"}),
                        ),
                        source_row(
                            2,
                            json!({"type":"assistant_message","messageId":"a1","text":"Hel"}),
                        ),
                        source_row(
                            3,
                            json!({"type":"assistant_message","messageId":"a1","text":"lo"}),
                        ),
                        tool_row(4, "running", Some(json!({"cmd":"ls"}))),
                        tool_row(5, "completed", None),
                        source_row(
                            6,
                            json!({"type":"provider_switch","fromProvider":"a","toProvider":"b"}),
                        ),
                        tool_row(7, "running", Some(json!({"cmd":"pwd"}))),
                        tool_row(8, "completed", None),
                    ],
                    next_seq: Some(50),
                    epoch: Some("seed-epoch".into()),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(head.epoch, "seed-epoch");
        assert_eq!(
            (head.seq, head.min_seq, head.next_seq, head.size),
            (49, 1, 50, 5)
        );
        assert_eq!(head.active_segment_start_seq, 6);

        let rows = b.read_rows(&scope).unwrap();
        assert_eq!(rows.len(), 5, "{rows:?}");
        assert_eq!(rows[0]["seqStart"], 1);
        assert_eq!(rows[0]["item"]["text"], "start");
        assert_eq!(rows[1]["seqStart"], 2);
        assert_eq!(rows[1]["seqEnd"], 3);
        assert_eq!(rows[1]["item"]["text"], "Hello");
        assert_eq!(rows[2]["seqStart"], 4);
        assert_eq!(rows[2]["seqEnd"], 5);
        assert_eq!(rows[2]["item"]["status"], "completed");
        assert_eq!(rows[2]["item"]["input"]["cmd"], "ls");
        assert_eq!(rows[3]["seqStart"], 6);
        assert_eq!(rows[3]["item"]["type"], "provider_switch");
        assert_eq!(rows[4]["seqStart"], 7);
        assert_eq!(rows[4]["seqEnd"], 8);
        assert_eq!(rows[4]["item"]["status"], "completed");
        assert_eq!(rows[4]["item"]["input"]["cmd"], "pwd");

        // The post-switch tool identity is live: an update
        // folds into the seq-7 row instead of opening a new
        // one. Appends continue at the floor afterwards.
        let appended = b
            .append(
                &scope,
                &[TimelineEntry::with_turn(
                    json!({"type":"tool_call","callId":"c1","name":"shell","status":"completed","error":null}),
                    "t1",
                    "2026-11-25T10:01:00.000Z",
                )],
            )
            .unwrap();
        assert_eq!((appended.head.seq, appended.head.size), (50, 5));
        let rows = b.read_rows(&scope).unwrap();
        assert_eq!(rows[4]["seqStart"], 7);
        assert_eq!(rows[4]["seqEnd"], 50);
        let appended = b
            .append(
                &scope,
                &[TimelineEntry::with_turn(
                    json!({"type":"user_message","text":"again","messageId":"m2","clientMessageId":"m2"}),
                    "t2",
                    "2026-11-25T10:01:01.000Z",
                )],
            )
            .unwrap();
        assert_eq!((appended.head.seq, appended.head.size), (51, 6));
    }

    /// Seed rows are seq-keyed source rows, so `create`
    /// canonicalizes them like migration does — ascending
    /// seq order, a later duplicate seq wins — instead of
    /// projecting them in caller order. The same history
    /// shuffled with a duplicate lands identically to the
    /// ascending seed above.
    #[test]
    fn create_with_out_of_order_duplicate_seed_rows_canonicalizes() {
        let b = SqliteTimelineBackend::open_in_memory().unwrap();
        let scope = TimelineScope::root("agent");
        let head = b
            .create(
                &scope,
                TimelineSeed {
                    rows: vec![
                        source_row(
                            3,
                            json!({"type":"assistant_message","messageId":"a1","text":"lo"}),
                        ),
                        source_row(
                            1,
                            json!({"type":"user_message","clientMessageId":"m1","messageId":"m1","text":"start"}),
                        ),
                        source_row(
                            2,
                            json!({"type":"assistant_message","messageId":"a1","text":"Hel"}),
                        ),
                        tool_row(4, "running", None),
                        tool_row(5, "completed", None),
                        // Duplicate seq 4: the later row wins, so
                        // its input survives the seq-5 fold.
                        tool_row(4, "running", Some(json!({"cmd":"ls"}))),
                        source_row(
                            6,
                            json!({"type":"provider_switch","fromProvider":"a","toProvider":"b"}),
                        ),
                        tool_row(7, "running", Some(json!({"cmd":"pwd"}))),
                        tool_row(8, "completed", None),
                    ],
                    next_seq: Some(50),
                    epoch: Some("seed-epoch".into()),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(head.epoch, "seed-epoch");
        assert_eq!(
            (head.seq, head.min_seq, head.next_seq, head.size),
            (49, 1, 50, 5)
        );
        assert_eq!(head.active_segment_start_seq, 6);
        let rows = b.read_rows(&scope).unwrap();
        assert_eq!(rows.len(), 5, "{rows:?}");
        assert_eq!(rows[1]["seqStart"], 2);
        assert_eq!(rows[1]["seqEnd"], 3);
        assert_eq!(rows[1]["item"]["text"], "Hello");
        assert_eq!(rows[2]["seqStart"], 4);
        assert_eq!(rows[2]["seqEnd"], 5);
        assert_eq!(rows[2]["item"]["status"], "completed");
        assert_eq!(rows[2]["item"]["input"]["cmd"], "ls");
        assert_eq!(rows[4]["seqStart"], 7);
        assert_eq!(rows[4]["item"]["input"]["cmd"], "pwd");
    }

    /// An `entries` seed assigns seqs from the seed floor
    /// and folds continuations like appends do.
    #[test]
    fn create_with_seed_entries_assigns_seqs_from_floor() {
        let b = SqliteTimelineBackend::open_in_memory().unwrap();
        let scope = TimelineScope::root("agent");
        let entry = |item: Value| TimelineEntry::with_turn(item, "t1", "2026-11-25T10:00:00.000Z");
        let head = b
            .create(
                &scope,
                TimelineSeed {
                    entries: vec![
                        entry(json!({"type":"user_message","text":"hi","messageId":"m1","clientMessageId":"m1"})),
                        entry(json!({"type":"assistant_message","text":"Hel"})),
                        entry(json!({"type":"assistant_message","text":"lo"})),
                    ],
                    next_seq: Some(10),
                    epoch: Some("e2".into()),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(head.epoch, "e2");
        assert_eq!(
            (head.seq, head.min_seq, head.next_seq, head.size),
            (12, 10, 13, 2)
        );
        let rows = b.read_rows(&scope).unwrap();
        assert_eq!(rows[0]["seqStart"], 10);
        assert_eq!(rows[1]["seqStart"], 11);
        assert_eq!(rows[1]["seqEnd"], 12);
        assert_eq!(rows[1]["item"]["text"], "Hello");
        let appended = b
            .append(
                &scope,
                &[entry(json!({"type":"user_message","text":"next","messageId":"m2","clientMessageId":"m2"}))],
            )
            .unwrap();
        assert_eq!(appended.head.seq, 13);
    }

    /// An empty seed still honors its epoch and `next_seq`
    /// floor (the gap before the first append is preserved).
    #[test]
    fn create_empty_seed_honors_epoch_and_next_seq_floor() {
        let b = SqliteTimelineBackend::open_in_memory().unwrap();
        let scope = TimelineScope::root("agent");
        let head = b
            .create(
                &scope,
                TimelineSeed {
                    next_seq: Some(7),
                    epoch: Some("e3".into()),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(head.epoch, "e3");
        assert_eq!(
            (head.seq, head.min_seq, head.next_seq, head.size),
            (6, 0, 7, 0)
        );
        let appended = b
            .append(
                &scope,
                &[TimelineEntry::with_turn(
                    json!({"type":"user_message","text":"first","messageId":"m1","clientMessageId":"m1"}),
                    "t1",
                    "2026-11-25T10:00:00.000Z",
                )],
            )
            .unwrap();
        assert_eq!(appended.head.seq, 7);
        assert_eq!(appended.head.min_seq, 7);
    }

    /// Creating over an existing scope replaces it: old rows
    /// and dependents are gone, the new seed is the whole
    /// history.
    #[test]
    fn create_replaces_existing_scope() {
        let b = SqliteTimelineBackend::open_in_memory().unwrap();
        let scope = TimelineScope::root("agent");
        b.create(
            &scope,
            TimelineSeed {
                epoch: Some("old".into()),
                ..Default::default()
            },
        )
        .unwrap();
        b.append(
            &scope,
            &[TimelineEntry::with_turn(
                json!({"type":"user_message","text":"old row","messageId":"m1","clientMessageId":"m1"}),
                "t1",
                "2026-11-25T10:00:00.000Z",
            )],
        )
        .unwrap();
        let head = b
            .create(
                &scope,
                TimelineSeed {
                    rows: vec![source_row(1, json!({"type":"system","text":"new history"}))],
                    epoch: Some("new".into()),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(head.epoch, "new");
        assert_eq!((head.seq, head.size, head.next_seq), (1, 1, 2));
        let rows = b.read_rows(&scope).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["item"]["text"], "new history");
    }

    /// A seed row with a corrupt seq (0, negative,
    /// `i64::MAX`, or missing) is rejected and the existing
    /// scope is left untouched — the same fail-closed rule
    /// migration staging enforces.
    #[test]
    fn create_with_corrupt_seed_seq_is_rejected_and_scope_untouched() {
        let b = SqliteTimelineBackend::open_in_memory().unwrap();
        let scope = TimelineScope::root("agent");
        b.create(
            &scope,
            TimelineSeed {
                epoch: Some("keep".into()),
                ..Default::default()
            },
        )
        .unwrap();
        b.append(
            &scope,
            &[TimelineEntry::with_turn(
                json!({"type":"user_message","text":"keep me","messageId":"m1","clientMessageId":"m1"}),
                "t1",
                "2026-11-25T10:00:00.000Z",
            )],
        )
        .unwrap();
        let head_before = b.head(&scope).unwrap().unwrap();
        let rows_before = b.read_rows(&scope).unwrap();

        for bad in [
            source_row(0, json!({"type":"system","text":"zero"})),
            source_row(-3, json!({"type":"system","text":"negative"})),
            source_row(i64::MAX, json!({"type":"system","text":"max"})),
            json!({"timestamp":"2026-11-25T10:00:00.000Z","item":{"type":"system","text":"no seq"}}),
        ] {
            let err = b
                .create(
                    &scope,
                    TimelineSeed {
                        rows: vec![source_row(1, json!({"type":"system","text":"valid"})), bad],
                        ..Default::default()
                    },
                )
                .unwrap_err();
            assert!(
                err.to_string().contains("seq"),
                "corrupt seed seq must be named: {err}"
            );
            assert_eq!(b.head(&scope).unwrap().unwrap(), head_before);
            assert_eq!(b.read_rows(&scope).unwrap(), rows_before);
        }
        let staged_tables: i64 = b
            .connection()
            .query_row(
                "SELECT COUNT(*) FROM sqlite_temp_master WHERE type = 'table' AND name = ?1",
                params![STAGING_TABLE],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(staged_tables, 0);
    }
}

#[cfg(test)]
mod budget_tests {
    use super::*;

    fn entry(item: Value, turn: &str) -> TimelineEntry {
        TimelineEntry::with_turn(item, turn, "2026-11-25T10:00:00.000Z")
    }

    fn user(text: &str, id: &str, turn: &str) -> TimelineEntry {
        entry(
            json!({"type":"user_message","text":text,"messageId":id,"clientMessageId":id}),
            turn,
        )
    }

    fn assistant(text: &str, turn: &str) -> TimelineEntry {
        entry(json!({"type":"assistant_message","text":text}), turn)
    }

    fn tool(call_id: &str, status: &str, turn: &str) -> TimelineEntry {
        entry(
            json!({"type":"tool_call","callId":call_id,"name":"shell","status":status,"error":null,"detail":{"type":"plain_text","label":call_id}}),
            turn,
        )
    }

    fn backend_with(agent: &str) -> (SqliteTimelineBackend, TimelineScope) {
        let b = SqliteTimelineBackend::open_in_memory().unwrap();
        let scope = TimelineScope::root(agent);
        b.create(
            &scope,
            TimelineSeed {
                epoch: Some("e".into()),
                ..Default::default()
            },
        )
        .unwrap();
        (b, scope)
    }

    fn texts(rows: &[Value]) -> Vec<String> {
        rows.iter()
            .map(|row| row["item"]["text"].as_str().unwrap_or("<none>").to_string())
            .collect()
    }

    fn seq_starts(rows: &[Value]) -> Vec<i64> {
        rows.iter()
            .map(|row| row["seqStart"].as_i64().unwrap())
            .collect()
    }

    fn scope_id(b: &SqliteTimelineBackend, agent: &str) -> i64 {
        b.connection()
            .query_row(
                "SELECT id FROM timeline_scopes WHERE agent_id = ?1 AND subagent_id IS NULL",
                params![agent],
                |row| row.get(0),
            )
            .unwrap()
    }

    /// Durable active payload bytes under the H3 definition:
    /// stored row JSON bytes plus streamed text chunk bytes
    /// of active rows.
    fn active_bytes(b: &SqliteTimelineBackend, agent: &str) -> i64 {
        let id = scope_id(b, agent);
        let rows: i64 = b
            .connection()
            .query_row(
                "SELECT COALESCE(SUM(LENGTH(CAST(row AS BLOB))),0) FROM timeline_rows \
                 WHERE scope_id = ?1 AND retired_by IS NULL",
                params![id],
                |row| row.get(0),
            )
            .unwrap();
        let text: i64 = b
            .connection()
            .query_row(
                "SELECT COALESCE(SUM(LENGTH(CAST(t.text_json AS BLOB))),0) \
                 FROM timeline_text t JOIN timeline_rows r \
                   ON r.scope_id = t.scope_id AND r.seq_start = t.seq_start \
                 WHERE t.scope_id = ?1 AND r.retired_by IS NULL",
                params![id],
                |row| row.get(0),
            )
            .unwrap();
        rows + text
    }

    fn text_chunks_at(b: &SqliteTimelineBackend, agent: &str, seq_start: i64) -> i64 {
        let id = scope_id(b, agent);
        b.connection()
            .query_row(
                "SELECT COUNT(*) FROM timeline_text WHERE scope_id = ?1 AND seq_start = ?2",
                params![id, seq_start],
                |row| row.get(0),
            )
            .unwrap()
    }

    #[test]
    fn retired_payloads_purged_beyond_newest_k_retirements() {
        let (mut b, scope) = backend_with("agent");
        b.retired_payload_retention = 2;

        b.append(&scope, &[user("q1", "m1", "t1"), assistant("a1", "t1")])
            .unwrap(); // 1,2
        b.retire(&scope, 2, &[]).unwrap(); // retirement 3 retires a1
        b.append(&scope, &[assistant("a2", "t1")]).unwrap(); // 4
        b.retire(&scope, 4, &[]).unwrap(); // retirement 5 retires a2
        b.append(&scope, &[assistant("a3", "t1")]).unwrap(); // 6
        b.retire(&scope, 6, &[]).unwrap(); // retirement 7 retires a3
        b.append(&scope, &[assistant("a4", "t1")]).unwrap(); // 8
        let head = b.retire(&scope, 8, &[]).unwrap().head; // retirement 9 retires a4

        // Only the newest 2 retirements' payloads survive.
        assert_eq!(texts(&b.retired_rows(&scope).unwrap()), vec!["a3", "a4"]);
        assert_eq!(text_chunks_at(&b, "agent", 2), 0, "purged text must go");
        assert_eq!(text_chunks_at(&b, "agent", 4), 0, "purged text must go");
        assert!(text_chunks_at(&b, "agent", 6) > 0);
        assert!(text_chunks_at(&b, "agent", 8) > 0);

        // Seq accounting and live rows are untouched by the
        // purge: next_seq advanced only by the retirements,
        // the live user row remains, retirement records stay.
        assert_eq!(head.next_seq, 10);
        assert_eq!(head.retirement_count, 4);
        assert_eq!(head.size, 1);
        assert_eq!(head.min_seq, 1);
        assert_eq!(texts(&b.read_rows(&scope).unwrap()), vec!["q1"]);
        let agent_scope = scope_id(&b, "agent");
        let retirements: i64 = b
            .connection()
            .query_row(
                "SELECT COUNT(*) FROM timeline_retirements WHERE scope_id = ?1",
                params![agent_scope],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(retirements, 4, "retirement records are kept");

        // A cursor from before the purges still resets via
        // the retirement-count mismatch, exactly as before.
        let page = b
            .fetch(
                &scope,
                json!({"direction":"after","limit":10,"cursor":{"epoch":"e","seq":2,"retirementCount":1}}),
            )
            .unwrap();
        assert_eq!(page["reset"], true);
        assert_eq!(page["staleCursor"], true);
    }

    #[test]
    fn append_past_budget_drops_oldest_turns_at_boundary() {
        let (mut b, scope) = backend_with("agent");
        b.append(
            &scope,
            &[user("q1", "m1", "t1"), assistant(&"x".repeat(800), "t1")],
        )
        .unwrap(); // 1,2
        let one_turn = active_bytes(&b, "agent");
        // One turn fits; two do not.
        b.active_history_budget_bytes = (one_turn + 100) as usize;

        let head = b
            .append(
                &scope,
                &[user("q2", "m2", "t2"), assistant(&"y".repeat(800), "t2")],
            )
            .unwrap()
            .head; // 3,4
        assert_eq!(head.min_seq, 3, "min_seq advances to the kept turn");
        assert_eq!(head.size, 2);
        assert_eq!(head.next_seq, 5);
        let rows = b.read_rows(&scope).unwrap();
        assert_eq!(seq_starts(&rows), vec![3, 4]);
        assert_eq!(rows[0]["item"]["type"], "user_message");
        assert_eq!(texts(&rows), vec!["q2", &"y".repeat(800)]);
        assert!(
            active_bytes(&b, "agent") <= b.active_history_budget_bytes as i64,
            "active bytes {} over budget {}",
            active_bytes(&b, "agent"),
            b.active_history_budget_bytes
        );
        // Dropped rows' text chunks are gone with them.
        assert_eq!(text_chunks_at(&b, "agent", 2), 0);

        // The next turn pushes turn 2 out the same way, and
        // seqs keep advancing monotonically.
        let head = b
            .append(
                &scope,
                &[user("q3", "m3", "t3"), assistant(&"z".repeat(800), "t3")],
            )
            .unwrap()
            .head; // 5,6
        assert_eq!(head.min_seq, 5);
        assert_eq!(head.next_seq, 7);
        assert_eq!(
            texts(&b.read_rows(&scope).unwrap()),
            vec!["q3", &"z".repeat(800)]
        );
    }

    #[test]
    fn in_flight_turn_rows_are_never_dropped() {
        let (mut b, scope) = backend_with("agent");
        b.append(&scope, &[user("q1", "m1", "t1")]).unwrap(); // 1
        b.active_history_budget_bytes = active_bytes(&b, "agent") as usize;

        // Same-turn growth past the budget: the only turn is
        // the in-flight one, so nothing may drop.
        b.append(&scope, &[assistant(&"x".repeat(500), "t1")])
            .unwrap(); // 2
        let head = b
            .append(&scope, &[assistant(&"y".repeat(500), "t1")])
            .unwrap()
            .head; // 3, folds into 2
        assert_eq!(head.min_seq, 1);
        assert_eq!(head.size, 2);
        let rows = b.read_rows(&scope).unwrap();
        assert_eq!(seq_starts(&rows), vec![1, 2]);
        assert_eq!(
            texts(&rows),
            vec!["q1", &format!("{}{}", "x".repeat(500), "y".repeat(500))]
        );
        assert!(active_bytes(&b, "agent") > b.active_history_budget_bytes as i64);

        // Once a newer turn exists, the old turn becomes
        // droppable and the newest turn stays whole.
        let head = b
            .append(
                &scope,
                &[user("q2", "m2", "t2"), assistant(&"z".repeat(500), "t2")],
            )
            .unwrap()
            .head; // 4,5
        assert_eq!(head.min_seq, 4);
        assert_eq!(
            texts(&b.read_rows(&scope).unwrap()),
            vec!["q2", &"z".repeat(500)]
        );
    }

    #[test]
    fn reads_over_truncated_head_stay_coherent() {
        let (mut b, scope) = backend_with("agent");
        b.append(
            &scope,
            &[user("q1", "m1", "t1"), assistant(&"x".repeat(800), "t1")],
        )
        .unwrap(); // 1,2
        b.active_history_budget_bytes = (active_bytes(&b, "agent") + 100) as usize;
        b.append(
            &scope,
            &[user("q2", "m2", "t2"), assistant(&"y".repeat(800), "t2")],
        )
        .unwrap(); // 3,4 -> turn 1 dropped
        b.append(
            &scope,
            &[user("q3", "m3", "t3"), assistant(&"z".repeat(800), "t3")],
        )
        .unwrap(); // 5,6 -> turn 2 dropped
        let head = b.head(&scope).unwrap().unwrap();
        assert_eq!(head.min_seq, 5);

        // A pre-truncation cursor gaps and resets to the tail.
        let page = b
            .fetch(
                &scope,
                json!({"direction":"after","limit":10,"cursor":{"epoch":"e","seq":2,"retirementCount":0}}),
            )
            .unwrap();
        assert_eq!(page["gap"], true);
        assert_eq!(page["reset"], true);
        assert_eq!(seq_starts(page["rows"].as_array().unwrap()), vec![5, 6]);
        assert_eq!(page["window"]["minSeq"], 5);

        // A cursor at the truncation boundary pages forward
        // without a gap.
        let page = b
            .fetch(
                &scope,
                json!({"direction":"after","limit":10,"cursor":{"epoch":"e","seq":4,"retirementCount":0}}),
            )
            .unwrap();
        assert_eq!(page["gap"], false);
        assert_eq!(page["reset"], false);
        assert_eq!(seq_starts(page["rows"].as_array().unwrap()), vec![5, 6]);
        assert_eq!(page["endSeq"], 6);

        // Whole-turn tail starts at the kept turn's trigger.
        let page = b
            .fetch(
                &scope,
                json!({"direction":"tail","limit":1,"wholeTurns":true}),
            )
            .unwrap();
        assert_eq!(seq_starts(page["rows"].as_array().unwrap()), vec![5, 6]);
        assert_eq!(page["hasOlder"], false);

        // Before the head there is nothing older.
        let page = b
            .fetch(
                &scope,
                json!({"direction":"before","limit":10,"cursor":{"epoch":"e","seq":5,"retirementCount":0}}),
            )
            .unwrap();
        assert!(page["rows"].as_array().unwrap().is_empty());
        assert_eq!(page["hasNewer"], true);

        // Forward paging from scratch starts at min_seq.
        let page = b.read_rows_page_after(&scope, None, 10).unwrap();
        assert_eq!(seq_starts(&page), vec![5, 6]);

        // Rewind cuts: dropped messages are gone, kept ones
        // resolve with ordinals counted over surviving rows.
        let known = ["user_message", "assistant_message"];
        assert!(b.rewind_cut(&scope, "m1", &known).unwrap().is_none());
        let cut = b.rewind_cut(&scope, "m3", &known).unwrap().unwrap();
        assert_eq!(cut.ordinal, 0);
        assert_eq!(cut.removed, 2);
    }

    #[test]
    fn cross_turn_identity_fold_blocks_dropping_its_segment() {
        // A tool row anchored in turn 1 folds its completion
        // during turn 2 (seq_end reaches into turn 2).
        // Dropping turn 1 would orphan turn 2's coverage of
        // that source seq, so the segment must be kept even
        // over budget — coherence beats the bound here.
        let (mut b, scope) = backend_with("agent");
        b.append(
            &scope,
            &[
                user("q1", "m1", "t1"),            // 1
                tool("c1", "running", "t1"),       // 2
                user("q2", "m2", "t2"),            // 3
                tool("c1", "completed", "t1"),     // 4, folds into 2
                assistant(&"z".repeat(800), "t2"), // 5
            ],
        )
        .unwrap();
        b.active_history_budget_bytes = 1;

        // Any append triggers enforcement; nothing may drop.
        let head = b.append(&scope, &[assistant("tail", "t2")]).unwrap().head; // 6, folds into 5
        assert_eq!(head.min_seq, 1);
        assert_eq!(seq_starts(&b.read_rows(&scope).unwrap()), vec![1, 2, 3, 5]);

        // Reads across the folded anchor stay coherent.
        let page = b
            .fetch(
                &scope,
                json!({"direction":"after","limit":10,"cursor":{"epoch":"e","seq":0,"retirementCount":0}}),
            )
            .unwrap();
        assert_eq!(
            seq_starts(page["rows"].as_array().unwrap()),
            vec![1, 2, 3, 5]
        );
        assert_eq!(page["rows"][1]["item"]["status"], "completed");
        assert_eq!(page["endSeq"], 6);
    }
}

#[cfg(test)]
mod whole_turn_ceiling_tests {
    use super::*;

    fn entry(item: Value, turn: &str) -> TimelineEntry {
        TimelineEntry::with_turn(item, turn, "2026-11-25T10:00:00.000Z")
    }

    fn user(text: &str, id: &str, turn: &str) -> TimelineEntry {
        entry(
            json!({"type":"user_message","text":text,"messageId":id,"clientMessageId":id}),
            turn,
        )
    }

    fn assistant(text: &str, turn: &str) -> TimelineEntry {
        entry(json!({"type":"assistant_message","text":text}), turn)
    }

    fn backend_with(agent: &str) -> (SqliteTimelineBackend, TimelineScope) {
        let b = SqliteTimelineBackend::open_in_memory().unwrap();
        let scope = TimelineScope::root(agent);
        b.create(
            &scope,
            TimelineSeed {
                epoch: Some("e".into()),
                ..Default::default()
            },
        )
        .unwrap();
        (b, scope)
    }

    fn seq_starts(rows: &[Value]) -> Vec<i64> {
        rows.iter()
            .map(|row| row["seqStart"].as_i64().unwrap())
            .collect()
    }

    fn scope_id(b: &SqliteTimelineBackend, agent: &str) -> i64 {
        b.connection()
            .query_row(
                "SELECT id FROM timeline_scopes WHERE agent_id = ?1 AND subagent_id IS NULL",
                params![agent],
                |row| row.get(0),
            )
            .unwrap()
    }

    /// Durable payload bytes (stored row JSON plus text
    /// chunks) of the given active rows — the same
    /// accounting the page ceiling enforces.
    fn page_bytes(b: &SqliteTimelineBackend, agent: &str, seqs: &[i64]) -> i64 {
        let id = scope_id(b, agent);
        let mut total = 0i64;
        for seq in seqs {
            let row_bytes: i64 = b
                .connection()
                .query_row(
                    "SELECT COALESCE(SUM(LENGTH(CAST(row AS BLOB))),0) FROM timeline_rows \
                     WHERE scope_id = ?1 AND retired_by IS NULL AND seq_start = ?2",
                    params![id, seq],
                    |row| row.get(0),
                )
                .unwrap();
            let text_bytes: i64 = b
                .connection()
                .query_row(
                    "SELECT COALESCE(SUM(LENGTH(CAST(text_json AS BLOB))),0) FROM timeline_text \
                     WHERE scope_id = ?1 AND seq_start = ?2",
                    params![id, seq],
                    |row| row.get(0),
                )
                .unwrap();
            total += row_bytes + text_bytes;
        }
        total
    }

    /// Estimated wire bytes of a page over the given rows:
    /// the `agent.logs` payload carries every row twice
    /// (legacy `items` plus fetch-page `rows`, text inlined
    /// in both), so the wire form is about twice the
    /// durable payload plus per-row framing. The page
    /// ceiling enforces this estimate so a capped page
    /// stays deliverable under the daemon's 64MiB outbound
    /// budget.
    fn page_wire_bytes(b: &SqliteTimelineBackend, agent: &str, seqs: &[i64]) -> i64 {
        2 * page_bytes(b, agent, seqs) + 256 * seqs.len() as i64
    }

    /// Four equal-sized turns (seqs 1-2, 3-4, 5-6, 7-8).
    /// Returns the durable bytes of exactly two turns.
    fn four_turns(b: &SqliteTimelineBackend, scope: &TimelineScope) -> i64 {
        let mut two_turns = 0;
        for n in 1..=4 {
            b.append(
                scope,
                &[
                    user(&format!("q{n}"), &format!("m{n}"), &format!("t{n}")),
                    assistant(&"x".repeat(800), &format!("t{n}")),
                ],
            )
            .unwrap();
            if n == 2 {
                two_turns = page_bytes(b, "agent", &[1, 2, 3, 4]);
            }
        }
        two_turns
    }

    #[test]
    fn whole_turn_ceiling_counts_wire_duplication() {
        let (mut b, scope) = backend_with("agent");
        let two_turns_durable = four_turns(&b, &scope);
        let two_turns_wire = page_wire_bytes(&b, "agent", &[1, 2, 3, 4]);
        let one_turn_wire = page_wire_bytes(&b, "agent", &[7, 8]);
        assert!(two_turns_wire > two_turns_durable);
        // Ceiling admits exactly one turn's wire form but
        // two turns' durable bytes: durable accounting
        // would keep two turns, whose items + rows wire
        // form passes the ceiling — the daemon's outbound
        // budget would close the socket instead of
        // delivering the page. The page must shed to the
        // newest turn alone.
        b.whole_turn_page_ceiling_bytes = one_turn_wire as usize;
        assert!(two_turns_durable <= one_turn_wire);

        let page = b
            .fetch(
                &scope,
                json!({"direction":"tail","limit":100,"wholeTurns":true}),
            )
            .unwrap();
        let rows = page["rows"].as_array().unwrap();
        assert_eq!(seq_starts(rows), vec![7, 8]);
        assert_eq!(page["startSeq"], 7);
        assert_eq!(page["hasOlder"], true);
        assert!(
            page_wire_bytes(&b, "agent", &seq_starts(rows)) <= one_turn_wire,
            "page wire bytes {} over ceiling {one_turn_wire}",
            page_wire_bytes(&b, "agent", &seq_starts(rows))
        );
    }

    #[test]
    fn whole_turn_tail_page_sheds_turns_past_ceiling() {
        let (mut b, scope) = backend_with("agent");
        four_turns(&b, &scope);
        let two_turns = page_wire_bytes(&b, "agent", &[1, 2, 3, 4]);
        b.whole_turn_page_ceiling_bytes = two_turns as usize;

        // The 4-turn window is twice the ceiling: the page
        // sheds the two oldest turns and starts at turn 3.
        let page = b
            .fetch(
                &scope,
                json!({"direction":"tail","limit":100,"wholeTurns":true}),
            )
            .unwrap();
        let rows = page["rows"].as_array().unwrap();
        assert_eq!(seq_starts(rows), vec![5, 6, 7, 8]);
        assert_eq!(page["startSeq"], 5);
        assert_eq!(page["endSeq"], 8);
        assert_eq!(page["hasOlder"], true);
        assert_eq!(page["hasNewer"], false);
        assert!(
            page_wire_bytes(&b, "agent", &seq_starts(rows)) <= two_turns,
            "page wire bytes {} over ceiling {two_turns}",
            page_wire_bytes(&b, "agent", &seq_starts(rows))
        );

        // Backward continuation from the shed page's start
        // covers exactly the shed turns: no loss, no dup.
        let page = b
            .fetch(
                &scope,
                json!({"direction":"before","limit":100,"wholeTurns":true,"cursor":{"epoch":"e","seq":5,"retirementCount":0}}),
            )
            .unwrap();
        let rows = page["rows"].as_array().unwrap();
        assert_eq!(seq_starts(rows), vec![1, 2, 3, 4]);
        assert_eq!(page["startSeq"], 1);
        assert_eq!(page["endSeq"], 4);
        assert_eq!(page["hasOlder"], false);
        assert_eq!(page["hasNewer"], true);
    }

    #[test]
    fn whole_turn_before_page_sheds_turns_past_ceiling() {
        let (mut b, scope) = backend_with("agent");
        four_turns(&b, &scope);
        let two_turns = page_wire_bytes(&b, "agent", &[1, 2, 3, 4]);
        b.whole_turn_page_ceiling_bytes = two_turns as usize;

        // Before the head with a wide limit: same shedding,
        // anchored at the newest end.
        let page = b
            .fetch(
                &scope,
                json!({"direction":"before","limit":100,"wholeTurns":true,"cursor":{"epoch":"e","seq":9,"retirementCount":0}}),
            )
            .unwrap();
        let rows = page["rows"].as_array().unwrap();
        assert_eq!(seq_starts(rows), vec![5, 6, 7, 8]);
        assert_eq!(page["startSeq"], 5);
        assert_eq!(page["endSeq"], 8);
        assert_eq!(page["hasOlder"], true);
        assert!(
            page_wire_bytes(&b, "agent", &seq_starts(rows)) <= two_turns,
            "page wire bytes {} over ceiling {two_turns}",
            page_wire_bytes(&b, "agent", &seq_starts(rows))
        );

        // A mid-history before page whose expansion fits
        // the ceiling keeps today's whole-turn window.
        let page = b
            .fetch(
                &scope,
                json!({"direction":"before","limit":1,"wholeTurns":true,"cursor":{"epoch":"e","seq":7,"retirementCount":0}}),
            )
            .unwrap();
        let rows = page["rows"].as_array().unwrap();
        assert_eq!(seq_starts(rows), vec![5, 6]);
        assert_eq!(page["startSeq"], 5);
        assert_eq!(page["endSeq"], 6);
        assert_eq!(page["hasOlder"], true);
        assert_eq!(page["hasNewer"], true);
    }

    #[test]
    fn single_oversized_turn_returns_alone() {
        let (mut b, scope) = backend_with("agent");
        b.append(
            &scope,
            &[user("q1", "m1", "t1"), assistant(&"x".repeat(800), "t1")],
        )
        .unwrap(); // 1,2
        b.append(
            &scope,
            &[user("q2", "m2", "t2"), assistant(&"y".repeat(4000), "t2")],
        )
        .unwrap(); // 3,4
                   // Ceiling far below either turn: the page is the
                   // newest turn alone, never empty, never split.
        b.whole_turn_page_ceiling_bytes = 64;

        let page = b
            .fetch(
                &scope,
                json!({"direction":"tail","limit":100,"wholeTurns":true}),
            )
            .unwrap();
        let rows = page["rows"].as_array().unwrap();
        assert_eq!(seq_starts(rows), vec![3, 4]);
        assert_eq!(page["startSeq"], 3);
        assert_eq!(page["hasOlder"], true);

        // A history that is one oversized turn returns it.
        let (mut b, scope) = backend_with("agent");
        b.append(
            &scope,
            &[user("q1", "m1", "t1"), assistant(&"x".repeat(4000), "t1")],
        )
        .unwrap(); // 1,2
        b.whole_turn_page_ceiling_bytes = 64;
        let page = b
            .fetch(
                &scope,
                json!({"direction":"tail","limit":1,"wholeTurns":true}),
            )
            .unwrap();
        let rows = page["rows"].as_array().unwrap();
        assert_eq!(seq_starts(rows), vec![1, 2]);
        assert_eq!(page["hasOlder"], false);
    }

    #[test]
    fn under_ceiling_whole_turns_expand_as_before() {
        let (b, scope) = backend_with("agent");
        four_turns(&b, &scope);

        // Tail limit 1 expands back to the last turn's
        // trigger row.
        let page = b
            .fetch(
                &scope,
                json!({"direction":"tail","limit":1,"wholeTurns":true}),
            )
            .unwrap();
        let rows = page["rows"].as_array().unwrap();
        assert_eq!(seq_starts(rows), vec![7, 8]);
        assert_eq!(page["startSeq"], 7);
        assert_eq!(page["hasOlder"], true);

        // Before limit 1 at a turn's trigger expands
        // forward to the turn's end.
        let page = b
            .fetch(
                &scope,
                json!({"direction":"before","limit":1,"wholeTurns":true,"cursor":{"epoch":"e","seq":8,"retirementCount":0}}),
            )
            .unwrap();
        let rows = page["rows"].as_array().unwrap();
        assert_eq!(seq_starts(rows), vec![7, 8]);
        assert_eq!(page["endSeq"], 8);
        assert_eq!(page["hasNewer"], false);

        // Plain (non-wholeTurns) paging is unchanged: the
        // ceiling never applies.
        let page = b
            .fetch(&scope, json!({"direction":"tail","limit":100}))
            .unwrap();
        assert_eq!(
            seq_starts(page["rows"].as_array().unwrap()),
            vec![1, 2, 3, 4, 5, 6, 7, 8]
        );
    }
}
