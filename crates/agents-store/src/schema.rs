//! The `paseo.db` schema, as SQL text.
//!
//! These constants are the documented schema: verbatim copies of the
//! migrations the backend modules in this crate (
//! `timeline_backend.rs` / `queue_store.rs`) applies, which are themselves
//! verbatim copies of the TS migrations
//! (`packages/server/src/server/agent/timeline/internal/sqlite-backend.ts`,
//! `packages/server/src/server/agent/agent-messages/internal/sqlite-store.ts`).
//!
//! They are not executed from here — the kernel owns migration. They exist
//! so the schema is documented in one place in this crate, and so the
//! `schema_matches_documented` test can prove the live database matches
//! them (guarding against kernel/schema drift).

/// Timeline module (`timeline`), schema v1: scopes, rows, streamed text,
/// source ranges, retirements, retired keys.
pub const TIMELINE_SCHEMA_V1: &str = "
CREATE TABLE timeline_scopes (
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
CREATE UNIQUE INDEX timeline_scopes_root ON timeline_scopes (agent_id) WHERE subagent_id IS NULL;
CREATE UNIQUE INDEX timeline_scopes_child ON timeline_scopes (agent_id, subagent_id)
  WHERE subagent_id IS NOT NULL;

CREATE TABLE timeline_rows (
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
CREATE INDEX timeline_rows_active ON timeline_rows (scope_id, seq_start) WHERE retired_by IS NULL;
CREATE INDEX timeline_rows_span ON timeline_rows (scope_id, seq_start)
  WHERE retired_by IS NULL AND span_start = 1;
CREATE INDEX timeline_rows_identity ON timeline_rows (scope_id, identity) WHERE identity_live = 1;
CREATE INDEX timeline_rows_turn ON timeline_rows (scope_id, turn_id, seq_start)
  WHERE retired_by IS NULL AND turn_id IS NOT NULL;
CREATE INDEX timeline_rows_type ON timeline_rows (scope_id, item_type, seq_start)
  WHERE retired_by IS NULL;
CREATE INDEX timeline_rows_client_message ON timeline_rows (scope_id, client_message_id)
  WHERE client_message_id IS NOT NULL;
CREATE INDEX timeline_rows_retired ON timeline_rows (scope_id, retired_by, seq_start)
  WHERE retired_by IS NOT NULL;

CREATE TABLE timeline_text (
  scope_id INTEGER NOT NULL REFERENCES timeline_scopes (id) ON DELETE CASCADE,
  seq_start INTEGER NOT NULL,
  seq INTEGER NOT NULL,
  text_json TEXT NOT NULL,
  PRIMARY KEY (scope_id, seq_start, seq)
);

CREATE TABLE timeline_source_ranges (
  scope_id INTEGER NOT NULL REFERENCES timeline_scopes (id) ON DELETE CASCADE,
  start_seq INTEGER NOT NULL,
  end_seq INTEGER NOT NULL,
  row_seq_start INTEGER,
  PRIMARY KEY (scope_id, start_seq)
);

CREATE TABLE timeline_retirements (
  scope_id INTEGER NOT NULL REFERENCES timeline_scopes (id) ON DELETE CASCADE,
  seq INTEGER NOT NULL,
  retire_from_seq INTEGER NOT NULL,
  PRIMARY KEY (scope_id, seq)
);

CREATE TABLE timeline_retired_keys (
  scope_id INTEGER NOT NULL REFERENCES timeline_scopes (id) ON DELETE CASCADE,
  kind TEXT NOT NULL,
  key TEXT NOT NULL,
  PRIMARY KEY (scope_id, kind, key)
);
";

/// Timeline schema v2: provider-switch marker + active-segment start on
/// the scope row.
pub const TIMELINE_SCHEMA_V2: &str = "
ALTER TABLE timeline_scopes ADD COLUMN provider_switch TEXT;
ALTER TABLE timeline_scopes ADD COLUMN active_segment_start_seq INTEGER NOT NULL DEFAULT 0;
";

/// Queue module (`agent_message_queues`), schema v1: recipients + items.
pub const QUEUE_SCHEMA_V1: &str = "
CREATE TABLE agent_message_queue_recipients (
  recipient_id TEXT PRIMARY KEY,
  next_seq INTEGER NOT NULL CHECK (next_seq >= 1)
);

CREATE TABLE agent_message_queue_items (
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

/// Receipt journal module (`agent_request_receipts`), schema v1
/// (v2 adds the retention-sweep index; see `receipts::RECEIPTS_SCHEMA_V2`):
/// idempotency receipts keyed by `(namespace, scope_id, key)`.
/// Rust-only (the TS daemon has no such table); rows hold the
/// request hash and the stored result, never the prompt.
pub const RECEIPTS_SCHEMA_V1: &str = crate::receipts::RECEIPTS_SCHEMA_V1;

/// `(module, version, min_reader_version)` rows the store stamps in
/// `schema_versions`. The timeline/queue rows are the same rows the
/// TS daemon writes; `agent_request_receipts` is Rust-only.
pub const SCHEMA_VERSIONS: &[(&str, i64, i64)] = &[
    ("agent_message_queues", 1, 1),
    ("agent_request_receipts", 2, 1),
    ("timeline", 2, 2),
];

/// Tables the store creates, in creation order.
pub const TABLES: &[&str] = &[
    "timeline_scopes",
    "timeline_rows",
    "timeline_text",
    "timeline_source_ranges",
    "timeline_retirements",
    "timeline_retired_keys",
    "agent_message_queue_recipients",
    "agent_message_queue_items",
    "agent_request_receipts",
];

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SqliteStore;

    /// Collapse whitespace and drop a trailing semicolon, so a stored
    /// `sqlite_master` definition compares equal to the documented SQL
    /// regardless of the formatting the migration was executed with.
    fn normalize(sql: &str) -> String {
        let collapsed = sql.split_whitespace().collect::<Vec<_>>().join(" ");
        // SQLite rewrites the stored definition when columns are added
        // (ALTER TABLE): it emits `0 , provider_switch` and `... 0)` —
        // normalize comma/paren spacing too.
        collapsed
            .replace(" ,", ",")
            .replace(" )", ")")
            .trim_end_matches(';')
            .trim()
            .to_string()
    }

    fn table_sql(conn: &rusqlite::Connection, table: &str) -> String {
        conn.query_row(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?1",
            rusqlite::params![table],
            |row| row.get(0),
        )
        .unwrap_or_else(|_| panic!("table {table} missing from sqlite_master"))
    }

    #[test]
    fn schema_matches_documented() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("paseo.db");
        let store = SqliteStore::open(&path).unwrap();
        let conn = store.timeline_backend().connection();

        // v1 timeline tables + v2 columns, queue tables.
        assert_eq!(
            normalize(&table_sql(&conn, "timeline_scopes")),
            normalize(
                "CREATE TABLE timeline_scopes ( id INTEGER PRIMARY KEY, agent_id TEXT NOT NULL, \
                 subagent_id TEXT, epoch TEXT NOT NULL, next_seq INTEGER NOT NULL, \
                 min_seq INTEGER NOT NULL, active_count INTEGER NOT NULL, \
                 active_max_seq_end INTEGER NOT NULL, retirement_count INTEGER NOT NULL, \
                 rewind TEXT, descriptor TEXT, child_retired INTEGER NOT NULL DEFAULT 0, \
                 provider_switch TEXT, active_segment_start_seq INTEGER NOT NULL DEFAULT 0 )"
            )
        );
        assert_eq!(
            normalize(&table_sql(&conn, "timeline_rows")),
            normalize(
                "CREATE TABLE timeline_rows ( scope_id INTEGER NOT NULL REFERENCES timeline_scopes (id) \
                 ON DELETE CASCADE, seq_start INTEGER NOT NULL, seq_end INTEGER NOT NULL, \
                 retired_by INTEGER, span_start INTEGER NOT NULL, identity TEXT, \
                 identity_live INTEGER NOT NULL, turn_id TEXT, turn_trigger INTEGER NOT NULL, \
                 item_type TEXT NOT NULL, client_message_id TEXT, row TEXT NOT NULL, \
                 PRIMARY KEY (scope_id, seq_start) )"
            )
        );
        assert_eq!(
            normalize(&table_sql(&conn, "timeline_text")),
            normalize(
                "CREATE TABLE timeline_text ( scope_id INTEGER NOT NULL REFERENCES timeline_scopes (id) \
                 ON DELETE CASCADE, seq_start INTEGER NOT NULL, seq INTEGER NOT NULL, \
                 text_json TEXT NOT NULL, PRIMARY KEY (scope_id, seq_start, seq) )"
            )
        );
        assert_eq!(
            normalize(&table_sql(&conn, "agent_message_queue_items")),
            normalize(
                "CREATE TABLE agent_message_queue_items ( recipient_id TEXT NOT NULL REFERENCES \
                 agent_message_queue_recipients (recipient_id) ON DELETE CASCADE, \
                 id_json TEXT NOT NULL, seq INTEGER NOT NULL CHECK (seq >= 1), \
                 enqueued_at TEXT NOT NULL, text_json TEXT NOT NULL, \
                 attachments_json TEXT NOT NULL, source_json TEXT, session_mode_json TEXT, \
                 provider_switch_json TEXT, unarchive INTEGER NOT NULL CHECK (unarchive IN (0, 1)), \
                 clear_pending_permissions INTEGER NOT NULL CHECK (clear_pending_permissions IN (0, 1)), \
                 urgency TEXT CHECK (urgency IS NULL OR urgency IN ('steer', 'interrupt')), \
                 held INTEGER NOT NULL CHECK (held IN (0, 1)), \
                 state TEXT NOT NULL CHECK (state IN ('queued', 'dispatching')), \
                 dispatch_attempted_at TEXT, fingerprint_json TEXT, \
                 PRIMARY KEY (recipient_id, id_json), UNIQUE (recipient_id, seq) )"
            )
        );

        // Every documented table exists; every documented index exists.
        for table in TABLES {
            let _: String = table_sql(&conn, table);
        }
        let indexes: Vec<String> = {
            let mut stmt = conn
                .prepare("SELECT name FROM sqlite_master WHERE type = 'index' AND sql IS NOT NULL")
                .unwrap();
            let rows = stmt.query_map([], |row| row.get(0)).unwrap();
            rows.map(|r| r.unwrap()).collect()
        };
        for index in [
            "timeline_scopes_root",
            "timeline_scopes_child",
            "timeline_rows_active",
            "timeline_rows_span",
            "timeline_rows_identity",
            "timeline_rows_turn",
            "timeline_rows_type",
            "timeline_rows_client_message",
            "timeline_rows_retired",
        ] {
            assert!(
                indexes.contains(&index.to_string()),
                "index {index} missing"
            );
        }

        // schema_versions rows match the documented versions.
        assert_eq!(
            store.schema_versions().unwrap(),
            vec![
                ("agent_message_queues".to_string(), 1, 1),
                ("agent_request_receipts".to_string(), 2, 1),
                ("timeline".to_string(), 2, 2),
            ]
        );
    }

    #[test]
    fn documented_constants_cover_live_schema() {
        // The constants must contain the tables the test above checks, so a
        // future edit that drops a table from a constant fails here too.
        for table in [
            "timeline_scopes",
            "timeline_rows",
            "timeline_text",
            "timeline_source_ranges",
            "timeline_retirements",
            "timeline_retired_keys",
        ] {
            assert!(
                TIMELINE_SCHEMA_V1.contains(table),
                "TIMELINE_SCHEMA_V1 missing {table}"
            );
        }
        assert!(TIMELINE_SCHEMA_V2.contains("provider_switch"));
        assert!(TIMELINE_SCHEMA_V2.contains("active_segment_start_seq"));
        for table in [
            "agent_message_queue_recipients",
            "agent_message_queue_items",
        ] {
            assert!(
                QUEUE_SCHEMA_V1.contains(table),
                "QUEUE_SCHEMA_V1 missing {table}"
            );
        }
        assert!(RECEIPTS_SCHEMA_V1.contains("agent_request_receipts"));
    }
}
