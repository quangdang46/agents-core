//! JSONL → SQLite migration.
//!
//! v1 `agents-core` stores timelines as JSONL (`$HOME/timeline/{agent_id}.jsonl`,
//! one `TimelineItem` per line — see `crates/agents-core/src/timeline.rs`).
//! The SQLite backend keeps the same row shape, so migration is a format
//! move, not a data remodel: each JSONL line becomes one kernel source row
//! with its original `seq`, and the scope's `next_seq` continues after the
//! highest imported sequence.
//!
//! Rules:
//!
//! * lines are read in file order; a later line with the same `seq`
//!   replaces the earlier one (the JSONL store appends folded updates as
//!   new lines with the same `seq` — loading keeps the last per seq);
//! * rows are imported in ascending `seq` order;
//! * migration **replaces** the SQLite scope, so re-running it
//!   re-imports the JSONL file as-is;
//! * assistant continuations, tool-call identity updates, steered
//!   merges, and provider switches re-fold while importing, so folded
//!   JSONL rows stay folded.
//!
//! The import streams: each line is parsed, validated, converted, and
//! staged into a TEMP table on the timeline connection (see
//! [`crate::StagedTimelineReplace`]), so RAM stays O(one row) however
//! large the legacy timeline is. The whole file is validated into
//! staging before the existing scope is touched — a malformed line
//! anywhere, including the last one, leaves the pre-existing scope
//! untouched and drops the staging table, so a retry after fixing the
//! file starts clean. The replace itself is one transaction folding
//! the staging cursor in ascending `seq` order.

use crate::error::StoreError;
#[cfg(test)]
use crate::timeline::TimelineStore as _;
use crate::timeline_backend::{StagedTimelineReplace, TimelineScope};
use crate::SqliteStore;
use agents_js::parse_budget::{shared_parse_budget, ParseBudget};
use serde_json::{Map, Value};
use std::io::{BufRead, Read};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Per-line cap for migration reads (loader parity:
/// `agents-core` stdio line cap; store cannot depend on core).
const MAX_JSONL_LINE_BYTES: usize = 100 * 1024 * 1024;

/// What one JSONL file's migration did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrationReport {
    pub agent_id: String,
    pub source_path: PathBuf,
    pub lines_read: usize,
    pub rows_imported: usize,
    pub max_seq: i64,
    pub next_seq: i64,
}

/// Add the camelCase identity alias for `item_obj`'s type
/// (`clientMessageId` / `messageId` / `callId`), cloning only
/// the id value itself.
fn add_identity_alias(item_obj: &mut Map<String, Value>) {
    let (source, alias) = match item_obj.get("type").and_then(Value::as_str) {
        Some("user_message") => ("message_id", "clientMessageId"),
        Some("assistant_message") => ("message_id", "messageId"),
        Some("tool_call") | Some("tool_result") => ("call_id", "callId"),
        _ => return,
    };
    if let Some(id) = item_obj.get(source).cloned() {
        item_obj.insert(alias.into(), id);
    }
}

/// Translate a flattened `agents-core` `TimelineItem` JSON object into the
/// kernel item object: the same object plus the camelCase aliases the
/// kernel's fold/identity logic reads — `clientMessageId` for
/// `user_message`, `messageId` for `assistant_message`, `callId` for
/// `tool_call`/`tool_result`. The snake_case originals are kept: the item
/// JSON is opaque to the kernel apart from those keys, and `agents-core`
/// deserializes it back ignoring the aliases.
///
/// Consumes the item: field values move into the kernel object
/// instead of deep-cloning every value (migration owns each
/// parsed line, so the clone was a full extra copy per row).
pub fn agents_core_item_to_kernel_item(item: Value) -> Value {
    let Value::Object(obj) = item else {
        return item;
    };
    let mut item_obj = Map::new();
    for (key, value) in obj {
        if matches!(key.as_str(), "seq" | "timestamp" | "turnId") {
            continue;
        }
        item_obj.insert(key, value);
    }
    add_identity_alias(&mut item_obj);
    Value::Object(item_obj)
}

/// Translate one `agents-core` `TimelineItem` JSON object into a kernel
/// source row (`{"seq", "timestamp", "turnId"?, "item"}`), consuming
/// the item (values move; see [`agents_core_item_to_kernel_item`]).
/// Returns `None` when the line has no integer `seq`.
pub fn jsonl_item_to_kernel_row(item: Value) -> Option<Value> {
    let Value::Object(obj) = item else {
        return None;
    };
    let (mut seq, mut timestamp, mut turn_id) = (None, None, None);
    let mut item_obj = Map::new();
    for (key, value) in obj {
        match key.as_str() {
            "seq" => seq = Some(value),
            "timestamp" => timestamp = Some(value),
            "turnId" => turn_id = Some(value),
            _ => {
                item_obj.insert(key, value);
            }
        }
    }
    let seq = seq?.as_i64()?;
    add_identity_alias(&mut item_obj);
    let mut row = Map::new();
    row.insert("seq".into(), Value::from(seq));
    if let Some(ts) = timestamp {
        row.insert("timestamp".into(), ts);
    }
    if let Some(turn) = turn_id {
        row.insert("turnId".into(), turn);
    }
    row.insert("item".into(), Value::Object(item_obj));
    Some(Value::Object(row))
}
/// A migration source path echoed in an error/log line:
/// bounded + sanitized (a planted file name is foreign
/// data). Ordinary paths render exactly as `display()`.
fn bound_path_echo(path: &Path) -> String {
    agents_text::log_sanitize::log_field_capped(
        &path.to_string_lossy(),
        crate::MAX_STORE_ECHO_BYTES * 2,
    )
    .to_string()
}

/// Stream a JSONL timeline file into staging: blank lines skipped,
/// malformed lines rejected with their line number, each converted
/// kernel source row staged under its `seq` (a later line with the
/// same `seq` replaces the earlier staged row). Returns the number
/// of non-blank lines read (before same-`seq` folding). One line
/// and one converted row are in RAM at a time; on any error the
/// caller drops the staging handle, which drops the staging table
/// and leaves the existing scope untouched.
fn stream_jsonl_to_staging(
    file: std::fs::File,
    path: &Path,
    staging: &mut StagedTimelineReplace<'_>,
) -> Result<usize, StoreError> {
    stream_jsonl_to_staging_budgeted(file, path, staging, &shared_parse_budget())
}

fn stream_jsonl_to_staging_budgeted(
    file: std::fs::File,
    path: &Path,
    staging: &mut StagedTimelineReplace<'_>,
    budget: &Arc<ParseBudget>,
) -> Result<usize, StoreError> {
    let mut reader = std::io::BufReader::with_capacity(64 * 1024, file);
    let mut lines_read = 0;
    let mut index = 0usize;
    let mut line = String::new();
    loop {
        // Capped line read: one hostile line must not OOM
        // startup migration (loader parity). The buffer is
        // reused across lines.
        line.clear();
        let read = reader
            .by_ref()
            .take(MAX_JSONL_LINE_BYTES as u64 + 1)
            .read_line(&mut line)?;
        if read == 0 {
            break;
        }
        if line.len() > MAX_JSONL_LINE_BYTES {
            return Err(StoreError::Message(format!(
                "line {} of {} exceeds the {}-byte line cap",
                index + 1,
                bound_path_echo(path),
                MAX_JSONL_LINE_BYTES
            )));
        }
        index += 1;
        if line.trim().is_empty() {
            continue;
        }
        lines_read += 1;
        // Charge parse expansion against the shared budget
        // before parsing (number-dense line expands many x);
        // guard held until the row is staged. Refusal drops
        // staging, existing scope untouched, marker retries.
        let _parse_guard = budget.try_acquire_json(line.as_bytes()).ok_or_else(|| {
            StoreError::Message(format!(
                "line {} of {} exceeds the shared JSON parse budget",
                index,
                bound_path_echo(path)
            ))
        })?;
        let item: Value = serde_json::from_str(&line).map_err(|e| {
            StoreError::Message(format!(
                "invalid JSON on line {} of {}: {}",
                index,
                bound_path_echo(path),
                crate::bound_store_parse_error(&e)
            ))
        })?;
        let Some(row) = jsonl_item_to_kernel_row(item) else {
            return Err(StoreError::Message(format!(
                "line {} of {} has no integer seq",
                index,
                bound_path_echo(path)
            )));
        };
        let seq = row.get("seq").and_then(Value::as_i64).unwrap_or(0);
        // Seqs are 1-based and `next_seq = max_seq + 1` must stay
        // representable: 0/negative/`i64::MAX` is a corrupt row,
        // not a sequence to import (it would seed the SQLite
        // scope at/under existing rows or with no successor).
        if !(1..i64::MAX).contains(&seq) {
            return Err(StoreError::Message(format!(
                "line {} of {} has corrupt seq {seq}",
                index,
                bound_path_echo(path)
            )));
        }
        let row_json = serde_json::to_string(&row)?;
        staging.stage_source_row(seq, &row_json)?;
    }
    Ok(lines_read)
}

/// Migrate one JSONL file into the store, replacing the agent's SQLite
/// timeline scope with the file's rows, sequence preserved. The file
/// is fully parsed and validated into TEMP staging first; only then
/// does one transaction delete the old scope and fold the staged
/// rows in ascending `seq` order, so a malformed file leaves any
/// pre-existing scope untouched.
pub fn migrate_jsonl_file(
    path: &Path,
    store: &SqliteStore,
    agent_id: &str,
) -> Result<MigrationReport, StoreError> {
    // Regular-file open first: a FIFO at the timeline path errors
    // fast instead of hanging startup migration forever, and a
    // missing file never touches the database.
    let file = agents_fs::regular_file::open_regular_file(path)?;
    let mut staging = store.timeline_backend().begin_staged_replace()?;
    let lines_read = stream_jsonl_to_staging(file, path, &mut staging)?;
    let outcome = staging.commit_replace(&TimelineScope::root(agent_id))?;
    Ok(MigrationReport {
        agent_id: agent_id.to_string(),
        source_path: path.to_path_buf(),
        lines_read,
        rows_imported: outcome.rows_staged,
        max_seq: outcome.max_seq,
        next_seq: outcome.next_seq,
    })
}

/// Migrate every `$HOME/timeline/*.jsonl` file into the store, one report
/// per file, in file-name order. A missing `timeline/` directory migrates
/// nothing. The agent id is the file stem.
pub fn migrate_jsonl_timeline_dir(
    home: &Path,
    store: &SqliteStore,
) -> Result<Vec<MigrationReport>, StoreError> {
    let dir = home.join("timeline");
    let entries = match std::fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e.into()),
    };
    let mut paths: Vec<PathBuf> = Vec::new();
    for entry in entries {
        let path = entry?.path();
        if path.extension().and_then(|e| e.to_str()) == Some("jsonl") {
            paths.push(path);
        }
    }
    paths.sort();
    let mut reports = Vec::new();
    for path in paths {
        // The stem is the agent id: a non-UTF-8 (or empty) stem
        // must not import rows under an empty id, where they
        // would merge with every other such file and surface as
        // a phantom agent. Skip loudly, file left in place.
        let Some(agent_id) = path
            .file_stem()
            .and_then(|s| s.to_str())
            .filter(|id| !id.is_empty())
        else {
            eprintln!(
                "warning: skipping timeline file {}: file name is not a valid agent id",
                bound_path_echo(&path)
            );
            continue;
        };
        reports.push(migrate_jsonl_file(&path, store, agent_id)?);
    }
    Ok(reports)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write_jsonl(dir: &Path, agent_id: &str, lines: &[&str]) -> PathBuf {
        let path = dir.join(format!("{agent_id}.jsonl"));
        std::fs::write(&path, lines.join("\n") + "\n").unwrap();
        path
    }

    fn staging_table_count(store: &SqliteStore) -> i64 {
        store
            .timeline_backend()
            .connection()
            .query_row(
                "SELECT COUNT(*) FROM sqlite_temp_master WHERE type = 'table' AND name = ?1",
                rusqlite::params![crate::timeline_backend::STAGING_TABLE],
                |row| row.get(0),
            )
            .unwrap()
    }

    #[cfg(unix)]
    #[test]
    fn migration_skips_non_utf8_stem_instead_of_empty_id() {
        use std::os::unix::ffi::OsStringExt;
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path();
        let timeline_dir = home.join("timeline");
        std::fs::create_dir_all(&timeline_dir).unwrap();
        let line = r#"{"seq":1,"timestamp":"2026-12-11T10:00:00.000Z","turnId":"t1","type":"user_message","message_id":"m1","text":"hi"}"#;
        write_jsonl(&timeline_dir, "agent-1", &[line]);
        // Non-UTF-8 stem: previously imported under agent id "".
        let bad = std::ffi::OsString::from_vec(vec![0xff, b'.', b'j', b's', b'o', b'n', b'l']);
        std::fs::write(timeline_dir.join(bad), format!("{line}\n")).unwrap();
        let store = SqliteStore::open(&home.join("paseo.db")).unwrap();
        let reports = migrate_jsonl_timeline_dir(home, &store).unwrap();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].agent_id, "agent-1");
        assert!(store.head("").unwrap().is_none());
    }

    #[test]
    fn migration_dense_line_refused_by_parse_budget_scope_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let dense = format!(
            "{{\"seq\":1,\"type\":\"system\",\"x\":[{}0]}}",
            "0,".repeat(8192)
        );
        let path = write_jsonl(dir.path(), "agent-1", &[&dense]);
        let store = SqliteStore::open_in_memory().unwrap();
        let budget = ParseBudget::new(64 * 1024);
        let mut staging = store.timeline_backend().begin_staged_replace().unwrap();
        let file = agents_fs::regular_file::open_regular_file(&path).unwrap();
        let err = stream_jsonl_to_staging_budgeted(file, &path, &mut staging, &budget).unwrap_err();
        assert!(err.to_string().contains("parse budget"), "{err}");
        drop(staging);
        assert_eq!(budget.used_bytes(), 0, "guard released on refusal");
        assert!(store.head("agent-1").unwrap().is_none());
        assert_eq!(staging_table_count(&store), 0);
        // Retry with room succeeds: refusal is not sticky.
        let report = migrate_jsonl_file(&path, &store, "agent-1").unwrap();
        assert_eq!(report.rows_imported, 1);
    }

    #[test]
    fn migration_preserves_sequence() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path();
        let timeline_dir = home.join("timeline");
        std::fs::create_dir_all(&timeline_dir).unwrap();
        // agents-core JSONL shape: flattened TimelineItem, seqs 1..3, plus a
        // folded update of seq 2 (same seq, later line wins).
        let path = write_jsonl(
            &timeline_dir,
            "agent-1",
            &[
                r#"{"seq":1,"timestamp":"2026-12-11T10:00:00.000Z","turnId":"t1","type":"user_message","message_id":"m1","text":"hello"}"#,
                r#"{"seq":2,"timestamp":"2026-12-11T10:00:01.000Z","turnId":"t1","type":"assistant_message","message_id":"a1","text":"Hel"}"#,
                r#"{"seq":3,"timestamp":"2026-12-11T10:00:02.000Z","turnId":"t1","type":"tool_call","call_id":"c1","name":"shell","status":"running"}"#,
                r#"{"seq":2,"timestamp":"2026-12-11T10:00:03.000Z","turnId":"t1","type":"assistant_message","message_id":"a1","text":"Hello"}"#,
            ],
        );
        let db = home.join("paseo.db");
        let store = SqliteStore::open(&db).unwrap();
        let report = migrate_jsonl_file(&path, &store, "agent-1").unwrap();
        assert_eq!(report.lines_read, 4);
        assert_eq!(report.rows_imported, 3);
        assert_eq!(report.max_seq, 3);
        assert_eq!(report.next_seq, 4);

        let head = store.head("agent-1").unwrap().unwrap();
        assert_eq!(head.seq, 3);
        assert_eq!(head.size, 3);
        let rows = store.read_rows("agent-1").unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0]["seqStart"], 1);
        assert_eq!(rows[0]["item"]["type"], "user_message");
        assert_eq!(rows[0]["item"]["clientMessageId"], "m1");
        assert_eq!(rows[1]["seqStart"], 2);
        assert_eq!(rows[1]["item"]["text"], "Hello"); // folded update won
        assert_eq!(rows[2]["item"]["type"], "tool_call");
        assert_eq!(rows[2]["item"]["callId"], "c1");

        // Appending after migration continues the sequence.
        let appended = store
            .append(
                "agent-1",
                &[crate::TimelineEntry::with_turn(
                    serde_json::json!({"type":"user_message","text":"again","messageId":"m2","clientMessageId":"m2"}),
                    "t2",
                    "2026-12-11T10:00:04.000Z",
                )],
            )
            .unwrap();
        assert_eq!(appended.head.seq, 4);

        // Reopening the file keeps everything (restart persistence).
        drop(store);
        let store = SqliteStore::open(&db).unwrap();
        let rows = store.read_rows("agent-1").unwrap();
        assert_eq!(rows.len(), 4);
        assert_eq!(rows[3]["seqStart"], 4);
    }

    #[test]
    fn dir_migration_skips_missing_dir_and_migrates_all_files() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path();
        let store = SqliteStore::open_in_memory().unwrap();
        assert!(migrate_jsonl_timeline_dir(home, &store).unwrap().is_empty());

        let timeline_dir = home.join("timeline");
        std::fs::create_dir_all(&timeline_dir).unwrap();
        write_jsonl(
            &timeline_dir,
            "b-agent",
            &[r#"{"seq":1,"timestamp":"2026-12-11T10:00:00.000Z","type":"system","text":"boot"}"#],
        );
        write_jsonl(
            &timeline_dir,
            "a-agent",
            &[r#"{"seq":5,"timestamp":"2026-12-11T10:00:00.000Z","type":"system","text":"boot"}"#],
        );
        let reports = migrate_jsonl_timeline_dir(home, &store).unwrap();
        assert_eq!(reports.len(), 2);
        // File-name order.
        assert_eq!(reports[0].agent_id, "a-agent");
        assert_eq!(reports[0].max_seq, 5);
        assert_eq!(reports[0].next_seq, 6);
        assert_eq!(reports[1].agent_id, "b-agent");
        assert_eq!(store.head("a-agent").unwrap().unwrap().seq, 5);
    }

    #[test]
    fn migration_out_of_order_duplicate_continuation_and_identity() {
        // Equivalence pin for the staged streaming import:
        // out-of-order seqs import ascending, a later duplicate
        // seq wins, assistant chunks with one message id fold
        // into a single row spanning both seqs, a tool-call
        // identity update folds in place, and appends continue
        // after the true max.
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path();
        let timeline_dir = home.join("timeline");
        std::fs::create_dir_all(&timeline_dir).unwrap();
        let path = write_jsonl(
            &timeline_dir,
            "agent-1",
            &[
                r#"{"seq":3,"timestamp":"2026-12-11T10:00:02.000Z","turnId":"t1","type":"tool_call","call_id":"c1","name":"shell","status":"running"}"#,
                r#"{"seq":1,"timestamp":"2026-12-11T10:00:00.000Z","turnId":"t1","type":"assistant_message","message_id":"a1","text":"Hel"}"#,
                r#"{"seq":2,"timestamp":"2026-12-11T10:00:01.000Z","turnId":"t1","type":"assistant_message","message_id":"a1","text":"lo"}"#,
                r#"{"seq":4,"timestamp":"2026-12-11T10:00:03.000Z","turnId":"t1","type":"tool_call","call_id":"c1","name":"shell","status":"completed"}"#,
                // Duplicate seq 3, later line wins over the
                // running tool call above.
                r#"{"seq":3,"timestamp":"2026-12-11T10:00:02.500Z","turnId":"t1","type":"tool_call","call_id":"c1","name":"shell","status":"running","input":{"cmd":"ls"}}"#,
            ],
        );
        let store = SqliteStore::open_in_memory().unwrap();
        let report = migrate_jsonl_file(&path, &store, "agent-1").unwrap();
        assert_eq!(report.lines_read, 5);
        assert_eq!(report.rows_imported, 4);
        assert_eq!((report.max_seq, report.next_seq), (4, 5));
        let rows = store.read_rows("agent-1").unwrap();
        assert_eq!(rows.len(), 2, "{rows:?}");
        assert_eq!(rows[0]["seqStart"], 1);
        assert_eq!(rows[0]["seqEnd"], 2);
        assert_eq!(rows[0]["item"]["text"], "Hello");
        assert_eq!(rows[0]["item"]["messageId"], "a1");
        assert_eq!(rows[1]["seqStart"], 3);
        assert_eq!(rows[1]["seqEnd"], 4);
        assert_eq!(rows[1]["item"]["callId"], "c1");
        assert_eq!(rows[1]["item"]["status"], "completed");
        // The duplicate-seq winner's input survived the fold.
        assert_eq!(rows[1]["item"]["input"]["cmd"], "ls");
        let appended = store
            .append(
                "agent-1",
                &[crate::TimelineEntry::with_turn(
                    serde_json::json!({"type":"user_message","text":"again","messageId":"m2","clientMessageId":"m2"}),
                    "t2",
                    "2026-12-11T10:00:04.000Z",
                )],
            )
            .unwrap();
        assert_eq!(appended.head.seq, 5);
    }

    #[cfg(unix)]
    #[test]
    fn fifo_at_jsonl_or_db_path_errors_instead_of_hanging() {
        // Migration read and DB open would each block forever
        // on a plain open of the FIFO; timeout-guard the
        // thread so a regression fails instead of wedging.
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().to_path_buf();
        let timeline_dir = home.join("timeline");
        std::fs::create_dir_all(&timeline_dir).unwrap();
        for path in [timeline_dir.join("a.jsonl"), home.join("paseo.db")] {
            let c_path = std::ffi::CString::new(path.to_string_lossy().as_bytes()).unwrap();
            assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0);
        }
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let store = SqliteStore::open_in_memory().unwrap();
            let read = migrate_jsonl_file(&timeline_dir.join("a.jsonl"), &store, "a");
            let db = SqliteStore::open(&home.join("paseo.db"));
            let _ = tx.send((read.is_err(), db.is_err()));
        });
        let (read_err, db_err) = rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("FIFO migration/db opens must error, not hang");
        assert!(read_err && db_err);
    }

    #[test]
    fn malformed_jsonl_lines_are_rejected_with_line_number() {
        let dir = tempfile::tempdir().unwrap();
        let store = SqliteStore::open_in_memory().unwrap();
        let path = dir.path().join("x.jsonl");
        std::fs::write(
            &path,
            "{\"seq\":1,\"type\":\"system\",\"text\":\"ok\"}\nnot json\n",
        )
        .unwrap();
        let err = migrate_jsonl_file(&path, &store, "x").unwrap_err();
        assert!(err.to_string().contains("line 2"), "{err}");
        // Nothing was imported and staging was dropped.
        assert!(store.head("x").unwrap().is_none());
        assert_eq!(staging_table_count(&store), 0);
        let path = dir.path().join("y.jsonl");
        std::fs::write(&path, "{\"type\":\"system\",\"text\":\"no seq\"}\n").unwrap();
        let err = migrate_jsonl_file(&path, &store, "y").unwrap_err();
        assert!(err.to_string().contains("no integer seq"), "{err}");
        assert!(store.head("y").unwrap().is_none());
        assert_eq!(staging_table_count(&store), 0);
    }

    #[test]
    fn remigration_replaces_scope() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.jsonl");
        std::fs::write(
            &path,
            "{\"seq\":1,\"timestamp\":\"2026-12-11T10:00:00.000Z\",\"type\":\"system\",\"text\":\"v1\"}\n",
        )
        .unwrap();
        let store = SqliteStore::open_in_memory().unwrap();
        migrate_jsonl_file(&path, &store, "a").unwrap();
        std::fs::write(
            &path,
            "{\"seq\":1,\"timestamp\":\"2026-12-11T10:00:00.000Z\",\"type\":\"system\",\"text\":\"v2\"}\n{\"seq\":2,\"timestamp\":\"2026-12-11T10:00:01.000Z\",\"type\":\"system\",\"text\":\"v2b\"}\n",
        )
        .unwrap();
        migrate_jsonl_file(&path, &store, "a").unwrap();
        let rows = store.read_rows("a").unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["item"]["text"], "v2");
    }
    #[test]
    fn migration_rejects_corrupt_seq() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path();
        let timeline_dir = home.join("timeline");
        std::fs::create_dir_all(&timeline_dir).unwrap();
        let store = SqliteStore::open_in_memory().unwrap();
        for (agent, seq) in [
            ("zero", "0"),
            ("negative", "-3"),
            ("max", "9223372036854775807"),
        ] {
            let path = write_jsonl(
                &timeline_dir,
                agent,
                &[&format!(
                    r#"{{"seq":{seq},"timestamp":"2026-12-11T10:00:00.000Z","type":"system","text":"x"}}"#
                )],
            );
            let err = migrate_jsonl_file(&path, &store, agent).unwrap_err();
            assert!(err.to_string().contains("corrupt seq"), "{agent}: {err}");
            assert!(store.head(agent).unwrap().is_none());
            assert_eq!(staging_table_count(&store), 0);
        }
    }

    #[test]
    fn migration_equivalence_corpus() {
        // Expected rows/head/internal state captured from the
        // pre-streaming in-RAM projection import: out-of-order
        // seqs, a duplicate seq (later line wins), assistant and
        // reasoning continuation, tool identity fold, a steered
        // assistant merge across a user row, a provider switch
        // resetting tool identity (same callId re-anchors after
        // it), and a plugin identity fold must all land
        // identically through staged streaming.
        let dir = tempfile::tempdir().unwrap();
        let path = write_jsonl(
            dir.path(),
            "agent-1",
            &[
                r#"{"seq":7,"timestamp":"2026-12-11T10:00:07.000Z","turnId":"t1","type":"tool_call","call_id":"c1","name":"shell","status":"completed"}"#,
                r#"{"seq":3,"timestamp":"2026-12-11T10:00:03.000Z","turnId":"t1","type":"assistant_message","message_id":"a1","text":"lo"}"#,
                r#"{"seq":1,"timestamp":"2026-12-11T10:00:01.000Z","turnId":"t1","type":"user_message","message_id":"m1","text":"start"}"#,
                r#"{"seq":12,"timestamp":"2026-12-11T10:00:12.000Z","turnId":"t3","type":"tool_call","call_id":"c1","name":"shell","status":"running","input":{"cmd":"pwd"}}"#,
                r#"{"seq":5,"timestamp":"2026-12-11T10:00:05.000Z","turnId":"t1","type":"reasoning","text":"think"}"#,
                r#"{"seq":9,"timestamp":"2026-12-11T10:00:09.000Z","turnId":"t2","type":"user_message","message_id":"m2","text":"steer please"}"#,
                r#"{"seq":2,"timestamp":"2026-12-11T10:00:02.000Z","turnId":"t1","type":"assistant_message","message_id":"a1","text":"Hel"}"#,
                r#"{"seq":14,"timestamp":"2026-12-11T10:00:14.000Z","turnId":"t3","type":"plugin","pluginId":"p1","id":"x","text":"v1"}"#,
                r#"{"seq":4,"timestamp":"2026-12-11T10:00:04.000Z","turnId":"t1","type":"tool_call","call_id":"c1","name":"shell","status":"running"}"#,
                r#"{"seq":11,"timestamp":"2026-12-11T10:00:11.000Z","turnId":"t3","type":"provider_switch","fromProvider":"a","toProvider":"b"}"#,
                r#"{"seq":6,"timestamp":"2026-12-11T10:00:06.000Z","turnId":"t1","type":"reasoning","text":"ing"}"#,
                r#"{"seq":13,"timestamp":"2026-12-11T10:00:13.000Z","turnId":"t3","type":"tool_call","call_id":"c1","name":"shell","status":"completed"}"#,
                r#"{"seq":8,"timestamp":"2026-12-11T10:00:08.000Z","turnId":"t2","type":"assistant_message","message_id":"a2","text":"Before "}"#,
                r#"{"seq":15,"timestamp":"2026-12-11T10:00:15.000Z","turnId":"t3","type":"plugin","pluginId":"p1","id":"x","text":"v2"}"#,
                r#"{"seq":10,"timestamp":"2026-12-11T10:00:10.000Z","turnId":"t2","type":"assistant_message","message_id":"a2","text":"after"}"#,
                // Duplicate seq 4: this later line wins, so its
                // input survives the seq-7 identity fold.
                r#"{"seq":4,"timestamp":"2026-12-11T10:00:04.500Z","turnId":"t1","type":"tool_call","call_id":"c1","name":"shell","status":"running","input":{"cmd":"ls"}}"#,
            ],
        );
        let store = SqliteStore::open_in_memory().unwrap();
        let report = migrate_jsonl_file(&path, &store, "agent-1").unwrap();
        assert_eq!(report.lines_read, 16);
        assert_eq!(report.rows_imported, 15);
        assert_eq!((report.max_seq, report.next_seq), (15, 16));
        assert_eq!(staging_table_count(&store), 0);

        let head = store.head("agent-1").unwrap().unwrap();
        assert_eq!(
            (
                head.seq,
                head.min_seq,
                head.next_seq,
                head.size,
                head.active_segment_start_seq,
                head.retirement_count
            ),
            (15, 1, 16, 9, 11, 0)
        );
        let expected = serde_json::json!([
            {"item":{"type":"user_message","message_id":"m1","text":"start","clientMessageId":"m1"},"timestamp":"2026-12-11T10:00:01.000Z","turnId":"t1","seqStart":1,"seqEnd":1,"sourceSeqRanges":[{"startSeq":1,"endSeq":1}],"collapsed":[],"seq":1},
            {"item":{"type":"assistant_message","text":"Hello","messageId":"a1"},"timestamp":"2026-12-11T10:00:03.000Z","turnId":"t1","seqStart":2,"seqEnd":3,"sourceSeqRanges":[{"startSeq":2,"endSeq":3}],"collapsed":["assistant_merge"],"seq":3},
            {"item":{"type":"tool_call","call_id":"c1","name":"shell","status":"completed","input":{"cmd":"ls"},"callId":"c1","error":null},"timestamp":"2026-12-11T10:00:07.000Z","turnId":"t1","seqStart":4,"seqEnd":7,"sourceSeqRanges":[{"startSeq":4,"endSeq":4},{"startSeq":7,"endSeq":7}],"collapsed":["tool_lifecycle"],"seq":7},
            {"item":{"type":"reasoning","text":"thinking"},"timestamp":"2026-12-11T10:00:06.000Z","turnId":"t1","seqStart":5,"seqEnd":6,"sourceSeqRanges":[{"startSeq":5,"endSeq":6}],"collapsed":["reasoning_merge"],"seq":6},
            {"item":{"type":"assistant_message","text":"Before after","messageId":"a2"},"timestamp":"2026-12-11T10:00:10.000Z","turnId":"t2","seqStart":8,"seqEnd":10,"sourceSeqRanges":[{"startSeq":8,"endSeq":8},{"startSeq":10,"endSeq":10}],"collapsed":["assistant_merge"],"seq":10},
            {"item":{"type":"user_message","message_id":"m2","text":"steer please","clientMessageId":"m2"},"timestamp":"2026-12-11T10:00:09.000Z","turnId":"t2","seqStart":9,"seqEnd":9,"sourceSeqRanges":[{"startSeq":9,"endSeq":9}],"collapsed":[],"seq":9},
            {"item":{"type":"provider_switch","fromProvider":"a","toProvider":"b"},"timestamp":"2026-12-11T10:00:11.000Z","turnId":"t3","seqStart":11,"seqEnd":11,"sourceSeqRanges":[{"startSeq":11,"endSeq":11}],"collapsed":[],"seq":11},
            {"item":{"type":"tool_call","call_id":"c1","name":"shell","status":"completed","input":{"cmd":"pwd"},"callId":"c1","error":null},"timestamp":"2026-12-11T10:00:13.000Z","turnId":"t3","seqStart":12,"seqEnd":13,"sourceSeqRanges":[{"startSeq":12,"endSeq":13}],"collapsed":["tool_lifecycle"],"seq":13},
            {"item":{"type":"plugin","pluginId":"p1","id":"x","text":"v2"},"timestamp":"2026-12-11T10:00:15.000Z","turnId":"t3","seqStart":14,"seqEnd":15,"sourceSeqRanges":[{"startSeq":14,"endSeq":15}],"collapsed":["identity"],"seq":15}
        ]);
        assert_eq!(
            serde_json::Value::Array(store.read_rows("agent-1").unwrap()),
            expected
        );

        // Span starts, live identities, and source-range
        // coverage match the projection import too: the
        // pre-switch tool call is not live, the post-switch
        // re-anchor and the plugin are.
        let conn = store.timeline_backend().connection();
        let mut stmt = conn
            .prepare(
                "SELECT seq_start, seq_end, span_start, identity, identity_live, item_type \
                 FROM timeline_rows ORDER BY seq_start",
            )
            .unwrap();
        let internal: Vec<(i64, i64, i64, Option<String>, i64, String)> = stmt
            .query_map([], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        drop(stmt);
        assert_eq!(
            internal,
            vec![
                (1, 1, 1, None, 0, "user_message".to_string()),
                (2, 3, 1, None, 0, "assistant_message".to_string()),
                (4, 7, 1, Some("c1".to_string()), 0, "tool_call".to_string()),
                (5, 6, 0, None, 0, "reasoning".to_string()),
                (8, 10, 1, None, 0, "assistant_message".to_string()),
                (9, 9, 0, None, 0, "user_message".to_string()),
                (11, 11, 1, None, 0, "provider_switch".to_string()),
                (
                    12,
                    13,
                    1,
                    Some("c1".to_string()),
                    1,
                    "tool_call".to_string()
                ),
                (14, 15, 1, Some("p1/x".to_string()), 1, "plugin".to_string()),
            ]
        );
        let mut stmt = conn
            .prepare(
                "SELECT start_seq, end_seq, row_seq_start \
                 FROM timeline_source_ranges ORDER BY start_seq",
            )
            .unwrap();
        let ranges: Vec<(i64, i64, Option<i64>)> = stmt
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        drop(stmt);
        assert_eq!(
            ranges,
            vec![
                (1, 1, Some(1)),
                (2, 3, Some(2)),
                (4, 4, Some(4)),
                (5, 6, Some(5)),
                (7, 7, Some(4)),
                (8, 8, Some(8)),
                (9, 9, Some(9)),
                (10, 10, Some(8)),
                (11, 11, Some(11)),
                (12, 13, Some(12)),
                (14, 15, Some(14)),
            ]
        );

        drop(conn);

        // The post-switch tool identity is still live for
        // appends: an update folds into the seq-12 row and
        // continues the sequence without a new row.
        let appended = store
            .append(
                "agent-1",
                &[crate::TimelineEntry::with_turn(
                    serde_json::json!({"type":"tool_call","callId":"c1","name":"shell","status":"completed"}),
                    "t3",
                    "2026-12-11T10:00:16.000Z",
                )],
            )
            .unwrap();
        assert_eq!((appended.head.seq, appended.head.size), (16, 9));
        let rows = store.read_rows("agent-1").unwrap();
        assert_eq!(rows[7]["seqStart"], 12);
        assert_eq!(rows[7]["seqEnd"], 16);
    }

    #[test]
    fn malformed_last_line_leaves_existing_scope_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let store = SqliteStore::open_in_memory().unwrap();
        let path = write_jsonl(
            dir.path(),
            "agent-1",
            &[
                r#"{"seq":1,"timestamp":"2026-12-11T10:00:00.000Z","type":"system","text":"v1"}"#,
                r#"{"seq":2,"timestamp":"2026-12-11T10:00:01.000Z","type":"system","text":"v1b"}"#,
            ],
        );
        migrate_jsonl_file(&path, &store, "agent-1").unwrap();
        let head_before = store.head("agent-1").unwrap().unwrap();
        let rows_before = store.read_rows("agent-1").unwrap();

        // Valid staged rows that would replace/extend the
        // scope, then a malformed last line: the whole file is
        // validated into staging before the scope is touched,
        // so nothing lands and staging is dropped.
        let path = write_jsonl(
            dir.path(),
            "agent-1",
            &[
                r#"{"seq":1,"timestamp":"2026-12-11T10:00:00.000Z","type":"system","text":"v2"}"#,
                r#"{"seq":3,"timestamp":"2026-12-11T10:00:02.000Z","type":"system","text":"v2c"}"#,
                "not json",
            ],
        );
        let err = migrate_jsonl_file(&path, &store, "agent-1").unwrap_err();
        assert!(err.to_string().contains("line 3"), "{err}");
        assert_eq!(store.head("agent-1").unwrap().unwrap(), head_before);
        assert_eq!(store.read_rows("agent-1").unwrap(), rows_before);
        assert_eq!(staging_table_count(&store), 0);

        // A corrupt seq on the last line is likewise atomic.
        let path = write_jsonl(
            dir.path(),
            "agent-1",
            &[
                r#"{"seq":1,"timestamp":"2026-12-11T10:00:00.000Z","type":"system","text":"v2"}"#,
                r#"{"seq":0,"timestamp":"2026-12-11T10:00:02.000Z","type":"system","text":"bad"}"#,
            ],
        );
        let err = migrate_jsonl_file(&path, &store, "agent-1").unwrap_err();
        assert!(err.to_string().contains("corrupt seq"), "{err}");
        assert_eq!(store.head("agent-1").unwrap().unwrap(), head_before);
        assert_eq!(store.read_rows("agent-1").unwrap(), rows_before);
        assert_eq!(staging_table_count(&store), 0);

        // The retry after fixing the file starts clean and
        // replaces the scope.
        let path = write_jsonl(
            dir.path(),
            "agent-1",
            &[
                r#"{"seq":1,"timestamp":"2026-12-11T10:00:00.000Z","type":"system","text":"v2"}"#,
                r#"{"seq":3,"timestamp":"2026-12-11T10:00:02.000Z","type":"system","text":"v2c"}"#,
            ],
        );
        let report = migrate_jsonl_file(&path, &store, "agent-1").unwrap();
        assert_eq!((report.rows_imported, report.next_seq), (2, 4));
        let rows = store.read_rows("agent-1").unwrap();
        assert_eq!(rows[0]["item"]["text"], "v2");
        assert_eq!(rows[1]["item"]["text"], "v2c");
        assert_eq!(staging_table_count(&store), 0);
    }

    #[test]
    fn corrupt_line_after_staging_batch_flush_leaves_scope_untouched() {
        // 9000 valid rows cross the 8192-row staging batch
        // bound, so at least one staging batch has committed
        // to the TEMP table before the corrupt final line is
        // read. The committed batches must not leak: the
        // pre-existing scope stays byte-identical, staging is
        // dropped, and the retry with the line fixed imports
        // the whole file.
        use std::io::Write as _;
        const ROWS: i64 = 9_000;
        let dir = tempfile::tempdir().unwrap();
        let store = SqliteStore::open_in_memory().unwrap();
        let path = write_jsonl(
            dir.path(),
            "agent-1",
            &[
                r#"{"seq":1,"timestamp":"2026-12-11T10:00:00.000Z","type":"system","text":"v1"}"#,
                r#"{"seq":2,"timestamp":"2026-12-11T10:00:01.000Z","type":"system","text":"v1b"}"#,
            ],
        );
        migrate_jsonl_file(&path, &store, "agent-1").unwrap();
        let head_before = store.head("agent-1").unwrap().unwrap();
        let rows_before = store.read_rows("agent-1").unwrap();

        let write_rows = |path: &Path, tail: &str| {
            let mut writer = std::io::BufWriter::new(std::fs::File::create(path).unwrap());
            for seq in 1..=ROWS {
                writeln!(
                    writer,
                    r#"{{"seq":{seq},"timestamp":"2026-12-11T10:00:00.000Z","type":"system","text":"row {seq}"}}"#
                )
                .unwrap();
            }
            writeln!(writer, "{tail}").unwrap();
            writer.flush().unwrap();
        };
        write_rows(&path, "not json");
        let err = migrate_jsonl_file(&path, &store, "agent-1").unwrap_err();
        assert!(
            err.to_string().contains(&format!("line {}", ROWS + 1)),
            "{err}"
        );
        assert_eq!(store.head("agent-1").unwrap().unwrap(), head_before);
        assert_eq!(store.read_rows("agent-1").unwrap(), rows_before);
        assert_eq!(staging_table_count(&store), 0);

        write_rows(
            &path,
            &format!(
                r#"{{"seq":{},"timestamp":"2026-12-11T10:00:00.000Z","type":"system","text":"last"}}"#,
                ROWS + 1
            ),
        );
        let report = migrate_jsonl_file(&path, &store, "agent-1").unwrap();
        assert_eq!(report.lines_read, (ROWS + 1) as usize);
        assert_eq!(report.rows_imported, (ROWS + 1) as usize);
        assert_eq!((report.max_seq, report.next_seq), (ROWS + 1, ROWS + 2));
        assert_eq!(staging_table_count(&store), 0);
        let head = store.head("agent-1").unwrap().unwrap();
        assert_eq!((head.seq, head.size), (ROWS + 1, ROWS + 1));
        let page = store
            .fetch(
                "agent-1",
                serde_json::json!({"direction": "tail", "limit": 1}),
            )
            .unwrap();
        let rows = page["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["seqStart"], ROWS + 1);
        assert_eq!(rows[0]["item"]["text"], "last");
    }

    #[test]
    fn migration_duplicate_heavy_collapses_to_unique_seqs() {
        // 200k lines over 10 unique seqs (~150 bytes per line,
        // so the 16MiB staging byte bound also flushes
        // mid-stream): staging collapses duplicates by seq,
        // the later line wins, and only the 10 unique rows
        // import.
        use std::io::Write as _;
        const LINES: i64 = 200_000;
        const UNIQUE: i64 = 10;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("agent-1.jsonl");
        {
            let mut writer = std::io::BufWriter::new(std::fs::File::create(&path).unwrap());
            let pad = "x".repeat(64);
            for i in 0..LINES {
                let seq = i % UNIQUE + 1;
                writeln!(
                    writer,
                    r#"{{"seq":{seq},"timestamp":"2026-12-11T10:00:00.000Z","type":"system","text":"v{i}-{pad}"}}"#
                )
                .unwrap();
            }
            writer.flush().unwrap();
        }
        let store = SqliteStore::open_in_memory().unwrap();
        let report = migrate_jsonl_file(&path, &store, "agent-1").unwrap();
        assert_eq!(report.lines_read, LINES as usize);
        assert_eq!(report.rows_imported, UNIQUE as usize);
        assert_eq!((report.max_seq, report.next_seq), (UNIQUE, UNIQUE + 1));
        assert_eq!(staging_table_count(&store), 0);
        let head = store.head("agent-1").unwrap().unwrap();
        assert_eq!((head.seq, head.size), (UNIQUE, UNIQUE));
        let rows = store.read_rows("agent-1").unwrap();
        assert_eq!(rows.len(), UNIQUE as usize);
        // Later duplicate wins: seq s was last written by
        // line index 199990 + (s - 1).
        for (index, row) in rows.iter().enumerate() {
            let seq = index as i64 + 1;
            assert_eq!(row["seqStart"], seq);
            let text = row["item"]["text"].as_str().unwrap();
            assert!(
                text.starts_with(&format!("v{}-", 199_990 + seq - 1)),
                "seq {seq} text {text:?}"
            );
        }
    }

    #[test]
    fn migration_line_cap_boundary() {
        // The cap counts raw line bytes as read, terminator
        // included: a line of exactly MAX_JSONL_LINE_BYTES
        // imports; one byte more fails cleanly with the
        // pre-existing scope untouched and staging dropped.
        use std::io::Write as _;
        let dir = tempfile::tempdir().unwrap();
        let store = SqliteStore::open_in_memory().unwrap();
        let path = write_jsonl(
            dir.path(),
            "agent-1",
            &[
                r#"{"seq":1,"timestamp":"2026-12-11T10:00:00.000Z","type":"system","text":"before"}"#,
            ],
        );
        migrate_jsonl_file(&path, &store, "agent-1").unwrap();

        let prefix = r#"{"seq":1,"timestamp":"2026-12-11T10:00:00.000Z","type":"assistant_message","message_id":"a1","text":""#;
        let suffix = "\"}";
        let write_capped = |path: &Path, total_line_bytes: usize| -> usize {
            // total includes the trailing newline.
            let pad_len = total_line_bytes - 1 - prefix.len() - suffix.len();
            let mut writer = std::io::BufWriter::new(std::fs::File::create(path).unwrap());
            writer.write_all(prefix.as_bytes()).unwrap();
            let chunk = [b'a'; 1024 * 1024];
            let mut remaining = pad_len;
            while remaining > 0 {
                let n = remaining.min(chunk.len());
                writer.write_all(&chunk[..n]).unwrap();
                remaining -= n;
            }
            writer.write_all(suffix.as_bytes()).unwrap();
            writer.write_all(b"\n").unwrap();
            writer.flush().unwrap();
            pad_len
        };

        let pad_len = write_capped(&path, MAX_JSONL_LINE_BYTES);
        let report = migrate_jsonl_file(&path, &store, "agent-1").unwrap();
        assert_eq!(report.rows_imported, 1);
        let head_at_cap = store.head("agent-1").unwrap().unwrap();
        assert_eq!((head_at_cap.seq, head_at_cap.size), (1, 1));
        // The full text landed (stored as a JSON string, so
        // its length is the pad plus the two quotes).
        let text_len: i64 = store
            .timeline_backend()
            .connection()
            .query_row("SELECT LENGTH(text_json) FROM timeline_text", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(text_len, (pad_len + 2) as i64);
        assert_eq!(staging_table_count(&store), 0);

        write_capped(&path, MAX_JSONL_LINE_BYTES + 1);
        let err = migrate_jsonl_file(&path, &store, "agent-1").unwrap_err();
        assert!(err.to_string().contains("line cap"), "{err}");
        assert_eq!(store.head("agent-1").unwrap().unwrap(), head_at_cap);
        assert_eq!(staging_table_count(&store), 0);
        let text_len_after: i64 = store
            .timeline_backend()
            .connection()
            .query_row("SELECT LENGTH(text_json) FROM timeline_text", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(text_len_after, text_len);
    }

    #[test]
    fn migration_empty_file_replaces_scope_with_empty() {
        let dir = tempfile::tempdir().unwrap();
        let store = SqliteStore::open_in_memory().unwrap();
        let path = write_jsonl(
            dir.path(),
            "agent-1",
            &[r#"{"seq":5,"timestamp":"2026-12-11T10:00:00.000Z","type":"system","text":"v1"}"#],
        );
        migrate_jsonl_file(&path, &store, "agent-1").unwrap();
        std::fs::write(&path, "\n\n").unwrap();
        let report = migrate_jsonl_file(&path, &store, "agent-1").unwrap();
        assert_eq!(
            (
                report.lines_read,
                report.rows_imported,
                report.max_seq,
                report.next_seq
            ),
            (0, 0, 0, 1)
        );
        let head = store.head("agent-1").unwrap().unwrap();
        assert_eq!(
            (
                head.seq,
                head.min_seq,
                head.next_seq,
                head.size,
                head.active_segment_start_seq
            ),
            (0, 0, 1, 0, 0)
        );
        assert!(store.read_rows("agent-1").unwrap().is_empty());
        assert_eq!(staging_table_count(&store), 0);
    }

    #[test]
    fn migration_streams_large_timeline() {
        // 200k rows written in descending seq order: staging
        // (not RAM) holds them, the fold cursor replays them
        // ascending, and neither the report nor the head needs
        // the rows materialized.
        use std::io::Write as _;
        const ROWS: i64 = 200_000;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("agent-1.jsonl");
        {
            let mut writer = std::io::BufWriter::new(std::fs::File::create(&path).unwrap());
            for seq in (1..=ROWS).rev() {
                writeln!(
                    writer,
                    r#"{{"seq":{seq},"timestamp":"2026-12-11T10:00:00.000Z","turnId":"t1","type":"user_message","message_id":"m{seq}","text":"row {seq}"}}"#
                )
                .unwrap();
            }
            writer.flush().unwrap();
        }
        let store = SqliteStore::open_in_memory().unwrap();
        let report = migrate_jsonl_file(&path, &store, "agent-1").unwrap();
        assert_eq!(report.lines_read, ROWS as usize);
        assert_eq!(report.rows_imported, ROWS as usize);
        assert_eq!((report.max_seq, report.next_seq), (ROWS, ROWS + 1));
        assert_eq!(staging_table_count(&store), 0);

        let head = store.head("agent-1").unwrap().unwrap();
        assert_eq!(
            (head.seq, head.min_seq, head.next_seq, head.size),
            (ROWS, 1, ROWS + 1, ROWS)
        );
        let conn = store.timeline_backend().connection();
        let (row_count, range_count): (i64, i64) = conn
            .query_row(
                "SELECT (SELECT COUNT(*) FROM timeline_rows), \
                        (SELECT COUNT(*) FROM timeline_source_ranges)",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!((row_count, range_count), (ROWS, ROWS));
        drop(conn);

        // Tail and cursor-after pages read the folded result
        // without materializing the history in the test.
        let page = store
            .fetch(
                "agent-1",
                serde_json::json!({"direction": "tail", "limit": 1}),
            )
            .unwrap();
        let rows = page["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["seqStart"], ROWS);
        assert_eq!(rows[0]["item"]["text"], format!("row {ROWS}"));
        let page = store
            .fetch(
                "agent-1",
                serde_json::json!({
                    "direction": "after",
                    "cursor": {"epoch": head.epoch, "seq": ROWS - 2}
                }),
            )
            .unwrap();
        let rows = page["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["seqStart"], ROWS - 1);
        assert_eq!(rows[1]["seqStart"], ROWS);
        assert_eq!(page["endSeq"], ROWS);
    }
}
