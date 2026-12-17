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
//! * migration **replaces** the SQLite scope (`create` deletes an existing
//!   scope first), so re-running it re-imports the JSONL file as-is;
//! * the kernel projection re-folds assistant continuations and tool-call
//!   updates while seeding, so folded JSONL rows stay folded.

use crate::error::StoreError;
use crate::timeline::TimelineStore as _;
use crate::{SqliteStore, TimelineSeed};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::io::{BufRead, Read};
use std::path::{Path, PathBuf};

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

/// Read a JSONL timeline file into kernel source rows: blank lines skipped,
/// malformed lines rejected with their line number, later lines with the
/// same `seq` winning, rows sorted by ascending `seq`. Returns the rows
/// plus the number of non-blank lines read (before same-`seq` folding).
pub fn read_jsonl_rows(path: &Path) -> Result<(Vec<Value>, usize), StoreError> {
    // Stream line by line into a seq-keyed map: timelines are
    // legitimately large, so neither whole-file RAM nor O(n^2)
    // same-seq scans. The map is the index and the sorted
    // output in one — no separate hash index beside a row vec,
    // and a later line with the same seq replaces the earlier
    // row in place.
    // Regular-file open: a FIFO at the timeline path errors
    // fast instead of hanging startup migration forever.
    let file = agents_fs::regular_file::open_regular_file(path)?;
    let mut reader = std::io::BufReader::new(file);
    let mut by_seq: BTreeMap<i64, Value> = BTreeMap::new();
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
                path.display(),
                MAX_JSONL_LINE_BYTES
            )));
        }
        index += 1;
        if line.trim().is_empty() {
            continue;
        }
        lines_read += 1;
        let item: Value = serde_json::from_str(&line).map_err(|e| {
            StoreError::Message(format!(
                "invalid JSON on line {} of {}: {e}",
                index,
                path.display()
            ))
        })?;
        let Some(row) = jsonl_item_to_kernel_row(item) else {
            return Err(StoreError::Message(format!(
                "line {} of {} has no integer seq",
                index,
                path.display()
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
                path.display()
            )));
        }
        by_seq.insert(seq, row);
    }
    Ok((by_seq.into_values().collect(), lines_read))
}

/// Migrate one JSONL file into the store, replacing the agent's SQLite
/// timeline scope with the file's rows, sequence preserved.
pub fn migrate_jsonl_file(
    path: &Path,
    store: &SqliteStore,
    agent_id: &str,
) -> Result<MigrationReport, StoreError> {
    let (rows, lines_read) = read_jsonl_rows(path)?;
    let rows_imported = rows.len();
    // `read_jsonl_rows` returns rows ascending by seq, so the
    // max is the tail — no full scan to find it.
    let max_seq = rows
        .last()
        .and_then(|r| r.get("seq").and_then(Value::as_i64))
        .unwrap_or(0);
    let next_seq = max_seq.checked_add(1).ok_or_else(|| {
        StoreError::Message(format!(
            "timeline seq {max_seq} in {} has no successor",
            path.display()
        ))
    })?;
    store.create_timeline(
        agent_id,
        TimelineSeed {
            rows,
            next_seq: Some(next_seq),
            epoch: None,
            timestamp: None,
            ..Default::default()
        },
    )?;
    Ok(MigrationReport {
        agent_id: agent_id.to_string(),
        source_path: path.to_path_buf(),
        lines_read,
        rows_imported,
        max_seq,
        next_seq,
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
                path.display()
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
        // Equivalence pin for the by-value/BTreeMap read path:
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
            let read = read_jsonl_rows(&timeline_dir.join("a.jsonl"));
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
        let path = dir.path().join("x.jsonl");
        std::fs::write(
            &path,
            "{\"seq\":1,\"type\":\"system\",\"text\":\"ok\"}\nnot json\n",
        )
        .unwrap();
        let err = read_jsonl_rows(&path).unwrap_err();
        assert!(err.to_string().contains("line 2"), "{err}");
        let path = dir.path().join("y.jsonl");
        std::fs::write(&path, "{\"type\":\"system\",\"text\":\"no seq\"}\n").unwrap();
        let err = read_jsonl_rows(&path).unwrap_err();
        assert!(err.to_string().contains("no integer seq"), "{err}");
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
            let err = read_jsonl_rows(&path).unwrap_err();
            assert!(err.to_string().contains("corrupt seq"), "{agent}: {err}");
        }
    }
}
