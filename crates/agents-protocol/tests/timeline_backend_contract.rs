#![allow(deprecated)] // contract vectors cover the deprecated latent helper

use agents_protocol::timeline_backend::{
    SqliteTimelineBackend, TimelineEntry, TimelineScope, TimelineSeed,
};
use serde_json::json;

fn scope() -> TimelineScope {
    TimelineScope::root("agent")
}

fn entry(item: serde_json::Value, turn: &str, _seq_label: &str) -> TimelineEntry {
    TimelineEntry::with_turn(item, turn, "2026-11-25T10:00:00.000Z")
}

#[test]
fn create_append_reads_rows_and_last_message() {
    let b = SqliteTimelineBackend::open_in_memory().expect("open");
    b.create(
        &scope(),
        TimelineSeed {
            epoch: Some("e".into()),
            ..Default::default()
        },
    )
    .unwrap();
    b.append(&scope(), &[
        entry(json!({"type":"user_message","text":"first","messageId":"m1","clientMessageId":"c1"}), "t1", "1"),
        entry(json!({"type":"assistant_message","text":"Hel"}), "t1", "2"),
        entry(json!({"type":"assistant_message","text":"lo"}), "t1", "3"),
        entry(json!({"type":"tool_call","callId":"call","name":"shell","status":"running","error":null,"detail":{"type":"plain_text","label":"call"}}), "t1", "4"),
    ]).unwrap();

    let rows = b.read_rows(&scope()).unwrap();
    assert_eq!(rows.len(), 3, "assistant chunks should fold");
    assert_eq!(rows[1]["item"]["text"], "Hello");
    assert_eq!(rows[2]["item"]["type"], "tool_call");
    assert_eq!(
        b.last_assistant_message(&scope()).unwrap().as_deref(),
        Some("Hello")
    );
    assert_eq!(b.last_item(&scope()).unwrap().unwrap()["type"], "tool_call");
}

#[test]
fn streamed_text_survives_nul_and_multi_chunk_append() {
    let path = std::env::temp_dir().join(format!(
        "paseo-tl-nul-{}-{:?}.db",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_file(&path);
    {
        let b = SqliteTimelineBackend::open(&path).unwrap();
        b.create(
            &scope(),
            TimelineSeed {
                epoch: Some("e".into()),
                ..Default::default()
            },
        )
        .unwrap();
        // Mirrors TS streamed-chunk contract (NUL survives JSON TEXT roundtrip;
        // chunks append without rewriting earlier text). The TS test also splits a
        // UTF-16 surrogate pair across chunks; Rust strings cannot represent lone
        // surrogates, so we cover the representable contract here and leave the
        // JS-only surrogate-pair case to the TS↔Rust fixture/cross-read path.
        let chunks = ["before\u{0}after ", "😀 end"];
        for text in chunks {
            b.append(
                &scope(),
                &[entry(
                    json!({"type":"assistant_message","text":text}),
                    "t1",
                    "n",
                )],
            )
            .unwrap();
        }
    }
    let b = SqliteTimelineBackend::open(&path).unwrap();
    let rows = b.read_rows(&scope()).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["item"]["text"], "before\u{0}after 😀 end");
    let _ = std::fs::remove_file(&path);
}

#[test]
fn retire_marks_rows_and_children_and_blocks_late_tool_update() {
    let b = SqliteTimelineBackend::open_in_memory().unwrap();
    b.create(
        &scope(),
        TimelineSeed {
            epoch: Some("e".into()),
            ..Default::default()
        },
    )
    .unwrap();
    b.append(&scope(), &[
        entry(json!({"type":"user_message","text":"one","messageId":"m1"}), "t1", "1"),
        entry(json!({"type":"tool_call","callId":"spawn","name":"shell","status":"running","error":null,"detail":{"type":"plain_text","label":"spawn"}}), "t1", "2"),
    ]).unwrap();
    b.set_child(&TimelineScope::child("agent", "child"), json!({"id":"child","parentAgentId":"agent","parentSubagentId":null,"provider":"claude","title":null,"description":null,"status":"running","createdAt":"2026-11-25T10:00:00.000Z","updatedAt":"2026-11-25T10:00:00.000Z","toolCallId":"spawn","cwd":null,"subtitle":null})).unwrap();
    let retired = b.retire(&scope(), 1, &["child".to_string()]).unwrap();
    assert_eq!(retired.retired_rows.len(), 2);
    assert_eq!(retired.retired_child_ids, vec!["child".to_string()]);
    let child = b
        .child(&TimelineScope::child("agent", "child"))
        .unwrap()
        .unwrap();
    assert!(child.retired);
    assert!(b.is_retired(&scope(), &entry(json!({"type":"tool_call","callId":"spawn","name":"shell","status":"completed","error":null,"detail":{"type":"plain_text","label":"spawn"}}), "t1", "x")).unwrap());
    assert!(b.read_rows(&scope()).unwrap().is_empty());
}

#[test]
fn fetch_reports_reset_on_stale_cursor_and_gap() {
    let b = SqliteTimelineBackend::open_in_memory().unwrap();
    b.create(
        &scope(),
        TimelineSeed {
            epoch: Some("e".into()),
            ..Default::default()
        },
    )
    .unwrap();
    for i in 0..5 {
        b.append(
            &scope(),
            &[entry(
                json!({"type":"user_message","text":format!("m{i}"),"messageId":format!("m{i}")}),
                &format!("t{i}"),
                "x",
            )],
        )
        .unwrap();
    }
    let tail = b
        .fetch(&scope(), json!({"direction":"tail","limit":2}))
        .unwrap();
    assert_eq!(tail["rows"].as_array().unwrap().len(), 2);
    assert_eq!(tail["hasOlder"], true);
    let stale = b
        .fetch(
            &scope(),
            json!({"direction":"after","cursor":{"epoch":"other","seq":1}}),
        )
        .unwrap();
    assert_eq!(stale["reset"], true);
    assert_eq!(stale["staleCursor"], true);
    let gap = b
        .fetch(
            &scope(),
            json!({"direction":"after","cursor":{"epoch":"e","seq":999}}),
        )
        .unwrap();
    assert_eq!(gap["reset"], true);
    assert_eq!(gap["gap"], true);
}

/// Cross-read proof (opt-in): reads a TS-written timeline DB and asserts the
/// same rows/head/children the TS backend observed. The TS fixture is created
/// by a small Node script over the built server dist (see migration notes).
#[test]
#[ignore = "requires PASEO_TIMELINE_CROSSREAD_DB pointing at a TS-written fixture db"]
fn cross_read_ts_written_database() {
    let path = std::env::var("PASEO_TIMELINE_CROSSREAD_DB").expect("PASEO_TIMELINE_CROSSREAD_DB");
    let b = SqliteTimelineBackend::open(std::path::Path::new(&path)).expect("open fixture");
    let scope = TimelineScope::root("agent-fixture");
    let head = b.head(&scope).unwrap().unwrap();
    assert_eq!(head.epoch, "e");
    assert_eq!(head.seq, 4);
    assert_eq!(head.size, 3);
    let rows = b.read_rows(&scope).unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0]["item"]["text"], "first");
    assert_eq!(rows[0]["providerMessageId"], "p1");
    assert_eq!(rows[1]["item"]["text"], "Hello");
    assert_eq!(rows[1]["collapsed"][0], "assistant_merge");
    assert_eq!(rows[2]["item"]["type"], "tool_call");
    assert_eq!(
        b.last_assistant_message(&scope).unwrap().as_deref(),
        Some("Hello")
    );
    let children = b.children("agent-fixture").unwrap();
    assert_eq!(children.len(), 1);
    assert_eq!(children[0].subagent_id, "child");
    assert!(!children[0].retired);
}

#[test]
fn durability_reopen_keeps_head_rows_and_children() {
    let path = std::env::temp_dir().join(format!(
        "paseo-tl-nul-{}-{:?}.db",
        std::process::id(),
        std::thread::current().id()
    ));
    let head_before;
    let rows_before;
    {
        let b = SqliteTimelineBackend::open(&path).unwrap();
        b.create(
            &scope(),
            TimelineSeed {
                epoch: Some("e".into()),
                ..Default::default()
            },
        )
        .unwrap();
        b.append(&scope(), &[
            entry(json!({"type":"user_message","text":"first","messageId":"m1","clientMessageId":"c1"}), "t1", "1"),
            entry(json!({"type":"assistant_message","text":"Hello"}), "t1", "2"),
        ]).unwrap();
        b.set_child(
            &TimelineScope::child("agent", "child"),
            json!({"id":"child"}),
        )
        .unwrap();
        head_before = b.head(&scope()).unwrap().unwrap();
        rows_before = b.read_rows(&scope()).unwrap();
    }
    let b = SqliteTimelineBackend::open(&path).unwrap();
    let head_after = b.head(&scope()).unwrap().unwrap();
    assert_eq!(head_after.seq, head_before.seq);
    assert_eq!(head_after.epoch, "e");
    assert_eq!(b.read_rows(&scope()).unwrap(), rows_before);
    let child = b
        .child(&TimelineScope::child("agent", "child"))
        .unwrap()
        .unwrap();
    assert_eq!(child.subagent_id, "child");
}
