use paseo_core_protocol::timeline_projection::{
    coalesce_timeline_retirements, continues_projected_turn, fold_timeline_row,
    project_timeline_rows, select_items_by_projected_limit, select_projected_entries_after,
    select_timeline_window_by_projected_limit,
};
use serde_json::json;

// Vectors mirror packages/server/src/server/agent/timeline-projection.test.ts
// (projectTimelineRows + selectTimelineWindowByProjectedLimit describes) and
// the selectProjectedEntriesAfter scenarios in its selectProjectedTimelinePage
// describe (lifted to the pure selector they funnel through).

fn tool_call(
    seq: i64,
    call_id: &str,
    status: &str,
    output: serde_json::Value,
) -> serde_json::Value {
    json!({
        "seq": seq,
        "timestamp": format!("t{seq}"),
        "item": {
            "type": "tool_call",
            "callId": call_id,
            "name": "shell",
            "status": status,
            "error": null,
            "detail": {"type": "unknown", "input": {"cmd": "pwd"}, "output": output},
        },
    })
}

#[test]
fn merges_adjacent_assistant_chunks_in_projected_mode() {
    // timeline-projection.test.ts: "merges adjacent assistant chunks in projected mode"
    let rows = vec![
        json!({"seq": 1, "timestamp": "2026-02-13T00:00:00.000Z", "item": {"type": "assistant_message", "text": "Hel"}}),
        json!({"seq": 2, "timestamp": "2026-02-13T00:00:00.100Z", "item": {"type": "assistant_message", "text": "lo"}}),
        json!({"seq": 3, "timestamp": "2026-02-13T00:00:00.200Z", "item": {"type": "user_message", "text": "next"}}),
    ];
    let projected = project_timeline_rows(&rows, "projected");
    assert_eq!(projected.len(), 2);
    assert_eq!(
        projected[0]["item"],
        json!({"type": "assistant_message", "text": "Hello"})
    );
    assert_eq!(projected[0]["seqStart"], json!(1));
    assert_eq!(projected[0]["seqEnd"], json!(2));
    assert_eq!(
        projected[0]["sourceSeqRanges"],
        json!([{"startSeq": 1, "endSeq": 2}])
    );
    assert_eq!(projected[0]["collapsed"], json!(["assistant_merge"]));
    assert_eq!(projected[0]["timestamp"], json!("2026-02-13T00:00:00.100Z"));
}

#[test]
fn merges_adjacent_assistant_chunks_with_same_message_id() {
    // timeline-projection.test.ts: "merges adjacent assistant chunks with the
    // same message id in projected mode"
    let rows = vec![
        json!({"seq": 1, "timestamp": "t1", "item": {"type": "assistant_message", "text": "Hel", "messageId": "msg-1"}}),
        json!({"seq": 2, "timestamp": "t2", "item": {"type": "assistant_message", "text": "lo", "messageId": "msg-1"}}),
    ];
    let projected = project_timeline_rows(&rows, "projected");
    assert_eq!(projected.len(), 1);
    assert_eq!(
        projected[0]["item"],
        json!({"type": "assistant_message", "text": "Hello", "messageId": "msg-1"})
    );
}

#[test]
fn keeps_message_whole_when_steering_user_message_lands_mid_stream() {
    // timeline-projection.test.ts: "keeps one assistant message whole when a
    // steering user message lands mid-stream" — the later chunk continues the
    // message before the user row; coverage keeps the gap at seq 2.
    let rows = vec![
        json!({"seq": 1, "timestamp": "t1", "item": {"type": "assistant_message", "text": "with the uncommit", "messageId": "msg-1"}}),
        json!({"seq": 2, "timestamp": "t2", "item": {"type": "user_message", "text": "keep going"}}),
        json!({"seq": 3, "timestamp": "t3", "item": {"type": "assistant_message", "text": "ted changes.", "messageId": "msg-1"}}),
    ];
    let projected = project_timeline_rows(&rows, "projected");
    assert_eq!(projected.len(), 2);
    assert_eq!(
        projected[0]["item"],
        json!({"type": "assistant_message", "text": "with the uncommitted changes.", "messageId": "msg-1"})
    );
    assert_eq!(
        projected[0]["sourceSeqRanges"],
        json!([{"startSeq": 1, "endSeq": 1}, {"startSeq": 3, "endSeq": 3}])
    );
    assert_eq!(
        projected[1]["item"],
        json!({"type": "user_message", "text": "keep going"})
    );
}

#[test]
fn keeps_text_after_tool_call_below_it_when_both_share_message_id() {
    // timeline-projection.test.ts: "keeps text written after a tool call below
    // it when both share a message id" — a tool call in between blocks the
    // continuation, so both chunks stay separate rows.
    let rows = vec![
        json!({"seq": 1, "timestamp": "t1", "item": {"type": "assistant_message", "text": "Let me check.", "messageId": "msg-1"}}),
        tool_call(2, "c1", "completed", serde_json::Value::Null),
        json!({"seq": 3, "timestamp": "t3", "item": {"type": "assistant_message", "text": "Found it.", "messageId": "msg-1"}}),
    ];
    let projected = project_timeline_rows(&rows, "projected");
    let types: Vec<&str> = projected
        .iter()
        .map(|entry| entry["item"]["type"].as_str().unwrap_or_default())
        .collect();
    assert_eq!(
        types,
        ["assistant_message", "tool_call", "assistant_message"]
    );
}

#[test]
fn keeps_adjacent_assistant_chunks_with_different_message_ids_separate() {
    // timeline-projection.test.ts: "keeps adjacent assistant chunks with
    // different message ids separate in projected mode"
    let rows = vec![
        json!({"seq": 1, "timestamp": "t1", "item": {"type": "assistant_message", "text": "First answer.", "messageId": "msg-1"}}),
        json!({"seq": 2, "timestamp": "t2", "item": {"type": "assistant_message", "text": "Second answer.", "messageId": "msg-2"}}),
    ];
    let projected = project_timeline_rows(&rows, "projected");
    assert_eq!(projected.len(), 2);
    assert_eq!(projected[0]["item"]["text"], json!("First answer."));
    assert_eq!(projected[1]["item"]["text"], json!("Second answer."));
}

#[test]
fn does_not_continue_across_user_row_without_message_id() {
    // assistantContinuationIndex: skipping user rows requires the chunk to
    // carry a messageId; without one the earlier message is left alone.
    let rows = vec![
        json!({"seq": 1, "timestamp": "t1", "item": {"type": "assistant_message", "text": "A"}}),
        json!({"seq": 2, "timestamp": "t2", "item": {"type": "user_message", "text": "steer"}}),
        json!({"seq": 3, "timestamp": "t3", "item": {"type": "assistant_message", "text": "B"}}),
    ];
    let projected = project_timeline_rows(&rows, "projected");
    assert_eq!(projected.len(), 3);
    assert_eq!(projected[2]["item"]["text"], json!("B"));
}

#[test]
fn does_not_continue_when_skipped_user_rows_do_not_cover_the_gap() {
    // coveredThrough + 1 must equal the chunk's seqStart: a chunk whose seq
    // skips past the covered user row does not continue the earlier message.
    let rows = vec![
        json!({"seq": 1, "timestamp": "t1", "item": {"type": "assistant_message", "text": "A", "messageId": "m1"}}),
        json!({"seq": 2, "timestamp": "t2", "item": {"type": "user_message", "text": "steer"}}),
        json!({"seq": 4, "timestamp": "t4", "item": {"type": "assistant_message", "text": "B", "messageId": "m1"}}),
    ];
    let projected = project_timeline_rows(&rows, "projected");
    assert_eq!(projected.len(), 3);
}

#[test]
fn merges_adjacent_reasoning_chunks_in_projected_mode() {
    // timeline-projection.test.ts: "merges adjacent reasoning chunks in projected mode"
    let rows = vec![
        json!({"seq": 1, "timestamp": "t1", "item": {"type": "reasoning", "text": "Step "}}),
        json!({"seq": 2, "timestamp": "t2", "item": {"type": "reasoning", "text": "by step"}}),
        json!({"seq": 3, "timestamp": "t3", "item": {"type": "assistant_message", "text": "done"}}),
    ];
    let projected = project_timeline_rows(&rows, "projected");
    assert_eq!(projected.len(), 2);
    assert_eq!(
        projected[0]["item"],
        json!({"type": "reasoning", "text": "Step by step"})
    );
    assert_eq!(projected[0]["collapsed"], json!(["reasoning_merge"]));
    assert_eq!(projected[0]["seqEnd"], json!(2));
}

#[test]
fn does_not_merge_reasoning_across_turn_change_or_seq_gap() {
    // mergeReasoningChunks requires same turnId and seqEnd + 1 === seqStart.
    let rows_turn = vec![
        json!({"seq": 1, "timestamp": "t1", "turnId": "a", "item": {"type": "reasoning", "text": "one "}}),
        json!({"seq": 2, "timestamp": "t2", "turnId": "b", "item": {"type": "reasoning", "text": "two"}}),
    ];
    assert_eq!(project_timeline_rows(&rows_turn, "projected").len(), 2);

    let rows_gap = vec![
        json!({"seq": 1, "timestamp": "t1", "item": {"type": "reasoning", "text": "one "}}),
        json!({"seq": 3, "timestamp": "t3", "item": {"type": "reasoning", "text": "two"}}),
    ];
    assert_eq!(project_timeline_rows(&rows_gap, "projected").len(), 2);
}

#[test]
fn collapses_tool_lifecycle_by_call_id_and_reports_exact_ranges() {
    // timeline-projection.test.ts: "collapses tool lifecycle by callId and
    // reports exact source seq ranges" — the completed update lands on the
    // running entry at its display anchor, keeping earlier metadata.
    let mut running = tool_call(1, "call_1", "running", serde_json::Value::Null);
    running["item"]["metadata"] = json!({"intent": "Inspect files"});
    let rows = vec![
        running,
        json!({"seq": 2, "timestamp": "t2", "item": {"type": "assistant_message", "text": "working"}}),
        tool_call(3, "call_1", "completed", json!({"stdout": "/tmp"})),
    ];
    let projected = project_timeline_rows(&rows, "projected");
    assert_eq!(projected.len(), 2);
    let tool = &projected[0];
    assert_eq!(tool["item"]["status"], json!("completed"));
    assert_eq!(tool["item"]["metadata"], json!({"intent": "Inspect files"}));
    assert_eq!(tool["seqStart"], json!(1));
    assert_eq!(tool["seqEnd"], json!(3));
    assert_eq!(
        tool["sourceSeqRanges"],
        json!([{"startSeq": 1, "endSeq": 1}, {"startSeq": 3, "endSeq": 3}])
    );
    assert_eq!(tool["collapsed"], json!(["tool_lifecycle"]));
}

#[test]
fn does_not_collapse_tool_lifecycle_across_turns() {
    // mergeIdentityEntries (tool_call): same callId but different turnId
    // refuses the merge; the scan re-anchors the identity at the later row.
    let rows = vec![
        {
            let mut row = tool_call(1, "call_1", "running", serde_json::Value::Null);
            row["turnId"] = json!("turn-1");
            row
        },
        {
            let mut row = tool_call(2, "call_1", "completed", serde_json::Value::Null);
            row["turnId"] = json!("turn-2");
            row
        },
    ];
    let projected = project_timeline_rows(&rows, "projected");
    assert_eq!(projected.len(), 2);
    assert_eq!(projected[0]["item"]["status"], json!("running"));
    assert_eq!(projected[1]["item"]["status"], json!("completed"));
}

#[test]
fn replaces_plugin_rows_with_same_identity_across_turns() {
    // timeline-projection.test.ts: "replaces plugin rows with the same
    // identity across turns" — the later row wins wholesale except seqStart;
    // coverage spans both seqs.
    let rows = vec![
        json!({"seq": 1, "timestamp": "t1", "turnId": "turn-1", "item": {"type": "plugin", "id": "review-1", "pluginId": "review", "kind": "review", "version": 1, "data": {"status": "running"}}}),
        json!({"seq": 2, "timestamp": "t2", "turnId": "turn-2", "item": {"type": "plugin", "id": "review-1", "pluginId": "review", "kind": "review", "version": 1, "data": {"status": "complete"}}}),
    ];
    let projected = project_timeline_rows(&rows, "projected");
    assert_eq!(projected.len(), 1);
    assert_eq!(projected[0]["item"], rows[1]["item"]);
    assert_eq!(projected[0]["turnId"], json!("turn-2"));
    assert_eq!(projected[0]["seqStart"], json!(1));
    assert_eq!(
        projected[0]["sourceSeqRanges"],
        json!([{"startSeq": 1, "endSeq": 2}])
    );
    assert_eq!(projected[0]["collapsed"], json!(["identity"]));
}

#[test]
fn canonical_mode_returns_canonical_entries_unchanged() {
    // timeline-projection.test.ts: "returns canonical rows unchanged in
    // canonical mode" — no merging, but canonical metadata is still attached.
    let rows = vec![
        json!({"seq": 10, "timestamp": "t10", "item": {"type": "assistant_message", "text": "A"}}),
        json!({"seq": 11, "timestamp": "t11", "item": {"type": "assistant_message", "text": "B"}}),
    ];
    let projected = project_timeline_rows(&rows, "canonical");
    assert_eq!(projected.len(), 2);
    assert_eq!(projected[0]["item"], rows[0]["item"]);
    assert_eq!(projected[0]["collapsed"], json!([]));
    assert_eq!(projected[0]["seqStart"], json!(10));
    assert_eq!(
        projected[0]["sourceSeqRanges"],
        json!([{"startSeq": 10, "endSeq": 10}])
    );
}

#[test]
fn already_projected_rows_pass_through_canonicalization() {
    // makeCanonicalEntries: a row carrying seqStart is already projected and
    // is copied as-is (extra fields survive the shallow copy).
    let rows = vec![json!({
        "seq": 7, "timestamp": "t7",
        "item": {"type": "assistant_message", "text": "kept"},
        "seqStart": 3, "seqEnd": 5,
        "sourceSeqRanges": [{"startSeq": 3, "endSeq": 5}],
        "collapsed": ["assistant_merge"],
        "extra": "survives",
    })];
    let projected = project_timeline_rows(&rows, "canonical");
    assert_eq!(projected.len(), 1);
    assert_eq!(projected[0], rows[0]);
}

#[test]
fn tail_limit_selects_canonical_rows_for_latest_projected_entries() {
    // timeline-projection.test.ts: "tail limit selects canonical rows for the
    // latest projected entries"
    let rows = vec![
        json!({"seq": 1, "timestamp": "t1", "item": {"type": "assistant_message", "text": "Hel"}}),
        json!({"seq": 2, "timestamp": "t2", "item": {"type": "assistant_message", "text": "lo"}}),
        json!({"seq": 3, "timestamp": "t3", "item": {"type": "user_message", "text": "next"}}),
        json!({"seq": 4, "timestamp": "t4", "item": {"type": "assistant_message", "text": "Wor"}}),
        json!({"seq": 5, "timestamp": "t5", "item": {"type": "assistant_message", "text": "ld"}}),
    ];
    let selected = select_timeline_window_by_projected_limit(&rows, "tail", 1);
    assert_eq!(selected["minSeq"], json!(4));
    assert_eq!(selected["maxSeq"], json!(5));
    let seqs: Vec<i64> = selected["selectedRows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["seq"].as_i64().unwrap())
        .collect();
    assert_eq!(seqs, [4, 5]);
    assert_eq!(selected["projectedEntries"].as_array().unwrap().len(), 1);
    assert_eq!(
        selected["projectedEntries"][0]["item"],
        json!({"type": "assistant_message", "text": "World"})
    );
}

#[test]
fn after_limit_selects_canonical_rows_for_earliest_projected_entries() {
    // timeline-projection.test.ts: "after limit selects canonical rows for
    // the earliest projected entries"
    let rows = vec![
        json!({"seq": 10, "timestamp": "t10", "item": {"type": "assistant_message", "text": "A"}}),
        json!({"seq": 11, "timestamp": "t11", "item": {"type": "assistant_message", "text": "B"}}),
        json!({"seq": 12, "timestamp": "t12", "item": {"type": "user_message", "text": "u1"}}),
        json!({"seq": 13, "timestamp": "t13", "item": {"type": "user_message", "text": "u2"}}),
    ];
    let selected = select_timeline_window_by_projected_limit(&rows, "after", 2);
    assert_eq!(selected["minSeq"], json!(10));
    assert_eq!(selected["maxSeq"], json!(12));
    let seqs: Vec<i64> = selected["selectedRows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["seq"].as_i64().unwrap())
        .collect();
    assert_eq!(seqs, [10, 11, 12]);
}

#[test]
fn window_uses_max_seq_end_when_tool_lifecycle_seq_end_is_non_monotonic() {
    // timeline-projection.test.ts: "uses max seqEnd across selected projected
    // entries when tool lifecycle seqEnd is non-monotonic"
    let rows = vec![
        tool_call(1, "call_1", "running", serde_json::Value::Null),
        json!({"seq": 2, "timestamp": "t2", "item": {"type": "assistant_message", "text": "working"}}),
        tool_call(3, "call_1", "completed", json!({"stdout": "/tmp"})),
    ];
    let selected = select_timeline_window_by_projected_limit(&rows, "tail", 2);
    assert_eq!(selected["projectedEntries"].as_array().unwrap().len(), 2);
    assert_eq!(selected["minSeq"], json!(1));
    assert_eq!(selected["maxSeq"], json!(3));
}

#[test]
fn window_expands_projected_entries_for_overlapping_seq_ranges() {
    // timeline-projection.test.ts: "expands projected entries for overlapping
    // seq ranges" — `after` limit 1 picks the tool entry, whose wide coverage
    // overlaps the merged assistant entry, so the window expands to both.
    let rows = vec![
        tool_call(1, "call_1", "running", serde_json::Value::Null),
        json!({"seq": 2, "timestamp": "t2", "item": {"type": "assistant_message", "text": "work"}}),
        json!({"seq": 3, "timestamp": "t3", "item": {"type": "assistant_message", "text": "ing"}}),
        tool_call(4, "call_1", "completed", json!({"stdout": "/tmp"})),
    ];
    let selected = select_timeline_window_by_projected_limit(&rows, "after", 1);
    assert_eq!(selected["minSeq"], json!(1));
    assert_eq!(selected["maxSeq"], json!(4));
    assert_eq!(selected["projectedEntries"].as_array().unwrap().len(), 2);
    let types: Vec<&str> = selected["projectedEntries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["item"]["type"].as_str().unwrap_or_default())
        .collect();
    assert_eq!(types, ["tool_call", "assistant_message"]);
}

#[test]
fn before_direction_selects_latest_projected_entries() {
    // timeline-projection.test.ts: "before direction selects the latest
    // projected entries from the earlier window"
    let rows = vec![
        json!({"seq": 1, "timestamp": "t1", "item": {"type": "assistant_message", "text": "a"}}),
        json!({"seq": 2, "timestamp": "t2", "item": {"type": "assistant_message", "text": "b"}}),
        json!({"seq": 3, "timestamp": "t3", "item": {"type": "user_message", "text": "u1"}}),
        json!({"seq": 4, "timestamp": "t4", "item": {"type": "user_message", "text": "u2"}}),
    ];
    let selected = select_timeline_window_by_projected_limit(&rows, "before", 1);
    assert_eq!(selected["minSeq"], json!(4));
    assert_eq!(selected["maxSeq"], json!(4));
    assert_eq!(
        selected["projectedEntries"][0]["item"],
        json!({"type": "user_message", "text": "u2"})
    );
}

#[test]
fn tail_limit_treats_repeated_running_tool_call_as_one_projected_item() {
    // timeline-projection.test.ts: "tail limit treats a repeated running tool
    // call as one projected item" — 20 running updates collapse to one entry.
    let mut rows: Vec<serde_json::Value> = (1..=6)
        .map(|seq| {
            json!({"seq": seq, "timestamp": format!("t{seq}"), "item": {"type": "assistant_message", "text": format!("old {seq}")}})
        })
        .collect();
    rows.extend((7..=26).map(|seq| tool_call(seq, "call_1", "running", json!({"progress": seq}))));
    let selected = select_timeline_window_by_projected_limit(&rows, "tail", 100);
    let tools: Vec<&serde_json::Value> = selected["projectedEntries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|entry| entry["item"]["type"] == "tool_call")
        .collect();
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0]["collapsed"], json!(["tool_lifecycle"]));
    assert_eq!(selected["projectedEntries"].as_array().unwrap().len(), 2);
}

#[test]
fn zero_limit_window_selects_everything_and_empty_rows_select_nothing() {
    let rows = vec![
        json!({"seq": 1, "timestamp": "t1", "item": {"type": "assistant_message", "text": "a"}}),
        json!({"seq": 2, "timestamp": "t2", "item": {"type": "user_message", "text": "u"}}),
    ];
    let selected = select_timeline_window_by_projected_limit(&rows, "tail", 0);
    assert_eq!(selected["projectedEntries"].as_array().unwrap().len(), 2);
    assert_eq!(selected["minSeq"], json!(1));
    assert_eq!(selected["maxSeq"], json!(2));

    let empty = select_timeline_window_by_projected_limit(&[], "tail", 5);
    assert_eq!(empty["projectedEntries"], json!([]));
    assert_eq!(empty["selectedRows"], json!([]));
    assert_eq!(empty["minSeq"], serde_json::Value::Null);
    assert_eq!(empty["maxSeq"], serde_json::Value::Null);
}

#[test]
fn select_after_orders_by_first_covered_seq_and_caps_the_page() {
    // selectProjectedEntriesAfter: a wide tool entry anchored at seq 10 with
    // a later update at 250 becomes eligible at cursor 249 and is the only
    // entry, while the cursor stops at its first range's end... (the class's
    // "after page includes a full projected tool item when only its update
    // is new" scenario, at the selector level).
    let entries = vec![
        json!({
            "item": {"type": "tool_call", "callId": "c1"},
            "timestamp": "t250", "seqStart": 10, "seqEnd": 250,
            "sourceSeqRanges": [{"startSeq": 10, "endSeq": 10}, {"startSeq": 250, "endSeq": 250}],
            "collapsed": ["tool_lifecycle"],
        }),
        json!({
            "item": {"type": "assistant_message", "text": "working"},
            "timestamp": "t11", "seqStart": 11, "seqEnd": 11,
            "sourceSeqRanges": [{"startSeq": 11, "endSeq": 11}],
            "collapsed": [],
        }),
    ];
    let page = select_projected_entries_after(&entries, &[], 250, 250, 100);
    assert_eq!(page["entries"].as_array().unwrap().len(), 1);
    assert_eq!(page["entries"][0]["item"]["type"], json!("tool_call"));
    assert_eq!(page["endSeq"], json!(250));

    // Limit 1 with both eligible: earliest first-covered seq wins (11 < 250
    // is false at startSeq 250; at startSeq 0 the tool's 10 beats 11).
    let page = select_projected_entries_after(&entries, &[], 0, 300, 1);
    assert_eq!(page["entries"].as_array().unwrap().len(), 1);
    assert_eq!(page["entries"][0]["item"]["type"], json!("tool_call"));
}

#[test]
fn select_after_end_seq_advances_only_through_contiguous_coverage() {
    // selectProjectedEntriesAfter: covered ranges fill gaps; the cursor
    // stops at the first uncovered seq even when a later range is selected.
    let entries = vec![json!({
        "item": {"type": "assistant_message", "text": "x"},
        "timestamp": "t1", "seqStart": 1, "seqEnd": 1,
        "sourceSeqRanges": [{"startSeq": 1, "endSeq": 1}],
        "collapsed": [],
    })];
    let covered = vec![
        json!({"startSeq": 2, "endSeq": 3}),
        json!({"startSeq": 5, "endSeq": 5}),
    ];
    let page = select_projected_entries_after(&entries, &covered, 1, 10, 0);
    assert_eq!(page["endSeq"], json!(3));

    // Nothing eligible and nothing covered: null cursor.
    let page = select_projected_entries_after(&entries, &[], 5, 10, 0);
    assert_eq!(page["entries"], json!([]));
    assert_eq!(page["endSeq"], serde_json::Value::Null);
}

#[test]
fn select_items_by_projected_limit_counts_projected_items() {
    // selectItemsByProjectedLimit: synthetic seqs are 1-based positions.
    let items = vec![
        json!({"type": "assistant_message", "text": "Hel"}),
        json!({"type": "assistant_message", "text": "lo"}),
        json!({"type": "user_message", "text": "next"}),
    ];
    let tail = select_items_by_projected_limit(&items, "tail", 1);
    assert_eq!(tail["totalProjected"], json!(2));
    assert_eq!(tail["shownProjected"], json!(1));
    assert_eq!(
        tail["items"],
        json!([{"type": "user_message", "text": "next"}])
    );

    let after = select_items_by_projected_limit(&items, "after", 1);
    assert_eq!(
        after["items"],
        json!([{"type": "assistant_message", "text": "Hel"}, {"type": "assistant_message", "text": "lo"}])
    );
}

#[test]
fn fold_reports_identity_adjacent_and_new_landings() {
    // foldTimelineRow: a same-identity tool update folds as "identity" onto
    // the entry it follows; seq becomes the merged seqEnd.
    let running = tool_call(1, "call_1", "running", serde_json::Value::Null);
    let identity_row = project_timeline_rows(std::slice::from_ref(&running), "projected")
        .into_iter()
        .next()
        .unwrap();
    // foldTimelineRow expects ProjectedTimelineRow-shaped identity row (seq
    // present); projectTimelineRows output lacks the row's own seq, so add it.
    let mut identity_row = identity_row;
    identity_row["seq"] = json!(1);
    let update = tool_call(3, "call_1", "completed", json!({"stdout": "/tmp"}));
    let folded = fold_timeline_row(&update, Some(&identity_row), Some(&identity_row));
    assert_eq!(folded["kind"], json!("identity"));
    assert_eq!(folded["row"]["item"]["status"], json!("completed"));
    assert_eq!(folded["row"]["seq"], json!(3));
    assert_eq!(folded["row"]["seqStart"], json!(1));

    // An assistant chunk continuing the last row folds as "adjacent".
    let last = {
        let mut entry = project_timeline_rows(
            &[json!({"seq": 1, "timestamp": "t1", "item": {"type": "assistant_message", "text": "Hel"}})],
            "projected",
        )
        .into_iter()
        .next()
        .unwrap();
        entry["seq"] = json!(1);
        entry
    };
    let chunk =
        json!({"seq": 2, "timestamp": "t2", "item": {"type": "assistant_message", "text": "lo"}});
    let folded = fold_timeline_row(&chunk, None, Some(&last));
    assert_eq!(folded["kind"], json!("adjacent"));
    assert_eq!(folded["row"]["item"]["text"], json!("Hello"));
    assert_eq!(folded["row"]["seq"], json!(2));

    // A tool call after an assistant row folds as "new".
    let folded = fold_timeline_row(&update, None, Some(&last));
    assert_eq!(folded["kind"], json!("new"));
    assert_eq!(folded["row"]["seq"], json!(3));
}

#[test]
fn coalesce_merges_neighbours_without_an_active_anchor_between() {
    // coalesceTimelineRetirements: with no active anchor in (prev.seq,
    // next.retireFromSeq) the pair merges, keeping the earlier retireFromSeq.
    let retirements = vec![
        json!({"seq": 10, "retireFromSeq": 5}),
        json!({"seq": 12, "retireFromSeq": 8}),
        json!({"seq": 20, "retireFromSeq": 15}),
    ];
    // Anchor only inside [12, 15): the third retirement stays separate.
    let coalesced =
        coalesce_timeline_retirements(&retirements, &|start, end| start <= 13 && 13 < end);
    assert_eq!(
        coalesced,
        vec![
            json!({"seq": 12, "retireFromSeq": 5}),
            json!({"seq": 20, "retireFromSeq": 15}),
        ]
    );

    // No anchors anywhere: everything folds into one retirement.
    let coalesced = coalesce_timeline_retirements(&retirements, &|_, _| false);
    assert_eq!(coalesced, vec![json!({"seq": 20, "retireFromSeq": 5})]);
}

#[test]
fn continues_projected_turn_matches_turn_trigger_rules() {
    // continuesTimelineTurn: canonical ids win; without both ids, a trigger
    // row (user_message / provider_switch / delivered-prompt tool) starts a
    // new turn.
    let entry = |turn_id: Option<&str>, item: serde_json::Value| {
        let mut entry = json!({"item": item, "timestamp": "t", "seqStart": 1, "seqEnd": 1, "sourceSeqRanges": [{"startSeq": 1, "endSeq": 1}], "collapsed": []});
        if let Some(turn_id) = turn_id {
            entry["turnId"] = json!(turn_id);
        }
        entry
    };
    let assistant = json!({"type": "assistant_message", "text": "x"});

    // Both ids present: equality decides, trigger shape is irrelevant.
    assert!(continues_projected_turn(
        &entry(Some("a"), assistant.clone()),
        &entry(Some("a"), json!({"type": "user_message", "text": "u"})),
    ));
    assert!(!continues_projected_turn(
        &entry(Some("a"), assistant.clone()),
        &entry(Some("b"), assistant.clone()),
    ));

    // Missing ids: only the trigger shape decides.
    assert!(continues_projected_turn(
        &entry(None, assistant.clone()),
        &entry(None, assistant.clone()),
    ));
    assert!(!continues_projected_turn(
        &entry(None, assistant.clone()),
        &entry(None, json!({"type": "user_message", "text": "u"})),
    ));
    assert!(!continues_projected_turn(
        &entry(None, assistant.clone()),
        &entry(None, json!({"type": "provider_switch"})),
    ));
    assert!(!continues_projected_turn(
        &entry(None, assistant.clone()),
        &entry(None, json!({"type": "tool_call", "name": "heartbeat"})),
    ));
    assert!(continues_projected_turn(
        &entry(None, assistant.clone()),
        &entry(None, json!({"type": "tool_call", "name": "shell"})),
    ));

    // Present-null turnId is a value, not absence: both null
    // continues even for a trigger row; null vs string does not.
    let mut null_prev = entry(None, assistant.clone());
    null_prev["turnId"] = json!(null);
    let mut null_next = entry(None, json!({"type": "user_message", "text": "u"}));
    null_next["turnId"] = json!(null);
    assert!(continues_projected_turn(&null_prev, &null_next));
    assert!(!continues_projected_turn(
        &null_prev,
        &entry(Some("a"), assistant.clone()),
    ));
}
