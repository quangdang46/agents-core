//! Contract tests for the stateful `TimelineProjection` port.
//!
//! Vectors mirror `packages/agent-activity/src/timeline-projection.rust-contract.test.ts`
//! (the `CLASS_SCENARIOS` step-by-step TS↔Rust harness) and the class scenarios
//! in `packages/server/src/server/agent/timeline-projection.test.ts` —
//! `selectProjectedTimelinePage` drives the class through append/`selectPage`,
//! and `timeline/sqlite-backend.test.ts` covers retire/`isRetired`/
//! `stampTurnMetrics`. Expectations below are the TS-verified outputs.

use paseo_core_protocol::timeline_projection::TimelineProjection;
use serde_json::{json, Value};

fn tool_call(seq: i64, call_id: &str, status: &str, output: Value) -> Value {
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

fn row(seq: i64, item: Value) -> Value {
    json!({"seq": seq, "timestamp": format!("t{seq}"), "item": item})
}

fn page(
    direction: &str,
    limit: i64,
    min_seq: i64,
    max_seq: i64,
    cursor_seq: Option<i64>,
    whole_turns: bool,
) -> Value {
    let mut options = json!({
        "wholeTurns": whole_turns,
        "bounds": {"minSeq": min_seq, "maxSeq": max_seq},
        "direction": direction,
        "limit": limit,
    });
    if let Some(cursor) = cursor_seq {
        options["cursorSeq"] = json!(cursor);
    }
    options
}

fn seq_starts(page: &Value) -> Vec<i64> {
    page["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["seqStart"].as_i64().unwrap())
        .collect()
}

#[test]
fn append_identity_fold_merges_tool_lifecycle_in_place() {
    // Mirror of the TS-harness "append identity fold" scenario: the completed
    // update lands on the running row at its display anchor.
    let mut projection = TimelineProjection::new(&[tool_call(1, "call_1", "running", Value::Null)]);
    assert_eq!(projection.size(), 1);

    let appended = projection.append(&row(
        2,
        json!({"type": "assistant_message", "text": "working"}),
    ));
    assert_eq!(appended["seq"], json!(2));

    let folded = projection.append(&tool_call(
        3,
        "call_1",
        "completed",
        json!({"stdout": "/tmp"}),
    ));
    assert_eq!(folded["item"]["status"], json!("completed"));
    assert_eq!(folded["seqStart"], json!(1));
    assert_eq!(folded["seqEnd"], json!(3));
    assert_eq!(folded["seq"], json!(3));
    assert_eq!(
        folded["sourceSeqRanges"],
        json!([{"startSeq": 1, "endSeq": 1}, {"startSeq": 3, "endSeq": 3}])
    );
    assert_eq!(folded["collapsed"], json!(["tool_lifecycle"]));
    assert_eq!(projection.size(), 2);

    // The last source range covers the folded row, so getLastItem finds it.
    let last = projection.get_last_item(3).expect("active row at seq 3");
    assert_eq!(last["type"], json!("tool_call"));
    assert!(projection.get_last_item(1).is_none());
}

#[test]
fn retirements_coalesce_with_active_anchors_between() {
    // Mirror of the TS-harness retirements scenario: rewinds at seq 9 then 10
    // retire the suffixes from 5 then 4; the tail page merges them because no
    // active row is anchored in [9, 4) — the merged entry takes seq 10 and the
    // earlier retireFromSeq 4.
    let mut rows: Vec<Value> = vec![
        row(1, json!({"type": "user_message", "text": "go"})),
        row(2, json!({"type": "assistant_message", "text": "one"})),
        tool_call(3, "call_1", "running", Value::Null),
        row(4, json!({"type": "assistant_message", "text": "two"})),
    ];
    for row in rows.iter_mut() {
        row["turnId"] = json!("turn-1");
    }
    rows.push({
        let mut r = row(5, json!({"type": "user_message", "text": "next"}));
        r["turnId"] = json!("turn-2");
        r
    });
    rows.push({
        let mut r = row(6, json!({"type": "assistant_message", "text": "three"}));
        r["turnId"] = json!("turn-2");
        r
    });
    rows.push({
        let mut r = row(7, json!({"type": "user_message", "text": "again"}));
        r["turnId"] = json!("turn-3");
        r
    });
    rows.push({
        let mut r = row(8, json!({"type": "assistant_message", "text": "four"}));
        r["turnId"] = json!("turn-3");
        r
    });

    let mut projection = TimelineProjection::new(&rows);
    let retired = projection.retire(&json!({"seq": 9, "retireFromSeq": 5}));
    assert_eq!(retired.len(), 4);
    assert_eq!(projection.size(), 4);

    let retired = projection.retire(&json!({"seq": 10, "retireFromSeq": 4}));
    assert_eq!(retired.len(), 1);
    assert_eq!(projection.size(), 3);

    let tail = projection.select_page(&page("tail", 0, 1, 10, None, false));
    assert_eq!(tail["startSeq"], json!(1));
    assert_eq!(tail["endSeq"], json!(10));
    assert_eq!(
        tail["retirements"],
        json!([{"seq": 10, "retireFromSeq": 4}])
    );

    // Forward page starting after the second retirement crosses both seqs.
    let after = projection.select_page(&page("after", 0, 1, 10, Some(8), false));
    assert_eq!(after["entries"], json!([]));
    assert_eq!(after["startSeq"], json!(9));
    assert_eq!(after["endSeq"], json!(10));
    assert_eq!(
        after["retirements"],
        json!([{"seq": 10, "retireFromSeq": 4}])
    );

    // Backward page over the survivors.
    let before = projection.select_page(&page("before", 0, 1, 10, Some(9), false));
    assert_eq!(seq_starts(&before), vec![1, 2, 3]);
    assert_eq!(before["startSeq"], json!(1));
    assert_eq!(before["endSeq"], json!(8));
}

#[test]
fn select_tail_window_by_projected_limit_covers_tool_lifecycle() {
    // Mirror of "tail page returns full projected items instead of tool
    // lifecycle deltas": 120 running updates collapse to one entry, and the
    // tail extends back over the whole coverage span.
    let mut rows = vec![row(1, json!({"type": "user_message", "text": "go"}))];
    rows.extend((2..=121).map(|seq| tool_call(seq, "call_1", "running", Value::Null)));
    let mut projection = TimelineProjection::new(&rows);
    let folded = projection.append(&tool_call(
        122,
        "call_1",
        "completed",
        json!({"stdout": "done"}),
    ));
    assert_eq!(folded["seqStart"], json!(2));

    let tail = projection.select_page(&page("tail", 100, 1, 122, None, false));
    assert_eq!(seq_starts(&tail), vec![1, 2]);
    assert_eq!(tail["startSeq"], json!(1));
    assert_eq!(tail["endSeq"], json!(122));
    let tool = &tail["entries"][1];
    assert_eq!(tool["collapsed"], json!(["tool_lifecycle"]));
    assert_eq!(
        tool["sourceSeqRanges"],
        json!([{"startSeq": 2, "endSeq": 122}])
    );

    // Limit 1 starts at the tool span's own start row, so the user row (a
    // separate span) stays out.
    let tail = projection.select_page(&page("tail", 1, 1, 122, None, false));
    assert_eq!(seq_starts(&tail), vec![2]);
    assert_eq!(tail["hasOlder"], json!(true));
}

#[test]
fn whole_turn_pages_extend_past_the_soft_target() {
    // Mirror of "whole-turn pages extend past the soft target and keep prompt
    // jumps whole" at a reduced scale: a tail of 5 lands inside the long turn
    // and extends back to its first row; a before-page pointed at a prompt
    // jump keeps the whole long turn on one page.
    let mut rows: Vec<Value> = (1..=20)
        .map(|seq| {
            let mut r = json!({
                "seq": seq,
                "timestamp": format!("t{seq}"),
                "turnId": if seq <= 3 { "short" } else if seq <= 18 { "long" } else { "latest" },
                "item": {
                    "type": "tool_call",
                    "callId": format!("tool-{seq}"),
                    "name": "shell",
                    "status": "completed",
                    "error": null,
                    "detail": {"type": "unknown", "input": null, "output": null},
                },
            });
            r["item"]["detail"]["input"] = Value::Null;
            r
        })
        .collect();
    rows.dedup();
    let projection = TimelineProjection::new(&rows);

    let tail = projection.select_page(&page("tail", 5, 1, 20, None, true));
    assert_eq!(tail["startSeq"], json!(4));
    assert_eq!(tail["endSeq"], json!(20));
    assert_eq!(tail["hasOlder"], json!(true));
    assert_eq!(seq_starts(&tail).len(), 17);

    let before = projection.select_page(&page("before", 5, 1, 20, Some(19), true));
    assert_eq!(before["startSeq"], json!(4));
    assert_eq!(before["endSeq"], json!(18));
    assert_eq!(before["hasNewer"], json!(true));

    let before = projection.select_page(&page("before", 5, 1, 20, Some(4), true));
    assert_eq!(seq_starts(&before), vec![1, 2, 3]);
    assert_eq!(before["hasOlder"], json!(false));

    let before = projection.select_page(&page("before", 5, 1, 20, Some(10), true));
    assert_eq!(before["startSeq"], json!(4));
    assert_eq!(before["endSeq"], json!(18));

    // Without wholeTurns the same tail is exactly the last 5 rows.
    let tail = projection.select_page(&page("tail", 5, 1, 20, None, false));
    assert_eq!(seq_starts(&tail), vec![16, 17, 18, 19, 20]);
}

#[test]
fn select_after_cursor_includes_full_tool_when_only_its_update_is_new() {
    // Mirror of "after page includes a full projected tool item when only its
    // update is new": the cursor sits just before the completion.
    let projection = TimelineProjection::new(&[
        tool_call(10, "call_1", "running", Value::Null),
        row(11, json!({"type": "assistant_message", "text": "working"})),
        tool_call(250, "call_1", "completed", json!({"stdout": "done"})),
    ]);

    let after = projection.select_page(&page("after", 100, 10, 250, Some(249), false));
    assert_eq!(after["entries"].as_array().unwrap().len(), 1);
    assert_eq!(after["entries"][0]["item"]["type"], json!("tool_call"));
    assert_eq!(after["entries"][0]["seqStart"], json!(10));
    assert_eq!(after["entries"][0]["seqEnd"], json!(250));
    assert_eq!(
        after["entries"][0]["sourceSeqRanges"],
        json!([{"startSeq": 10, "endSeq": 10}, {"startSeq": 250, "endSeq": 250}])
    );
    assert_eq!(after["startSeq"], json!(250));
    assert_eq!(after["endSeq"], json!(250));

    // Limit 1 from the start stops at the tool's first range end.
    let after = projection.select_page(&page("after", 1, 10, 250, Some(9), false));
    assert_eq!(after["entries"].as_array().unwrap().len(), 1);
    assert_eq!(after["endSeq"], json!(10));

    // Before pages place the wide tool on the page holding its anchor; the
    // page end is the pre-cursor seq, not the last selected row's end.
    let before = projection.select_page(&page("before", 2, 10, 250, Some(250), false));
    assert_eq!(seq_starts(&before), vec![10, 11]);
    assert_eq!(before["startSeq"], json!(10));
    assert_eq!(before["endSeq"], json!(249));
    assert_eq!(before["hasNewer"], json!(true));
}

#[test]
fn whole_turn_tail_closes_interleaved_coverage() {
    // Mirror of "whole-turn tails close interleaved source coverage": the
    // completion update for the first turn's tool lands after the second
    // turn's rows, so a 1-row whole-turn tail covers everything.
    let mut first_tool = tool_call(2, "call_1", "running", Value::Null);
    first_tool["turnId"] = json!("first");
    let mut first_done = tool_call(5, "call_1", "completed", json!({"stdout": "done"}));
    first_done["turnId"] = json!("first");
    let projection = TimelineProjection::new(&[
        {
            let mut r = row(1, json!({"type": "user_message", "text": "go"}));
            r["turnId"] = json!("first");
            r
        },
        first_tool,
        {
            let mut r = row(3, json!({"type": "user_message", "text": "next"}));
            r["turnId"] = json!("second");
            r
        },
        {
            let mut r = row(4, json!({"type": "assistant_message", "text": "done"}));
            r["turnId"] = json!("second");
            r
        },
        first_done,
    ]);

    let tail = projection.select_page(&page("tail", 1, 1, 5, None, true));
    assert_eq!(tail["startSeq"], json!(1));
    assert_eq!(tail["endSeq"], json!(5));
    assert_eq!(tail["hasOlder"], json!(false));
    assert_eq!(tail["hasNewer"], json!(false));
    assert_eq!(seq_starts(&tail), vec![1, 2, 3, 4]);

    // Forward pages are unaffected by wholeTurns.
    let after = projection.select_page(&page("after", 1, 1, 5, Some(2), true));
    let after_plain = projection.select_page(&page("after", 1, 1, 5, Some(2), false));
    assert_eq!(after, after_plain);
}

#[test]
fn enrich_and_stamp_turn_metrics_merge_onto_rows() {
    // Mirror of the TS-harness enrich/stamp scenario: metrics land on the
    // turn's last assistant row (the merged chunk), the submitted user row
    // gains the provider message id and prompt text, and a provider switch
    // resets the retired keys of the previous segment.
    let mut rows: Vec<Value> = vec![
        row(
            1,
            json!({"type": "user_message", "text": "hi", "clientMessageId": "cm-1"}),
        ),
        row(2, json!({"type": "assistant_message", "text": "Hel"})),
        row(3, json!({"type": "assistant_message", "text": "lo"})),
        row(
            4,
            json!({"type": "provider_switch", "previousProvider": "claude", "nextProvider": "codex"}),
        ),
        row(
            5,
            json!({"type": "user_message", "text": "again", "clientMessageId": "cm-2"}),
        ),
        row(6, json!({"type": "assistant_message", "text": "Done"})),
    ];
    rows[0]["turnId"] = json!("turn-1");
    rows[1]["turnId"] = json!("turn-1");
    rows[2]["turnId"] = json!("turn-1");
    rows[3]["turnId"] = json!("turn-2");
    rows[4]["turnId"] = json!("turn-2");
    rows[5]["turnId"] = json!("turn-2");

    let mut projection = TimelineProjection::new(&rows);
    let metrics = json!([{"label": "Tokens", "value": "42"}]);

    // Turn 1 belongs to the closed previous segment: stamping it after the
    // provider switch finds no footer row.
    assert!(projection
        .stamp_turn_metrics(&metrics, Some("turn-1"))
        .is_none());

    // Turn 2's footer is its own assistant row.
    let stamped = projection
        .stamp_turn_metrics(&metrics, Some("turn-2"))
        .expect("turn-2 has a footer row");
    assert_eq!(stamped["item"]["text"], json!("Done"));
    assert_eq!(stamped["seqStart"], json!(6));

    // No turn id: the trailing row is the anchor.
    let stamped = projection
        .stamp_turn_metrics(&metrics, None)
        .expect("trailing row anchors");
    assert_eq!(stamped["item"]["text"], json!("Done"));

    // An unknown turn wrote no rows.
    assert!(projection
        .stamp_turn_metrics(&metrics, Some("turn-unknown"))
        .is_none());

    // Enrichment stamps the provider message id and prompt text in place.
    let enriched = projection
        .enrich_submitted_user_message("cm-1", "pm-1", Some(&json!("prompt text")))
        .expect("submitted row exists");
    assert_eq!(enriched["providerMessageId"], json!("pm-1"));
    assert_eq!(enriched["providerPromptText"], json!("prompt text"));
    assert_eq!(enriched["seq"], json!(1));

    let enriched = projection
        .enrich_submitted_user_message("cm-2", "pm-2", None)
        .expect("submitted row exists");
    assert_eq!(enriched["providerMessageId"], json!("pm-2"));
    assert!(enriched.get("providerPromptText").is_none());

    assert!(projection
        .enrich_submitted_user_message("cm-absent", "pm-x", None)
        .is_none());

    assert_eq!(
        projection.get_last_assistant_message().as_deref(),
        Some("Done")
    );
    assert_eq!(projection.get_active_segment_start_seq(), 4);

    // Retiring the turn-2 suffix marks its turn retired: late rows for that
    // turn read as retired, rows for the surviving turn-1 do not.
    let retired = projection.retire(&json!({"seq": 7, "retireFromSeq": 5}));
    assert_eq!(retired.len(), 2);
    assert!(projection.is_retired(&json!({
        "item": {"type": "assistant_message", "text": "late"},
        "turnId": "turn-2",
    })));
    assert!(!projection.is_retired(&json!({
        "item": {"type": "assistant_message", "text": "late"},
        "turnId": "turn-1",
    })));
}

#[test]
fn select_after_across_a_retirement_carries_the_retirement() {
    // Mirror of the TS-harness "selectAfter cursor" scenario: the forward
    // page crosses the retirement's own seq, so the retirement rides its
    // span; the tail covers the whole window with the retirement attached.
    let projection_rows = vec![
        row(1, json!({"type": "assistant_message", "text": "a"})),
        row(2, json!({"type": "user_message", "text": "u1"})),
        row(3, json!({"type": "assistant_message", "text": "b"})),
        row(4, json!({"type": "user_message", "text": "u2"})),
        row(5, json!({"type": "assistant_message", "text": "c"})),
    ];
    let mut projection = TimelineProjection::new(&projection_rows);
    projection.retire(&json!({"seq": 6, "retireFromSeq": 4}));

    let after = projection.select_page(&page("after", 0, 1, 6, Some(2), false));
    assert_eq!(after["startSeq"], json!(3));
    assert_eq!(after["endSeq"], json!(6));
    assert_eq!(
        after["retirements"],
        json!([{"seq": 6, "retireFromSeq": 4}])
    );

    let after = projection.select_page(&page("after", 0, 1, 6, Some(5), false));
    assert_eq!(after["entries"], json!([]));
    assert_eq!(after["startSeq"], json!(6));
    assert_eq!(after["endSeq"], json!(6));
    assert_eq!(
        after["retirements"],
        json!([{"seq": 6, "retireFromSeq": 4}])
    );

    let tail = projection.select_page(&page("tail", 0, 1, 6, None, false));
    assert_eq!(tail["startSeq"], json!(1));
    assert_eq!(tail["retirements"], json!([{"seq": 6, "retireFromSeq": 4}]));

    let before = projection.select_page(&page("before", 0, 1, 6, None, false));
    assert_eq!(seq_starts(&before), vec![1, 2, 3]);
}

#[test]
fn empty_projection_selects_empty_pages_with_cursor_flags() {
    // Mirror of the TS empty-state branches: no rows and no source coverage
    // yields empty pages whose hasOlder/hasNewer follow the cursor.
    let projection = TimelineProjection::new(&[]);

    let tail = projection.select_page(&page("tail", 10, 1, 5, None, false));
    assert_eq!(tail["entries"], json!([]));
    assert_eq!(tail["startSeq"], Value::Null);
    assert_eq!(tail["hasOlder"], json!(false));
    assert_eq!(tail["hasNewer"], json!(false));

    let after = projection.select_page(&page("after", 10, 1, 5, Some(5), false));
    assert_eq!(after["hasOlder"], json!(true));
    assert_eq!(after["hasNewer"], json!(false));

    let before = projection.select_page(&page("before", 10, 1, 5, None, false));
    assert_eq!(before["hasOlder"], json!(true));
    // Cursor defaults to maxSeq + 1, which is past the window: no newer rows.
    assert_eq!(before["hasNewer"], json!(false));
}
