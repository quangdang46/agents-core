use paseo_core_protocol::assistant_entry_merge::merge_assistant_entries;
use serde_json::json;

// Vectors mirror packages/server/src/server/agent/timeline-projection.test.ts
// (the projectTimelineRows cases that funnel into mergeAssistantEntries) plus
// the field-selection edge cases of the TS function itself.

#[test]
fn adjacent_chunks_concatenate_into_one_entry() {
    // timeline-projection.test.ts: "merges adjacent assistant chunks in
    // projected mode" — first two rows merge; the user row after stays put.
    let previous = json!({
        "item": {"type": "assistant_message", "text": "Hel"},
        "timestamp": "2026-02-13T00:00:00.000Z",
        "seqStart": 1, "seqEnd": 1,
        "sourceSeqRanges": [{"startSeq": 1, "endSeq": 1}],
        "collapsed": [],
    });
    let entry = json!({
        "item": {"type": "assistant_message", "text": "lo"},
        "timestamp": "2026-02-13T00:00:00.100Z",
        "seqStart": 2, "seqEnd": 2,
        "sourceSeqRanges": [{"startSeq": 2, "endSeq": 2}],
        "collapsed": [],
    });
    let merged = merge_assistant_entries(&previous, &entry);
    assert_eq!(
        merged["item"],
        json!({"type": "assistant_message", "text": "Hello"})
    );
    assert_eq!(merged["seqStart"], json!(1));
    assert_eq!(merged["seqEnd"], json!(2));
    assert_eq!(
        merged["sourceSeqRanges"],
        json!([{"startSeq": 1, "endSeq": 2}])
    );
    assert_eq!(merged["collapsed"], json!(["assistant_merge"]));
    assert_eq!(merged["timestamp"], json!("2026-02-13T00:00:00.100Z"));
}

#[test]
fn previous_message_id_is_carried_and_incoming_one_is_not() {
    // timeline-projection.test.ts: "merges adjacent assistant chunks with the
    // same message id in projected mode" — item is rebuilt from previous
    // fields only, so an id present solely on the incoming chunk is dropped.
    let previous = json!({
        "item": {"type": "assistant_message", "text": "Hel", "messageId": "msg-1"},
        "timestamp": "2026-02-13T00:00:00.000Z",
        "seqStart": 1, "seqEnd": 1,
        "sourceSeqRanges": [{"startSeq": 1, "endSeq": 1}],
        "collapsed": [],
    });
    let entry_same_id = json!({
        "item": {"type": "assistant_message", "text": "lo", "messageId": "msg-1"},
        "timestamp": "2026-02-13T00:00:00.100Z",
        "seqStart": 2, "seqEnd": 2,
        "sourceSeqRanges": [{"startSeq": 2, "endSeq": 2}],
        "collapsed": [],
    });
    let merged = merge_assistant_entries(&previous, &entry_same_id);
    assert_eq!(
        merged["item"],
        json!({"type": "assistant_message", "text": "Hello", "messageId": "msg-1"})
    );

    let entry_other_id = json!({
        "item": {"type": "assistant_message", "text": "lo", "messageId": "msg-2"},
        "timestamp": "2026-02-13T00:00:00.100Z",
        "seqStart": 2, "seqEnd": 2,
        "sourceSeqRanges": [{"startSeq": 2, "endSeq": 2}],
        "collapsed": [],
    });
    let merged = merge_assistant_entries(&previous, &entry_other_id);
    assert_eq!(merged["item"]["messageId"], json!("msg-1"));

    // No messageId on previous: the merged item has none, even if the
    // incoming chunk carries one.
    let previous_no_id = json!({
        "item": {"type": "assistant_message", "text": "Hel"},
        "timestamp": "2026-02-13T00:00:00.000Z",
        "seqStart": 1, "seqEnd": 1,
        "sourceSeqRanges": [{"startSeq": 1, "endSeq": 1}],
        "collapsed": [],
    });
    let merged = merge_assistant_entries(&previous_no_id, &entry_other_id);
    assert!(merged["item"].get("messageId").is_none());

    // An empty-string messageId is falsy in TS and does not carry over.
    let previous_empty_id = json!({
        "item": {"type": "assistant_message", "text": "Hel", "messageId": ""},
        "timestamp": "2026-02-13T00:00:00.000Z",
        "seqStart": 1, "seqEnd": 1,
        "sourceSeqRanges": [{"startSeq": 1, "endSeq": 1}],
        "collapsed": [],
    });
    let merged = merge_assistant_entries(&previous_empty_id, &entry_other_id);
    assert!(merged["item"].get("messageId").is_none());
}

#[test]
fn non_adjacent_seq_ranges_stay_separate() {
    // A user row recorded mid-stream leaves a gap in the merged coverage
    // (timeline-projection.test.ts: "keeps one assistant message whole when a
    // steering user message lands mid-stream"): seqs 1 and 3 do not coalesce.
    let previous = json!({
        "item": {"type": "assistant_message", "text": "Hel", "messageId": "msg-1"},
        "timestamp": "2026-02-13T00:00:00.000Z",
        "seqStart": 1, "seqEnd": 1,
        "sourceSeqRanges": [{"startSeq": 1, "endSeq": 1}],
        "collapsed": [],
    });
    let entry = json!({
        "item": {"type": "assistant_message", "text": "lo", "messageId": "msg-1"},
        "timestamp": "2026-02-13T00:00:00.200Z",
        "seqStart": 3, "seqEnd": 3,
        "sourceSeqRanges": [{"startSeq": 3, "endSeq": 3}],
        "collapsed": [],
    });
    let merged = merge_assistant_entries(&previous, &entry);
    assert_eq!(
        merged["sourceSeqRanges"],
        json!([{"startSeq": 1, "endSeq": 1}, {"startSeq": 3, "endSeq": 3}])
    );
    assert_eq!(merged["seqEnd"], json!(3));
    assert_eq!(merged["item"]["text"], json!("Hello"));
}

#[test]
fn previous_fields_survive_and_incoming_seq_start_is_ignored() {
    // `{ ...previous }` base: provider/turnId/providerMessageId/seqStart stay
    // from previous; only the merge's own fields are overwritten.
    let previous = json!({
        "item": {"type": "assistant_message", "text": "A"},
        "provider": "claude",
        "turnId": "turn-1",
        "providerMessageId": "pm-1",
        "timestamp": "t1",
        "seqStart": 5, "seqEnd": 5,
        "sourceSeqRanges": [{"startSeq": 5, "endSeq": 5}],
        "collapsed": [],
    });
    let entry = json!({
        "item": {"type": "assistant_message", "text": "B"},
        "provider": "codex",
        "turnId": "turn-2",
        "timestamp": "t2",
        "seqStart": 6, "seqEnd": 6,
        "sourceSeqRanges": [{"startSeq": 6, "endSeq": 6}],
        "collapsed": [],
    });
    let merged = merge_assistant_entries(&previous, &entry);
    assert_eq!(merged["provider"], json!("claude"));
    assert_eq!(merged["turnId"], json!("turn-1"));
    assert_eq!(merged["providerMessageId"], json!("pm-1"));
    assert_eq!(merged["seqStart"], json!(5));
    assert_eq!(merged["timestamp"], json!("t2"));
}

#[test]
fn incoming_turn_metrics_ride_on_the_later_chunk() {
    let previous = json!({
        "item": {"type": "assistant_message", "text": "A"},
        "timestamp": "t1",
        "seqStart": 1, "seqEnd": 1,
        "sourceSeqRanges": [{"startSeq": 1, "endSeq": 1}],
        "collapsed": [],
        "turnMetrics": [{"kind": "old"}],
    });
    let entry = json!({
        "item": {"type": "assistant_message", "text": "B"},
        "timestamp": "t2",
        "seqStart": 2, "seqEnd": 2,
        "sourceSeqRanges": [{"startSeq": 2, "endSeq": 2}],
        "collapsed": [],
        "turnMetrics": [{"kind": "new", "tokens": 42}],
    });
    let merged = merge_assistant_entries(&previous, &entry);
    assert_eq!(
        merged["turnMetrics"],
        json!([{"kind": "new", "tokens": 42}])
    );
}

#[test]
fn absent_or_null_incoming_turn_metrics_keep_previous() {
    let previous = json!({
        "item": {"type": "assistant_message", "text": "A"},
        "timestamp": "t1",
        "seqStart": 1, "seqEnd": 1,
        "sourceSeqRanges": [{"startSeq": 1, "endSeq": 1}],
        "collapsed": [],
        "turnMetrics": [{"kind": "old"}],
    });
    let base_entry = json!({
        "item": {"type": "assistant_message", "text": "B"},
        "timestamp": "t2",
        "seqStart": 2, "seqEnd": 2,
        "sourceSeqRanges": [{"startSeq": 2, "endSeq": 2}],
        "collapsed": [],
    });

    // Absent key (TS undefined): falsy spread, previous metrics survive.
    let merged = merge_assistant_entries(&previous, &base_entry);
    assert_eq!(merged["turnMetrics"], json!([{"kind": "old"}]));

    // Present but null (TS null): also falsy, previous metrics survive.
    let mut entry_null_metrics = base_entry.clone();
    entry_null_metrics["turnMetrics"] = json!(null);
    let merged = merge_assistant_entries(&previous, &entry_null_metrics);
    assert_eq!(merged["turnMetrics"], json!([{"kind": "old"}]));

    // Neither side has metrics: still absent.
    let previous_no_metrics = json!({
        "item": {"type": "assistant_message", "text": "A"},
        "timestamp": "t1",
        "seqStart": 1, "seqEnd": 1,
        "sourceSeqRanges": [{"startSeq": 1, "endSeq": 1}],
        "collapsed": [],
    });
    let merged = merge_assistant_entries(&previous_no_metrics, &base_entry);
    assert!(merged.get("turnMetrics").is_none());
}

#[test]
fn collapsed_kinds_union_in_set_order_with_assistant_merge_last() {
    let previous = json!({
        "item": {"type": "assistant_message", "text": "A"},
        "timestamp": "t1",
        "seqStart": 1, "seqEnd": 1,
        "sourceSeqRanges": [{"startSeq": 1, "endSeq": 1}],
        "collapsed": ["reasoning_merge", "assistant_merge"],
    });
    let entry = json!({
        "item": {"type": "assistant_message", "text": "B"},
        "timestamp": "t2",
        "seqStart": 2, "seqEnd": 2,
        "sourceSeqRanges": [{"startSeq": 2, "endSeq": 2}],
        "collapsed": ["tool_lifecycle"],
    });
    let merged = merge_assistant_entries(&previous, &entry);
    // Set order: previous kinds, then new incoming kinds, then
    // "assistant_merge" (already present, so it keeps its earlier position).
    assert_eq!(
        merged["collapsed"],
        json!(["reasoning_merge", "assistant_merge", "tool_lifecycle"])
    );
}

#[test]
fn seq_end_is_max_and_seq_ranges_coalesce_across_multiple_incoming_ranges() {
    // Previous entry already spans a wide projected range (a tool lifecycle
    // update landed mid-message); its seqEnd is not the last seq covered.
    let previous = json!({
        "item": {"type": "assistant_message", "text": "A"},
        "timestamp": "t1",
        "seqStart": 1, "seqEnd": 10,
        "sourceSeqRanges": [{"startSeq": 1, "endSeq": 1}, {"startSeq": 9, "endSeq": 10}],
        "collapsed": [],
    });
    let entry = json!({
        "item": {"type": "assistant_message", "text": "B"},
        "timestamp": "t2",
        "seqStart": 2, "seqEnd": 2,
        "sourceSeqRanges": [{"startSeq": 2, "endSeq": 2}, {"startSeq": 11, "endSeq": 11}],
        "collapsed": [],
    });
    let merged = merge_assistant_entries(&previous, &entry);
    assert_eq!(merged["seqEnd"], json!(10));
    // Seqs are appended in order onto the trailing range only: 2 starts a new
    // range after {1,1}... appends hit the LAST range {9,10}, so 2 extends
    // nothing (2 <= 10+1 → endSeq stays 10) and 11 coalesces onto {9,10}.
    assert_eq!(
        merged["sourceSeqRanges"],
        json!([{"startSeq": 1, "endSeq": 1}, {"startSeq": 9, "endSeq": 11}])
    );
}

#[test]
fn reassimilation_of_an_earlier_seq_never_shrinks_a_range() {
    // appendSeqToRanges takes max(endSeq, seq): replaying an old seq into the
    // trailing range leaves its end untouched.
    let previous = json!({
        "item": {"type": "assistant_message", "text": "A"},
        "timestamp": "t1",
        "seqStart": 1, "seqEnd": 3,
        "sourceSeqRanges": [{"startSeq": 1, "endSeq": 3}],
        "collapsed": ["assistant_merge"],
    });
    let entry = json!({
        "item": {"type": "assistant_message", "text": "B"},
        "timestamp": "t2",
        "seqStart": 2, "seqEnd": 2,
        "sourceSeqRanges": [{"startSeq": 2, "endSeq": 2}],
        "collapsed": [],
    });
    let merged = merge_assistant_entries(&previous, &entry);
    assert_eq!(
        merged["sourceSeqRanges"],
        json!([{"startSeq": 1, "endSeq": 3}])
    );
    assert_eq!(merged["collapsed"], json!(["assistant_merge"]));
}

#[test]
fn empty_previous_ranges_start_from_the_incoming_coverage() {
    let previous = json!({
        "item": {"type": "assistant_message", "text": "A"},
        "timestamp": "t1",
        "seqStart": 4, "seqEnd": 4,
        "sourceSeqRanges": [],
        "collapsed": [],
    });
    let entry = json!({
        "item": {"type": "assistant_message", "text": "B"},
        "timestamp": "t2",
        "seqStart": 5, "seqEnd": 6,
        "sourceSeqRanges": [{"startSeq": 5, "endSeq": 6}],
        "collapsed": [],
    });
    let merged = merge_assistant_entries(&previous, &entry);
    assert_eq!(
        merged["sourceSeqRanges"],
        json!([{"startSeq": 5, "endSeq": 6}])
    );
}

#[test]
fn full_merge_vector() {
    // End-to-end shape of mergeAssistantEntries over projected entries.
    let previous = json!({
        "item": {"type": "assistant_message", "text": "The answer ", "messageId": "m1"},
        "provider": "claude",
        "turnId": "turn-7",
        "providerMessageId": "pm-7",
        "timestamp": "2026-02-13T00:00:00.000Z",
        "seqStart": 1, "seqEnd": 2,
        "sourceSeqRanges": [{"startSeq": 1, "endSeq": 2}],
        "collapsed": ["assistant_merge"],
    });
    let entry = json!({
        "item": {"type": "assistant_message", "text": "is 42", "messageId": "m1"},
        "provider": "claude",
        "turnId": "turn-7",
        "timestamp": "2026-02-13T00:00:00.300Z",
        "seqStart": 3, "seqEnd": 3,
        "sourceSeqRanges": [{"startSeq": 3, "endSeq": 3}],
        "collapsed": [],
        "turnMetrics": [{"inputTokens": 10, "outputTokens": 3}],
    });
    let merged = merge_assistant_entries(&previous, &entry);
    assert_eq!(
        merged,
        json!({
            "item": {"type": "assistant_message", "text": "The answer is 42", "messageId": "m1"},
            "provider": "claude",
            "turnId": "turn-7",
            "providerMessageId": "pm-7",
            "timestamp": "2026-02-13T00:00:00.300Z",
            "seqStart": 1, "seqEnd": 3,
            "sourceSeqRanges": [{"startSeq": 1, "endSeq": 3}],
            "collapsed": ["assistant_merge"],
            "turnMetrics": [{"inputTokens": 10, "outputTokens": 3}],
        })
    );
}
