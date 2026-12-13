//! Port of `mergeAssistantEntries` (and its private helper `mergeSeqRanges`)
//! from `packages/agent-activity/src/timeline-projection.ts`.
//!
//! The TS function folds a later assistant-message chunk into the projected
//! entry it continues: the chunk texts concatenate, the source seq coverage
//! merges, and the entry is marked collapsed as `"assistant_merge"`. The
//! surrounding machinery (`mergeAssistantChunks`,
//! `assistantContinuationIndex`, the stateful `TimelineProjection` class)
//! is ported in `timeline_projection.rs`.
//!
//! Entries are modeled as opaque JSON values, matching `source_row.rs` and
//! `tool_call_merge.rs`: the `TimelineProjectionEntry` / `AgentTimelineItem`
//! type invariants (both items are assistant messages) are not enforced. Only
//! the reads the merge makes are looked at: `item.text`, `item.messageId`,
//! `timestamp`, `seqStart`/`seqEnd`, `sourceSeqRanges`, `collapsed`, and the
//! truthiness of `turnMetrics`.
//!
//! Definedness/truthiness matches TS:
//! - The base entry is `{ ...previous }`, so previous-only fields (e.g.
//!   `provider`, `turnId`, `providerMessageId`, `seqStart`) survive. Only
//!   `item`, `timestamp`, `seqEnd`, `sourceSeqRanges`, `collapsed` are
//!   overwritten, plus `turnMetrics` when the incoming entry carries it.
//! - `item` is rebuilt from scratch: only `type`, the concatenated `text`,
//!   and (when the previous item's is truthy) `messageId` survive — a
//!   `messageId` present only on the incoming item is dropped.
//! - `collapsed` is the previous kinds, then the incoming kinds, then
//!   `"assistant_merge"`, deduplicated by first occurrence (JS `Set` order).
//! - `turnMetrics` is carried over only when truthy on the incoming entry:
//!   present-but-`null` in TS JSON keeps the previous entry's metrics.
//! - A JS `undefined` value serializes to an absent key, so "no key" here
//!   stands for TS `undefined`.

use serde_json::{Map, Value};

type JsonObject = Map<String, Value>;

/// Fold an assistant-message chunk `entry` into the entry it continues.
///
/// Mirrors `mergeAssistantEntries(previous, entry)` in timeline-projection.ts.
/// Both arguments must be projected timeline entries as JSON objects whose
/// `item.type` is `"assistant_message"`.
pub fn merge_assistant_entries(previous: &Value, entry: &Value) -> Value {
    let (Some(previous_obj), Some(entry_obj)) = (previous.as_object(), entry.as_object()) else {
        // Not an object: not a valid projected entry. Pass the incoming
        // value through rather than failing, mirroring the last-writer-wins
        // spread in `tool_call_merge.rs`.
        return entry.clone();
    };

    // `{ ...previous }`, then the fields the merge overwrites.
    let mut merged = previous_obj.clone();

    // item: fresh object, previous text + entry text; messageId only from previous.
    let mut item = JsonObject::new();
    item.insert(
        "type".to_string(),
        Value::String("assistant_message".to_string()),
    );
    let text = format!(
        "{}{}",
        item_text(&previous_obj["item"]),
        item_text(&entry_obj["item"])
    );
    item.insert("text".to_string(), Value::String(text));
    if let Some(message_id) = truthy_str(previous_obj["item"].get("messageId")) {
        item.insert(
            "messageId".to_string(),
            Value::String(message_id.to_string()),
        );
    }
    merged.insert("item".to_string(), Value::Object(item));

    // timestamp: the later chunk's.
    set_or_remove(&mut merged, "timestamp", entry_obj.get("timestamp"));

    // seqEnd: max of the two ends (JS Math.max; missing reads as NaN, but the
    // TS type guarantees both are present numbers).
    let seq_end = match (
        seq_number(previous_obj.get("seqEnd")),
        seq_number(entry_obj.get("seqEnd")),
    ) {
        (Some(previous_end), Some(entry_end)) => Some(Value::Number({
            let previous_f = previous_end.as_f64().unwrap_or(f64::NEG_INFINITY);
            let entry_f = entry_end.as_f64().unwrap_or(f64::NEG_INFINITY);
            if entry_f > previous_f {
                entry_end
            } else {
                previous_end
            }
        })),
        (Some(end), None) | (None, Some(end)) => Some(Value::Number(end)),
        (None, None) => None,
    };
    match seq_end {
        Some(seq_end) => {
            merged.insert("seqEnd".to_string(), seq_end);
        }
        None => {
            merged.remove("seqEnd");
        }
    }

    // sourceSeqRanges: adjacency-coalesced union of both sides' coverage.
    let ranges = merge_seq_ranges(
        seq_ranges(previous_obj.get("sourceSeqRanges")),
        seq_ranges(entry_obj.get("sourceSeqRanges")),
    );
    merged.insert(
        "sourceSeqRanges".to_string(),
        Value::Array(
            ranges
                .into_iter()
                .map(|(start_seq, end_seq)| {
                    let mut range = JsonObject::new();
                    range.insert("startSeq".to_string(), Value::Number(start_seq.into()));
                    range.insert("endSeq".to_string(), Value::Number(end_seq.into()));
                    Value::Object(range)
                })
                .collect(),
        ),
    );

    // collapsed: previous kinds, then entry kinds, then "assistant_merge",
    // deduplicated keeping first occurrence (JS Set insertion order).
    let mut collapsed: Vec<String> = Vec::new();
    for kind in collapsed_kinds(previous_obj.get("collapsed"))
        .into_iter()
        .chain(collapsed_kinds(entry_obj.get("collapsed")))
        .chain(std::iter::once("assistant_merge".to_string()))
    {
        if !collapsed.contains(&kind) {
            collapsed.push(kind);
        }
    }
    merged.insert(
        "collapsed".to_string(),
        Value::Array(collapsed.into_iter().map(Value::String).collect()),
    );

    // turnMetrics: the turn's stats ride on its last row — the later chunk.
    // TS spreads `.(entry.turnMetrics ? { turnMetrics } : {})`, so a falsy
    // incoming value (absent/null/false/0/"") keeps the previous entry's.
    if is_truthy(entry_obj.get("turnMetrics")) {
        merged.insert("turnMetrics".to_string(), entry_obj["turnMetrics"].clone());
    }

    Value::Object(merged)
}

fn set_or_remove(map: &mut JsonObject, key: &str, value: Option<&Value>) {
    match value {
        Some(value) => {
            map.insert(key.to_string(), value.clone());
        }
        None => {
            map.remove(key);
        }
    }
}

/// `item.text` as a string; a missing/non-string text reads as empty, where
/// TS's template literal would print `undefined` — outside the TS type.
fn item_text(item: &Value) -> &str {
    item.get("text").and_then(Value::as_str).unwrap_or("")
}

/// Truthy string field: TS checks `previousAssistant.messageId` for truthiness,
/// so an empty string does not carry over.
fn truthy_str(value: Option<&Value>) -> Option<&str> {
    value.and_then(Value::as_str).filter(|s| !s.is_empty())
}

/// JS truthiness for JSON values: absent, `null`, `false`, `0`, and `""` are
/// falsy; everything else (including empty arrays/objects) is truthy.
fn is_truthy(value: Option<&Value>) -> bool {
    match value {
        None | Some(Value::Null) | Some(Value::Bool(false)) => false,
        Some(Value::Number(n)) => n.as_f64().is_some_and(|f| f != 0.0),
        Some(Value::String(s)) => !s.is_empty(),
        Some(_) => true,
    }
}

/// A seq field as a JSON number; anything else reads as absent.
fn seq_number(value: Option<&Value>) -> Option<serde_json::Number> {
    value.and_then(Value::as_number).cloned()
}

/// `sourceSeqRanges` as (startSeq, endSeq) pairs. Malformed ranges (non-object,
/// non-numeric bounds) are skipped; the TS type guarantees well-formed input.
fn seq_ranges(value: Option<&Value>) -> Vec<(i64, i64)> {
    let Some(ranges) = value.and_then(Value::as_array) else {
        return Vec::new();
    };
    ranges
        .iter()
        .filter_map(|range| {
            let start_seq = range.get("startSeq").and_then(Value::as_i64)?;
            let end_seq = range.get("endSeq").and_then(Value::as_i64)?;
            Some((start_seq, end_seq))
        })
        .collect()
}

/// `collapsed` kinds as strings; non-string entries are skipped.
fn collapsed_kinds(value: Option<&Value>) -> Vec<String> {
    let Some(kinds) = value.and_then(Value::as_array) else {
        return Vec::new();
    };
    kinds
        .iter()
        .filter_map(|kind| kind.as_str().map(str::to_string))
        .collect()
}

/// `mergeSeqRanges`: append every seq of every incoming range onto the existing
/// ranges, coalescing with the last range when the seq is at most one past its
/// end. Existing ranges are kept as-is (not re-sorted or re-coalesced).
fn merge_seq_ranges(existing: Vec<(i64, i64)>, incoming: Vec<(i64, i64)>) -> Vec<(i64, i64)> {
    // Closed form of appending every seq in each incoming range: a
    // contiguous range either coalesces with the last range (when its
    // start is at most one past that end) or becomes a new trailing
    // range. Per-seq iteration hung on huge/hostile ranges and
    // overflowed at i64::MAX.
    let mut merged = existing;
    for (start_seq, end_seq) in incoming {
        if start_seq > end_seq {
            continue;
        }
        match merged.last_mut() {
            Some(last) if start_seq <= last.1.saturating_add(1) => {
                last.1 = last.1.max(end_seq);
            }
            _ => merged.push((start_seq, end_seq)),
        }
    }
    merged
}

/// `appendSeqToRanges`: extend the last range to cover `seq` when it is at most
/// one past the range's end, otherwise start a new trailing range.
fn append_seq_to_ranges(ranges: &mut Vec<(i64, i64)>, seq: i64) {
    match ranges.last_mut() {
        None => ranges.push((seq, seq)),
        Some(last) if seq <= last.1.saturating_add(1) => {
            last.1 = last.1.max(seq);
        }
        Some(_) => ranges.push((seq, seq)),
    }
}

#[cfg(test)]
mod seq_range_tests {
    use super::merge_seq_ranges;

    #[test]
    fn huge_and_max_ranges_do_not_iterate_or_overflow() {
        assert_eq!(
            merge_seq_ranges(vec![], vec![(0, i64::MAX)]),
            vec![(0, i64::MAX)]
        );
        assert_eq!(
            merge_seq_ranges(vec![(0, i64::MAX - 1)], vec![(i64::MAX, i64::MAX)]),
            vec![(0, i64::MAX)]
        );
        // Inverted range is a no-op; existing ranges are not re-sorted.
        assert_eq!(
            merge_seq_ranges(vec![(10, 12), (0, 1)], vec![(5, 3), (20, 25)]),
            vec![(10, 12), (0, 1), (20, 25)]
        );
        // Adjacent coalesces, gap starts a new range.
        assert_eq!(
            merge_seq_ranges(vec![(0, 2)], vec![(3, 5), (9, 9)]),
            vec![(0, 5), (9, 9)]
        );
    }
}
