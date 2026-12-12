//! Pure window/reset/gap core of `packages/server/src/server/agent/timeline/internal/fetch-page.ts`.
//! TS keeps `selectPage` (projection backend) and `limitAgentTimelineItemContent`.

use serde_json::{json, Value};

const DEFAULT_LIMIT: i64 = 200;

pub fn compute_fetch_page(history: &Value, options: &Value, selection: &Value) -> Value {
    let epoch = history.get("epoch").and_then(Value::as_str).unwrap_or("");
    let min_seq = history.get("minSeq").and_then(Value::as_i64).unwrap_or(0);
    let next_seq = history.get("nextSeq").and_then(Value::as_i64).unwrap_or(0);
    let retirement_count = history
        .get("retirementCount")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let active_segment_start_seq = history
        .get("activeSegmentStartSeq")
        .and_then(Value::as_i64)
        .unwrap_or(0);

    let direction = match options.get("direction").and_then(Value::as_str) {
        Some(d) if !d.is_empty() => d.to_string(),
        _ => "tail".to_string(),
    };
    let cursor = options.get("cursor");
    let has_rows = min_seq != 0;
    let max_seq = next_seq - 1;

    let stale_cursor = match cursor {
        Some(c) if !c.is_null() && c.is_object() => {
            let cur_epoch = c.get("epoch").and_then(Value::as_str).unwrap_or("");
            if cur_epoch != epoch {
                true
            } else if let Some(rc) = c.get("retirementCount").and_then(Value::as_i64) {
                rc != retirement_count
            } else {
                false
            }
        }
        _ => false,
    };

    let gap = if !stale_cursor && direction == "after" {
        match cursor.filter(|c| c.is_object()) {
            Some(c) => {
                let seq = c.get("seq").and_then(Value::as_i64).unwrap_or(0);
                (has_rows && seq < min_seq - 1) || seq > max_seq
            }
            None => false,
        }
    } else {
        false
    };

    let reset = stale_cursor || gap;
    let effective_direction = if reset {
        "tail".to_string()
    } else {
        direction.clone()
    };
    let limit = options
        .get("limit")
        .and_then(Value::as_i64)
        .unwrap_or(DEFAULT_LIMIT);

    let cursor_seq = cursor
        .filter(|c| c.is_object())
        .and_then(|c| c.get("seq").cloned())
        .unwrap_or(Value::Null);

    let page_options = json!({
        "bounds": {"minSeq": min_seq, "maxSeq": max_seq, "nextSeq": next_seq},
        "direction": effective_direction,
        "cursorSeq": cursor_seq,
        "limit": limit,
        "wholeTurns": options.get("wholeTurns").cloned().unwrap_or(Value::Null),
    });

    // Selection is supplied by TS backend; Rust shapes the final result header.
    // Rows pass through untouched (TS applies limitAgentTimelineItemContent).
    let has_older = selection
        .get("hasOlder")
        .cloned()
        .unwrap_or(Value::Bool(false));
    let has_newer = selection
        .get("hasNewer")
        .cloned()
        .unwrap_or(Value::Bool(false));
    let start_seq = selection.get("startSeq").cloned().unwrap_or(Value::Null);
    let end_seq = selection.get("endSeq").cloned().unwrap_or(Value::Null);
    let rows = selection
        .get("entries")
        .cloned()
        .unwrap_or_else(|| selection.get("rows").cloned().unwrap_or_else(|| json!([])));
    let retirements = selection
        .get("retirements")
        .cloned()
        .unwrap_or_else(|| json!([]));

    json!({
        "epoch": epoch,
        "direction": direction,
        "reset": reset,
        "staleCursor": stale_cursor,
        "gap": gap,
        "window": {"minSeq": min_seq, "maxSeq": max_seq, "nextSeq": next_seq},
        "hasOlder": has_older,
        "hasNewer": has_newer,
        "startSeq": start_seq,
        "endSeq": end_seq,
        "rows": rows,
        "retirements": retirements,
        "retirementCount": retirement_count,
        "activeSegmentStartSeq": active_segment_start_seq,
        "pageOptions": page_options,
    })
}
