//! Port of the pure scan layer of
//! `packages/agent-activity/src/timeline-projection.ts`.
//!
//! Ported here: `projectTimelineRows` and its folds (`makeCanonicalEntries`,
//! `collapseByIdentity`/`mergeIdentityEntries`,
//! `mergeAssistantChunks`/`assistantContinuationIndex`, `mergeReasoningChunks`),
//! `foldTimelineRow`, `coalesceTimelineRetirements` (callback injected),
//! `continuesProjectedTurn`, `selectProjectedEntriesAfter`,
//! `selectTimelineWindowByProjectedLimit`, `selectItemsByProjectedLimit`, and
//! the stateful [`TimelineProjection`] class (the TS class at lines 408–873):
//! mutable `rows`/`identities`/`spans`/`sourceRanges`/`retirements` plus
//! `activeSegmentStartSeq`, driven through `append`/`retire`/`selectPage` and
//! the scalar queries. The class delegates to the pure folds above and to
//! `selectProjectedEntriesAfter` for its forward (`after`) pages. Every public
//! TS method is ported — none takes a callback, so nothing had to be skipped
//! at the napi boundary.
//!
//! Rows and entries are opaque JSON values, matching `source_row.rs`,
//! `tool_call_merge.rs`, and `assistant_entry_merge.rs`: type invariants of
//! `AgentTimelineRow`/`TimelineProjectionEntry` are not enforced, only the
//! fields each fold reads. Item identity (`timelineItemIdentity`) and the
//! turn-continuation helpers delegate to `crate::timeline_turn`, the
//! canonical port of `@agentcore/protocol/timeline-turn`.
//!
//! Definedness/truthiness matches TS (a JS `undefined` is an absent key in
//! JSON): `provider`/`turnId`/`providerMessageId`/`rejected`/`turnMetrics`
//! carry over only when truthy; `providerPromptText` when merely present;
//! `turnId` equality is strict (absent ≠ present-null). JS `Set` iteration
//! order for `collapsed` kinds is first-occurrence insertion order.

use serde_json::{Map, Value};
use std::collections::{HashMap, HashSet};

type JsonObject = Map<String, Value>;

// ---------------------------------------------------------------------------
// Canonical entries
// ---------------------------------------------------------------------------

/// `makeCanonicalEntries`: a row already carrying `seqStart` passes through
/// as a shallow copy; any other row gains projection metadata from its fields.
fn make_canonical_entries(rows: &[Value]) -> Vec<Value> {
    rows.iter().map(make_canonical_entry).collect()
}

fn make_canonical_entry(row: &Value) -> Value {
    let Some(row_obj) = row.as_object() else {
        return row.clone();
    };
    if row_obj.contains_key("seqStart") {
        return row.clone();
    }
    let mut entry = JsonObject::new();
    set_or_remove(&mut entry, "item", row_obj.get("item"));
    set_or_remove(&mut entry, "timestamp", row_obj.get("timestamp"));
    if is_truthy(row_obj.get("provider")) {
        entry.insert("provider".to_string(), row_obj["provider"].clone());
    }
    if is_truthy(row_obj.get("turnId")) {
        entry.insert("turnId".to_string(), row_obj["turnId"].clone());
    }
    if is_truthy(row_obj.get("providerMessageId")) {
        entry.insert(
            "providerMessageId".to_string(),
            row_obj["providerMessageId"].clone(),
        );
    }
    // `providerPromptText !== undefined`: present (even `""`/`null`) is kept.
    if let Some(text) = row_obj.get("providerPromptText") {
        entry.insert("providerPromptText".to_string(), text.clone());
    }
    if is_truthy(row_obj.get("rejected")) {
        entry.insert("rejected".to_string(), Value::Bool(true));
    }
    if is_truthy(row_obj.get("turnMetrics")) {
        entry.insert("turnMetrics".to_string(), row_obj["turnMetrics"].clone());
    }
    if let Some(seq) = row_obj.get("seq") {
        entry.insert("seqStart".to_string(), seq.clone());
        entry.insert("seqEnd".to_string(), seq.clone());
        let mut range = JsonObject::new();
        range.insert("startSeq".to_string(), seq.clone());
        range.insert("endSeq".to_string(), seq.clone());
        entry.insert(
            "sourceSeqRanges".to_string(),
            Value::Array(vec![Value::Object(range)]),
        );
    } else {
        entry.insert("sourceSeqRanges".to_string(), Value::Array(vec![]));
    }
    entry.insert("collapsed".to_string(), Value::Array(vec![]));
    Value::Object(entry)
}

// ---------------------------------------------------------------------------
// Identity collapse
// ---------------------------------------------------------------------------

/// `mergeIdentityMetadata`: coalesced coverage plus the collapse kind appended
/// when the existing entry does not already carry it.
fn merge_identity_metadata(
    existing: &Value,
    entry: &Value,
    collapse_kind: &str,
) -> (Vec<(i64, i64)>, Vec<String>) {
    let ranges = merge_seq_ranges(seq_ranges_of(existing), seq_ranges_of(entry));
    let mut collapsed = collapsed_kinds(existing.get("collapsed"));
    if !collapsed.iter().any(|kind| kind == collapse_kind) {
        collapsed.push(collapse_kind.to_string());
    }
    (ranges, collapsed)
}

/// `mergeIdentityEntries`: fold a same-identity update into the entry it
/// follows, or `None` when the pair does not merge (the scan then starts a
/// new row and re-anchors the identity there).
fn merge_identity_entries(existing: &Value, entry: &Value) -> Option<Value> {
    let (Some(existing_obj), Some(entry_obj)) = (existing.as_object(), entry.as_object()) else {
        return None;
    };
    match entry_obj["item"].get("type").and_then(Value::as_str) {
        Some("tool_call") => {
            if existing_obj["item"].get("type").and_then(Value::as_str) != Some("tool_call")
                || existing_obj.get("turnId") != entry_obj.get("turnId")
            {
                return None;
            }
            let mut merged = existing_obj.clone();
            merged.insert(
                "item".to_string(),
                crate::tool_call_merge::merge_tool_call_items(
                    &existing_obj["item"],
                    &entry_obj["item"],
                ),
            );
            set_or_remove(&mut merged, "timestamp", entry_obj.get("timestamp"));
            set_or_remove(&mut merged, "seqEnd", max_seq_end(existing_obj, entry_obj));
            if is_truthy(entry_obj.get("turnMetrics")) {
                merged.insert("turnMetrics".to_string(), entry_obj["turnMetrics"].clone());
            }
            let (ranges, collapsed) = merge_identity_metadata(existing, entry, "tool_lifecycle");
            insert_ranges(&mut merged, ranges);
            insert_collapsed(&mut merged, collapsed);
            Some(Value::Object(merged))
        }
        Some("plugin") => {
            if existing_obj["item"].get("type").and_then(Value::as_str) != Some("plugin") {
                return None;
            }
            // `{ ...entry, seqStart: existing.seqStart, ...metadata }`: the
            // later plugin row wins wholesale except for the anchor seq.
            let mut merged = entry_obj.clone();
            set_or_remove(&mut merged, "seqStart", existing_obj.get("seqStart"));
            let (ranges, collapsed) = merge_identity_metadata(existing, entry, "identity");
            insert_ranges(&mut merged, ranges);
            insert_collapsed(&mut merged, collapsed);
            Some(Value::Object(merged))
        }
        _ => None,
    }
}

/// `collapseByIdentity`: later updates land on the first entry carrying their
/// identity, wherever it sits in display order.
fn collapse_by_identity(entries: Vec<Value>) -> Vec<Value> {
    let mut output: Vec<Value> = Vec::new();
    let mut index_by_identity: HashMap<String, usize> = HashMap::new();
    for entry in entries {
        let Some(identity) = crate::timeline_identity::timeline_item_identity(&entry["item"])
        else {
            output.push(entry);
            continue;
        };
        match index_by_identity.get(&identity) {
            None => {
                index_by_identity.insert(identity, output.len());
                output.push(entry);
            }
            Some(&index) => {
                let merged = merge_identity_entries(&output[index], &entry);
                match merged {
                    Some(merged) => output[index] = merged,
                    None => {
                        index_by_identity.insert(identity, output.len());
                        output.push(entry);
                    }
                }
            }
        }
    }
    output
}

// ---------------------------------------------------------------------------
// Reasoning merge
// ---------------------------------------------------------------------------

/// `mergeReasoningChunks`: adjacent reasoning chunks (seq-contiguous, same
/// turn) concatenate into the previous entry.
fn merge_reasoning_chunks(entries: Vec<Value>) -> Vec<Value> {
    let mut output: Vec<Value> = Vec::new();
    for entry in entries {
        let should_merge = match output.last() {
            Some(previous) => {
                let seq_contiguous =
                    match (seq_i64(previous, "seqEnd"), seq_i64(&entry, "seqStart")) {
                        (Some(prev_end), Some(entry_start)) => {
                            prev_end.checked_add(1) == Some(entry_start)
                        }
                        _ => false,
                    };
                item_type(previous) == Some("reasoning")
                    && item_type(&entry) == Some("reasoning")
                    && seq_contiguous
                    && previous.get("turnId") == entry.get("turnId")
            }
            None => false,
        };
        if !should_merge {
            output.push(entry);
            continue;
        }
        let previous = output.pop().expect("checked above");
        let mut merged = previous.as_object().cloned().unwrap_or_default();
        let text = format!(
            "{}{}",
            item_text(&previous["item"]),
            item_text(&entry["item"])
        );
        let mut item = JsonObject::new();
        item.insert("type".to_string(), Value::String("reasoning".to_string()));
        item.insert("text".to_string(), Value::String(text));
        merged.insert("item".to_string(), Value::Object(item));
        set_or_remove(&mut merged, "timestamp", entry.get("timestamp"));
        // TS takes the later seqEnd verbatim (no max).
        set_or_remove(&mut merged, "seqEnd", entry.get("seqEnd"));
        let ranges = merge_seq_ranges(seq_ranges_of(&previous), seq_ranges_of(&entry));
        insert_ranges(&mut merged, ranges);
        let mut collapsed = union_kinds(
            collapsed_kinds(previous.get("collapsed")),
            collapsed_kinds(entry.get("collapsed")),
        );
        push_kind(&mut collapsed, "reasoning_merge");
        insert_collapsed(&mut merged, collapsed);
        output.push(Value::Object(merged));
    }
    output
}

// ---------------------------------------------------------------------------
// Assistant merge scan
// ---------------------------------------------------------------------------

/// `continuesAssistantMessage` (assistant-message.ts) over entry JSON.
fn continues_assistant_message(previous: &Value, next: &Value) -> bool {
    item_type(previous) == Some("assistant_message")
        && item_type(next) == Some("assistant_message")
        && previous.get("turnId") == next.get("turnId")
        && match next["item"].get("messageId") {
            None => true,
            Some(message_id) => previous["item"].get("messageId") == Some(message_id),
        }
}

/// `assistantContinuationIndex`: the index of the row `entry` continues, or
/// `None` when it starts a new row. Skips trailing user rows only when the
/// chunk carries a provider message id, and only merges across a seq gap the
/// skipped rows fully cover.
fn assistant_continuation_index(rows: &[Value], entry: &Value) -> Option<usize> {
    if item_type(entry) != Some("assistant_message") {
        return None;
    }
    let mut index = rows.len() as i64 - 1;
    let mut covered_through: Option<i64> = if index >= 0 {
        seq_i64(&rows[index as usize], "seqEnd")
    } else {
        None
    };
    // ponytail: TS floors coveredThrough at -Infinity; a row missing seqEnd
    // outside the type guarantee leaves it unset here instead of comparing
    // against -inf (same None outcome after the checks below).
    while index >= 0 && item_type(&rows[index as usize]) == Some("user_message") {
        index -= 1;
        if index >= 0 {
            if let Some(seq_end) = seq_i64(&rows[index as usize], "seqEnd") {
                covered_through = Some(match covered_through {
                    None => seq_end,
                    Some(covered) => covered.max(seq_end),
                });
            }
        }
    }
    if index < 0 {
        return None;
    }
    let index = index as usize;
    let previous = &rows[index];
    if !continues_assistant_message(previous, entry) {
        return None;
    }
    let skips_user_rows = index < rows.len() - 1;
    if skips_user_rows && entry["item"].get("messageId").is_none() {
        return None;
    }
    let covered = covered_through?;
    let entry_start = seq_i64(entry, "seqStart")?;
    (covered.checked_add(1) == Some(entry_start)).then_some(index)
}

/// `mergeAssistantChunks`: fold each assistant chunk into the row it
/// continues (possibly behind trailing user rows), else append it.
fn merge_assistant_chunks(entries: Vec<Value>) -> Vec<Value> {
    let mut output: Vec<Value> = Vec::new();
    for entry in entries {
        match assistant_continuation_index(&output, &entry) {
            None => output.push(entry),
            Some(index) => {
                let merged =
                    crate::assistant_entry_merge::merge_assistant_entries(&output[index], &entry);
                output[index] = merged;
            }
        }
    }
    output
}

// ---------------------------------------------------------------------------
// Exported pure selectors
// ---------------------------------------------------------------------------

/// `projectTimelineRows({ rows, mode })`. Canonical mode returns the
/// canonical entries untouched; projected mode runs identity collapse, then
/// the assistant scan, then the reasoning scan.
pub fn project_timeline_rows(rows: &[Value], mode: &str) -> Vec<Value> {
    let canonical = make_canonical_entries(rows);
    if mode == "canonical" {
        return canonical;
    }
    let tool_collapsed = collapse_by_identity(canonical);
    let assistant_merged = merge_assistant_chunks(tool_collapsed);
    merge_reasoning_chunks(assistant_merged)
}

/// `foldTimelineRow`: how one new source row lands — updating its identity
/// row, continuing the last row, or becoming a new row. The returned row
/// carries `seq = seqEnd` (its latest source event, not the display anchor).
pub fn fold_timeline_row(
    row: &Value,
    identity_row: Option<&Value>,
    last_row: Option<&Value>,
) -> Value {
    let entry = make_canonical_entries(std::slice::from_ref(row))
        .into_iter()
        .next()
        .unwrap_or_else(|| row.clone());
    if let Some(identity_row) = identity_row {
        if let Some(merged) = merge_identity_entries(identity_row, &entry) {
            return fold_result("identity", &merged);
        }
    }
    let adjacent: Vec<Value> = match last_row {
        Some(previous) => merge_reasoning_chunks(merge_assistant_chunks(vec![
            previous.clone(),
            entry.clone(),
        ])),
        None => vec![entry.clone()],
    };
    if last_row.is_some() && adjacent.len() == 1 {
        return fold_result("adjacent", &adjacent[0]);
    }
    fold_result("new", &entry)
}

/// By-value [`make_canonical_entry`]: fields move into the
/// entry instead of deep-cloning (the migration seed path owns
/// its source rows, so cloning each item just to drop the
/// source was a full extra copy of the history). Same field
/// selection and insertion order as the borrowed version.
fn make_canonical_entry_owned(row: Value) -> Value {
    let Value::Object(obj) = row else {
        return row;
    };
    if obj.contains_key("seqStart") {
        return Value::Object(obj);
    }
    let (mut item, mut timestamp, mut provider, mut turn_id) = (None, None, None, None);
    let (mut provider_message_id, mut provider_prompt_text) = (None, None);
    let (mut rejected, mut turn_metrics, mut seq) = (None, None, None);
    for (key, value) in obj {
        match key.as_str() {
            "item" => item = Some(value),
            "timestamp" => timestamp = Some(value),
            "provider" => provider = Some(value),
            "turnId" => turn_id = Some(value),
            "providerMessageId" => provider_message_id = Some(value),
            "providerPromptText" => provider_prompt_text = Some(value),
            "rejected" => rejected = Some(value),
            "turnMetrics" => turn_metrics = Some(value),
            "seq" => seq = Some(value),
            _ => {}
        }
    }
    let mut entry = JsonObject::new();
    if let Some(item) = item {
        entry.insert("item".to_string(), item);
    }
    if let Some(timestamp) = timestamp {
        entry.insert("timestamp".to_string(), timestamp);
    }
    if is_truthy(provider.as_ref()) {
        entry.insert("provider".to_string(), provider.expect("truthy"));
    }
    if is_truthy(turn_id.as_ref()) {
        entry.insert("turnId".to_string(), turn_id.expect("truthy"));
    }
    if is_truthy(provider_message_id.as_ref()) {
        entry.insert(
            "providerMessageId".to_string(),
            provider_message_id.expect("truthy"),
        );
    }
    if let Some(text) = provider_prompt_text {
        entry.insert("providerPromptText".to_string(), text);
    }
    if is_truthy(rejected.as_ref()) {
        entry.insert("rejected".to_string(), Value::Bool(true));
    }
    if is_truthy(turn_metrics.as_ref()) {
        entry.insert("turnMetrics".to_string(), turn_metrics.expect("truthy"));
    }
    if let Some(seq) = seq {
        entry.insert("seqStart".to_string(), seq.clone());
        entry.insert("seqEnd".to_string(), seq.clone());
        let mut range = JsonObject::new();
        range.insert("startSeq".to_string(), seq.clone());
        range.insert("endSeq".to_string(), seq);
        entry.insert(
            "sourceSeqRanges".to_string(),
            Value::Array(vec![Value::Object(range)]),
        );
    } else {
        entry.insert("sourceSeqRanges".to_string(), Value::Array(vec![]));
    }
    entry.insert("collapsed".to_string(), Value::Array(vec![]));
    Value::Object(entry)
}

/// By-value [`fold_timeline_row`]: consumes the source row and
/// returns `(kind, row)` directly instead of wrapping the row
/// in a `{kind, row}` object that the caller then clones back
/// out. The adjacent-merge probe only clones when the pair
/// could merge at all (assistant/assistant or
/// reasoning/reasoning — the only pairs either chunk merge
/// joins); every other row moves through untouched.
pub fn fold_timeline_row_owned(
    row: Value,
    identity_row: Option<&Value>,
    last_row: Option<&Value>,
) -> (&'static str, Value) {
    let entry = make_canonical_entry_owned(row);
    if let Some(identity_row) = identity_row {
        if let Some(merged) = merge_identity_entries(identity_row, &entry) {
            return ("identity", stamp_seq(merged));
        }
    }
    if let Some(previous) = last_row {
        let could_merge = matches!(
            (item_type(previous), item_type(&entry)),
            (Some("assistant_message"), Some("assistant_message"))
                | (Some("reasoning"), Some("reasoning"))
        );
        if could_merge {
            let adjacent = merge_reasoning_chunks(merge_assistant_chunks(vec![
                previous.clone(),
                entry.clone(),
            ]));
            if adjacent.len() == 1 {
                let merged = adjacent.into_iter().next().expect("len checked");
                return ("adjacent", stamp_seq(merged));
            }
        }
    }
    ("new", stamp_seq(entry))
}

/// `{ ...row, seq: row.seqEnd }` on an owned row.
fn stamp_seq(row: Value) -> Value {
    let mut row = match row {
        Value::Object(obj) => obj,
        _ => JsonObject::new(),
    };
    let seq_end = row.get("seqEnd").cloned();
    set_or_remove(&mut row, "seq", seq_end.as_ref());
    Value::Object(row)
}

fn fold_result(kind: &str, row: &Value) -> Value {
    // `{ ...merged, seq: merged.seqEnd }`: seq is overwritten even when the
    // merged entry already carried one.
    let mut row = row.as_object().cloned().unwrap_or_default();
    let seq_end = row.get("seqEnd").cloned();
    set_or_remove(&mut row, "seq", seq_end.as_ref());
    let mut result = JsonObject::new();
    result.insert("kind".to_string(), Value::String(kind.to_string()));
    result.insert("row".to_string(), Value::Object(row));
    Value::Object(result)
}

/// `coalesceTimelineRetirements`: merge neighbouring retirements that no
/// active row separates. `has_active_anchor_in(start, end)` reports whether
/// an active row is anchored in `[start, end)`; injected because the stateful
/// class computes it from its row index. The napi binding passes the sorted
/// active anchor seqStarts and answers the predicate with a binary search.
pub fn coalesce_timeline_retirements(
    retirements: &[Value],
    has_active_anchor_in: &dyn Fn(i64, i64) -> bool,
) -> Vec<Value> {
    let mut coalesced: Vec<Value> = Vec::new();
    for retirement in retirements {
        let previous = coalesced.last().and_then(|r| {
            let prev_seq = seq_i64(r, "seq")?;
            let prev_from = seq_i64(r, "retireFromSeq")?;
            let from = seq_i64(retirement, "retireFromSeq")?;
            Some((prev_seq, prev_from, from))
        });
        if let Some((prev_seq, prev_from, from)) = previous {
            if !has_active_anchor_in(prev_seq, from) {
                let mut merged = retirement.as_object().cloned().unwrap_or_default();
                merged.insert("seq".to_string(), retirement["seq"].clone());
                merged.insert(
                    "retireFromSeq".to_string(),
                    Value::Number(prev_from.min(from).into()),
                );
                *coalesced.last_mut().expect("checked above") = Value::Object(merged);
                continue;
            }
        }
        coalesced.push(retirement.clone());
    }
    coalesced
}

/// `continuesProjectedTurn(previous, next)`.
pub fn continues_projected_turn(previous: &Value, next: &Value) -> bool {
    match (previous.get("turnId"), next.get("turnId")) {
        (Some(prev_id), Some(next_id)) => prev_id == next_id,
        _ => !crate::timeline_turn::is_timeline_turn_trigger_item(&next["item"]),
    }
}

/// `firstSourceSeqInRange`: first covered seq of `entry` inside
/// `[start_seq, end_seq]`, scanning its source ranges in order.
fn first_source_seq_in_range(entry: &Value, start_seq: i64, end_seq: i64) -> Option<i64> {
    for (range_start, range_end) in seq_ranges_of(entry) {
        let first = range_start.max(start_seq);
        if first <= range_end.min(end_seq) {
            return Some(first);
        }
    }
    None
}

/// `selectProjectedEntriesAfter`: pick up to `limit` entries (`0` = all)
/// whose coverage reaches into `[start_seq, max_seq]`, ordered by first
/// covered seq then original position, returned in original order. `end_seq`
/// advances only through contiguously covered seqs (selected ranges plus
/// `covered` seqs that have no active row); a gap stops the cursor.
pub fn select_projected_entries_after(
    entries: &[Value],
    covered: &[Value],
    start_seq: i64,
    max_seq: i64,
    limit: i64,
) -> Value {
    let mut candidates: Vec<(i64, usize, Value)> = entries
        .iter()
        .enumerate()
        .filter_map(|(index, entry)| {
            let first = first_source_seq_in_range(entry, start_seq, max_seq)?;
            Some((first, index, entry.clone()))
        })
        .collect();
    candidates.sort_by_key(|(first, index, _)| (*first, *index));
    let selected: Vec<(i64, usize, Value)> = if limit == 0 {
        candidates
    } else {
        candidates.into_iter().take(limit.max(0) as usize).collect()
    };
    let mut by_index = selected;
    by_index.sort_by_key(|(_, index, _)| *index);
    let selected_entries: Vec<Value> = by_index.into_iter().map(|(_, _, e)| e).collect();

    let mut result = JsonObject::new();
    result.insert(
        "entries".to_string(),
        Value::Array(selected_entries.clone()),
    );
    if selected_entries.is_empty() && covered.is_empty() {
        result.insert("endSeq".to_string(), Value::Null);
        return Value::Object(result);
    }

    let mut ranges: Vec<(i64, i64)> = selected_entries.iter().flat_map(seq_ranges_of).collect();
    ranges.extend(covered.iter().flat_map(|range| {
        let start = seq_i64(range, "startSeq")?;
        let end = seq_i64(range, "endSeq")?;
        Some((start, end))
    }));
    ranges.sort();

    let mut end_seq = start_seq - 1;
    for (range_start, range_end) in ranges {
        if range_end <= end_seq {
            continue;
        }
        if range_start > end_seq + 1 {
            break;
        }
        end_seq = range_end.min(max_seq);
    }
    result.insert(
        "endSeq".to_string(),
        if end_seq >= start_seq {
            Value::Number(end_seq.into())
        } else {
            Value::Null
        },
    );
    Value::Object(result)
}

/// `selectTimelineWindowByProjectedLimit`: take a projected-count window
/// (`tail`/`before` from the end, `after` from the start, `0`/oversized = all),
/// expand it to every projected entry overlapping its seq bounds (tool
/// lifecycle collapse makes `seqEnd` non-monotonic), and map the bounds back
/// to the canonical rows they cover.
pub fn select_timeline_window_by_projected_limit(
    rows: &[Value],
    direction: &str,
    limit: i64,
) -> Value {
    let limit = limit.max(0) as usize;
    let projected_all = project_timeline_rows(rows, "projected");
    if projected_all.is_empty() {
        return empty_window();
    }

    let mut selected: Vec<Value> = if limit == 0 || limit >= projected_all.len() {
        projected_all.clone()
    } else if direction == "after" {
        projected_all[..limit].to_vec()
    } else {
        projected_all[projected_all.len() - limit..].to_vec()
    };
    if selected.is_empty() {
        return empty_window();
    }

    let (mut min_seq, mut max_seq) = window_bounds(&selected);
    let mut expanded = std::mem::take(&mut selected);
    for _ in 0..(projected_all.len() + 1) {
        let overlapping: Vec<Value> = projected_all
            .iter()
            .filter(|entry| {
                matches!(
                    (seq_i64(entry, "seqStart"), seq_i64(entry, "seqEnd")),
                    (Some(start), Some(end)) if start <= max_seq && end >= min_seq
                )
            })
            .cloned()
            .collect();
        let (next_min, next_max) = window_bounds(&overlapping);
        let stable =
            overlapping.len() == expanded.len() && next_min == min_seq && next_max == max_seq;
        expanded = overlapping;
        min_seq = next_min;
        max_seq = next_max;
        if stable {
            break;
        }
    }

    let selected_rows: Vec<Value> = rows
        .iter()
        .filter(|row| {
            matches!(
                seq_i64(row, "seq"),
                Some(seq) if seq >= min_seq && seq <= max_seq
            )
        })
        .cloned()
        .collect();

    let mut result = JsonObject::new();
    result.insert("projectedEntries".to_string(), Value::Array(expanded));
    result.insert("selectedRows".to_string(), Value::Array(selected_rows));
    result.insert("minSeq".to_string(), finite_or_null(min_seq, i64::MAX));
    result.insert("maxSeq".to_string(), finite_or_null(max_seq, i64::MIN));
    Value::Object(result)
}

fn empty_window() -> Value {
    let mut result = JsonObject::new();
    result.insert("projectedEntries".to_string(), Value::Array(vec![]));
    result.insert("selectedRows".to_string(), Value::Array(vec![]));
    result.insert("minSeq".to_string(), Value::Null);
    result.insert("maxSeq".to_string(), Value::Null);
    Value::Object(result)
}

/// (min seqStart, max seqEnd) over `entries`; TS uses ±Infinity, represented
/// here by i64 extremes and converted back to `null` at the boundary.
fn window_bounds(entries: &[Value]) -> (i64, i64) {
    let mut min_seq = i64::MAX;
    let mut max_seq = i64::MIN;
    for entry in entries {
        if let Some(start) = seq_i64(entry, "seqStart") {
            min_seq = min_seq.min(start);
        }
        if let Some(end) = seq_i64(entry, "seqEnd") {
            max_seq = max_seq.max(end);
        }
    }
    (min_seq, max_seq)
}

fn finite_or_null(value: i64, infinity: i64) -> Value {
    if value == infinity {
        Value::Null
    } else {
        Value::Number(value.into())
    }
}

/// `selectItemsByProjectedLimit`: projected-count limit over a flat item
/// list; index position stands in for canonical seq (1-based).
pub fn select_items_by_projected_limit(items: &[Value], direction: &str, limit: i64) -> Value {
    let rows: Vec<Value> = items
        .iter()
        .enumerate()
        .map(|(index, item)| {
            let mut row = JsonObject::new();
            row.insert("seq".to_string(), Value::Number((index as i64 + 1).into()));
            row.insert("timestamp".to_string(), Value::String(String::new()));
            row.insert("item".to_string(), item.clone());
            Value::Object(row)
        })
        .collect();
    let projected_all = project_timeline_rows(&rows, "projected");
    let window = select_timeline_window_by_projected_limit(&rows, direction, limit);
    let selected_items: Vec<Value> = window["selectedRows"]
        .as_array()
        .map(|selected| {
            selected
                .iter()
                .filter_map(|row| row.get("item").cloned())
                .collect()
        })
        .unwrap_or_default();
    let shown_projected = window["projectedEntries"]
        .as_array()
        .map(Vec::len)
        .unwrap_or(0);

    let mut result = JsonObject::new();
    result.insert("items".to_string(), Value::Array(selected_items));
    result.insert(
        "totalProjected".to_string(),
        Value::Number(projected_all.len().into()),
    );
    result.insert(
        "shownProjected".to_string(),
        Value::Number(shown_projected.into()),
    );
    Value::Object(result)
}

// ---------------------------------------------------------------------------
// Shared field helpers (mirroring assistant_entry_merge.rs)
// ---------------------------------------------------------------------------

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

fn item_type(entry: &Value) -> Option<&str> {
    entry["item"].get("type").and_then(Value::as_str)
}

fn item_text(item: &Value) -> &str {
    item.get("text").and_then(Value::as_str).unwrap_or("")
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

fn seq_i64(obj: &Value, key: &str) -> Option<i64> {
    obj.get(key).and_then(Value::as_i64)
}

/// `Math.max(existing.seqEnd, entry.seqEnd)` as a cloned JSON number.
fn max_seq_end<'a>(existing: &'a JsonObject, entry: &'a JsonObject) -> Option<&'a Value> {
    let previous = existing.get("seqEnd");
    let incoming = entry.get("seqEnd");
    match (previous, incoming) {
        (Some(prev), Some(next)) => {
            let prev_f = prev.as_f64().unwrap_or(f64::NEG_INFINITY);
            let next_f = next.as_f64().unwrap_or(f64::NEG_INFINITY);
            Some(if next_f > prev_f { next } else { prev })
        }
        (Some(prev), None) => Some(prev),
        (None, Some(next)) => Some(next),
        (None, None) => None,
    }
}

fn seq_ranges_of(entry: &Value) -> Vec<(i64, i64)> {
    let Some(ranges) = entry.get("sourceSeqRanges").and_then(Value::as_array) else {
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

fn insert_ranges(obj: &mut JsonObject, ranges: Vec<(i64, i64)>) {
    obj.insert(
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
}

fn collapsed_kinds(value: Option<&Value>) -> Vec<String> {
    let Some(kinds) = value.and_then(Value::as_array) else {
        return Vec::new();
    };
    kinds
        .iter()
        .filter_map(|kind| kind.as_str().map(str::to_string))
        .collect()
}

fn insert_collapsed(obj: &mut JsonObject, kinds: Vec<String>) {
    obj.insert(
        "collapsed".to_string(),
        Value::Array(kinds.into_iter().map(Value::String).collect()),
    );
}

/// Set union preserving first-occurrence order (JS `Set` spread order).
fn union_kinds(first: Vec<String>, second: Vec<String>) -> Vec<String> {
    let mut out = first;
    for kind in second {
        push_kind(&mut out, &kind);
    }
    out
}

fn push_kind(kinds: &mut Vec<String>, kind: &str) {
    if !kinds.iter().any(|existing| existing == kind) {
        kinds.push(kind.to_string());
    }
}

/// `mergeSeqRanges`: append every seq of every incoming range onto the
/// existing ranges, coalescing with the last range when the seq is at most
/// one past its end.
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

// ---------------------------------------------------------------------------
// TimelineProjection class (stateful owner)
// ---------------------------------------------------------------------------

/// One source-coverage span: rows `[start, ..]` cover source seqs up to
/// `end_seq` contiguously in display order. A tail starting inside a span
/// must include its first anchor to cover interleaved lifecycle updates.
#[derive(Clone, Debug, PartialEq)]
struct ProjectionSpan {
    start: usize,
    end_seq: i64,
}

/// One entry of the per-seq source coverage log. `row_index` -1 marks seqs
/// covered without an active row: seqs a rewind retired, and each
/// retirement's own seq. Forward pages advance through them.
#[derive(Clone, Debug, PartialEq)]
struct SourceRange {
    start_seq: i64,
    end_seq: i64,
    row_index: i64,
}

/// Stateful owner of projected state; source events are consumed, never
/// retained. Rows and entries stay opaque JSON values (see module docs).
///
/// `identities` mirrors the TS `Map` (first insertion wins; entries are
/// deleted by `resetProviderSegment`/`retire`, never replaced) as a
/// `HashMap`, and the retired keys are `HashSet`s: identity lookup and
/// `is_retired` were linear scans over every live/retired identity on
/// each append, quadratic over a long timeline. Both deletions are
/// order-independent, so no insertion order needs preserving.
pub struct TimelineProjection {
    rows: Vec<Value>,
    identities: HashMap<String, usize>,
    spans: Vec<ProjectionSpan>,
    source_ranges: Vec<SourceRange>,
    retirements: Vec<Value>,
    retired_identities: HashSet<String>,
    retired_turn_ids: HashSet<String>,
    active_segment_start_seq: i64,
}

impl TimelineProjection {
    fn empty() -> Self {
        Self {
            rows: Vec::new(),
            identities: HashMap::new(),
            spans: Vec::new(),
            source_ranges: Vec::new(),
            retirements: Vec::new(),
            retired_identities: HashSet::new(),
            retired_turn_ids: HashSet::new(),
            active_segment_start_seq: 0,
        }
    }

    /// Stamp each seeded row's coverage ranges and sort them
    /// by start (the tail of the TS constructor).
    fn finish_seed(&mut self) {
        for (row_index, row) in self.rows.iter().enumerate() {
            for (start_seq, end_seq) in seq_ranges_of(row) {
                self.source_ranges.push(SourceRange {
                    start_seq,
                    end_seq,
                    row_index: row_index as i64,
                });
            }
        }
        self.source_ranges.sort_by_key(|range| range.start_seq);
    }

    /// `new TimelineProjection(rows = [])`: seed through `appendProjected`
    /// (no source-range extension per row), then stamp each row's coverage
    /// ranges and sort them by start.
    pub fn new(rows: &[Value]) -> Self {
        let mut projection = Self::empty();
        for row in rows {
            projection.append_projected(row);
        }
        projection.finish_seed();
        projection
    }

    /// [`Self::new`] consuming the source rows: each row moves
    /// into the projection (or is dropped as it folds) instead
    /// of the caller retaining the whole source history beside
    /// the projected copy. Same rows out as `new(&rows)`.
    pub fn from_owned_rows(rows: Vec<Value>) -> Self {
        let mut projection = Self::empty();
        for row in rows {
            projection.append_projected_owned(row);
        }
        projection.finish_seed();
        projection
    }

    /// TS `append(row)`: fold the row in, extend the last source range when
    /// it is the same row's and seq-contiguous, else push a new range.
    /// Returns the projected row (a shallow copy in TS).
    pub fn append(&mut self, row: &Value) -> Value {
        let row_index = self.append_projected(row);
        let extends = match self.source_ranges.last() {
            Some(last) => {
                last.row_index == row_index as i64
                    && last.end_seq.checked_add(1) == seq_i64(row, "seq")
            }
            None => false,
        };
        if extends {
            let seq = seq_i64(row, "seq").expect("checked above");
            self.source_ranges
                .last_mut()
                .expect("checked above")
                .end_seq = seq;
        } else {
            let seq = seq_i64(row, "seq").unwrap_or(0);
            self.source_ranges.push(SourceRange {
                start_seq: seq,
                end_seq: seq,
                row_index: row_index as i64,
            });
        }
        self.rows[row_index].clone()
    }

    /// TS `appendProjected(row)`: route by fold kind, otherwise by assistant
    /// continuation, provider-switch reset, then a fresh push that extends
    /// or opens a coverage span. Returns the row index landed on.
    fn append_projected(&mut self, row: &Value) -> usize {
        let identity = crate::timeline_identity::timeline_item_identity(&row["item"]);
        let identity_index = identity
            .as_ref()
            .and_then(|identity| self.identity_row_index(identity));
        // Borrow the identity/last rows for the fold instead of
        // deep-cloning both on every append; the folded row is
        // owned, so the borrows end before any mutation.
        let folded = fold_timeline_row(
            row,
            identity_index.and_then(|index| self.rows.get(index)),
            self.rows.last(),
        );
        let (kind, folded_row) = match folded {
            Value::Object(mut obj) => (
                obj.remove("kind")
                    .and_then(|kind| kind.as_str().map(str::to_string))
                    .unwrap_or_default(),
                obj.remove("row").unwrap_or(Value::Null),
            ),
            _ => (String::new(), Value::Null),
        };
        self.land_folded(identity, identity_index, &kind, folded_row)
    }

    /// By-value `appendProjected` for the owned seed path.
    fn append_projected_owned(&mut self, row: Value) -> usize {
        let identity = crate::timeline_identity::timeline_item_identity(&row["item"]);
        let identity_index = identity
            .as_ref()
            .and_then(|identity| self.identity_row_index(identity));
        let (kind, folded_row) = fold_timeline_row_owned(
            row,
            identity_index.and_then(|index| self.rows.get(index)),
            self.rows.last(),
        );
        self.land_folded(identity, identity_index, kind, folded_row)
    }

    /// Land a folded row: identity/adjacent replacement,
    /// assistant continuation, provider-switch reset, then a
    /// fresh push that extends or opens a coverage span.
    fn land_folded(
        &mut self,
        identity: Option<String>,
        identity_index: Option<usize>,
        kind: &str,
        folded_row: Value,
    ) -> usize {
        if kind == "identity" {
            if let Some(index) = identity_index {
                self.rows[index] = folded_row;
                self.extend_span(index);
                return index;
            }
        }
        if kind == "adjacent" {
            let last_index = self.rows.len() - 1;
            self.rows[last_index] = folded_row;
            self.extend_span(last_index);
            return last_index;
        }

        let entry = folded_row;
        if let Some(continued) = assistant_continuation_index(&self.rows, &entry) {
            let merged = crate::assistant_entry_merge::merge_assistant_entries(
                &self.rows[continued],
                &entry,
            );
            let mut merged_obj = merged.as_object().cloned().unwrap_or_default();
            let merged_seq_end = merged_obj.get("seqEnd").cloned();
            set_or_remove(&mut merged_obj, "seq", merged_seq_end.as_ref());
            self.rows[continued] = Value::Object(merged_obj);
            self.extend_span(continued);
            return continued;
        }
        if item_type(&entry) == Some("provider_switch") {
            let marker_seq = seq_i64(&entry, "seqStart").unwrap_or(0);
            self.reset_provider_segment(marker_seq);
        }
        if let Some(identity) = identity {
            // First insertion wins (TS `Map` set only on the push
            // path, lookup finds the earliest row): a duplicate
            // identity that did not fold must not shadow it.
            self.identities.entry(identity).or_insert(self.rows.len());
        }
        let entry_start = seq_i64(&entry, "seqStart").unwrap_or(0);
        let entry_end = seq_i64(&entry, "seqEnd").unwrap_or(0);
        self.rows.push(entry);
        let row_index = self.rows.len() - 1;
        match self.spans.last_mut() {
            Some(last) if last.end_seq >= entry_start => {
                last.end_seq = last.end_seq.max(entry_end);
            }
            _ => self.spans.push(ProjectionSpan {
                start: row_index,
                end_seq: entry_end,
            }),
        }
        row_index
    }

    /// TS `identities` Map lookup (first insertion wins; entries are deleted
    /// rather than replaced, matching the two TS mutation sites).
    fn identity_row_index(&self, identity: &str) -> Option<usize> {
        self.identities.get(identity).copied()
    }

    /// Binary search over span starts: the last span starting at or before
    /// `row_index` (span 0 when there are no spans, as in TS).
    fn span_index(&self, row_index: usize) -> usize {
        let mut low = 0usize;
        let mut high = self.spans.len();
        while low + 1 < high {
            let middle = (low + high) / 2;
            if self.spans[middle].start <= row_index {
                low = middle;
            } else {
                high = middle;
            }
        }
        low
    }

    /// TS `extendSpan(rowIndex)`: grow the row's span to its seqEnd, then
    /// absorb following spans whose first row starts within the grown seqEnd.
    fn extend_span(&mut self, row_index: usize) {
        let index = self.span_index(row_index);
        let row_end = seq_i64(&self.rows[row_index], "seqEnd").unwrap_or(0);
        let mut end_seq = self.spans[index].end_seq.max(row_end);
        let mut end = index + 1;
        while end < self.spans.len() {
            let next_start = seq_i64(&self.rows[self.spans[end].start], "seqStart").unwrap_or(0);
            if next_start > end_seq {
                break;
            }
            end_seq = end_seq.max(self.spans[end].end_seq);
            end += 1;
        }
        self.spans[index].end_seq = end_seq;
        self.spans.drain(index + 1..end);
    }

    /// TS `getRows()`: shallow copies of the active rows.
    pub fn get_rows(&self) -> Vec<Value> {
        self.rows.clone()
    }

    /// Consume the projection, moving the active rows out
    /// instead of cloning them (`get_rows` on a projection the
    /// caller is about to drop was a full extra copy).
    pub fn into_rows(self) -> Vec<Value> {
        self.rows
    }

    /// TS `isRetired({ item, turnId })`: a late update to a retired tool call,
    /// or any row of a retired turn with no active rows left. Active items
    /// and plugins (whose ids are reusable) never read as retired.
    pub fn is_retired(&self, row: &Value) -> bool {
        if let Some(turn_id) = row.get("turnId").and_then(Value::as_str) {
            if self.retired_turn_ids.contains(turn_id) {
                return true;
            }
        }
        let Some(identity) = crate::timeline_identity::timeline_item_identity(&row["item"]) else {
            return false;
        };
        if self.identity_row_index(&identity).is_some() {
            return false;
        }
        self.retired_identities.contains(&identity)
    }

    /// TS `resetProviderSegment(markerSeq)`: clear the previous provider
    /// session's live tool-call identities and retired keys so ids in the new
    /// session cannot collide with the closed segment.
    fn reset_provider_segment(&mut self, marker_seq: i64) {
        self.active_segment_start_seq = marker_seq;
        let rows = &self.rows;
        self.identities
            .retain(|_, row_index| item_type(&rows[*row_index]) != Some("tool_call"));
        self.retired_identities.clear();
        self.retired_turn_ids.clear();
    }

    pub fn get_active_segment_start_seq(&self) -> i64 {
        self.active_segment_start_seq
    }

    /// TS `get size()`.
    pub fn size(&self) -> usize {
        self.rows.len()
    }

    /// TS `retire(retirement)`: drop the active rows anchored at or after
    /// `retireFromSeq` (a display suffix), remember their tool-call
    /// identities and turns with no surviving active row above the segment
    /// start, and cover the retired seqs plus the retirement's own seq
    /// without an active row. Returns the retired rows.
    pub fn retire(&mut self, retirement: &Value) -> Vec<Value> {
        let retire_from = seq_i64(retirement, "retireFromSeq").unwrap_or(0);
        let cut = self.first_row_anchored_at_or_after(retire_from);
        let retired: Vec<Value> = self.rows.drain(cut..).collect();

        // Serialized turnId keys: exact `Value` equality for the
        // string ids timelines carry, without a linear scan per
        // retired row.
        let active_turn_ids: HashSet<String> = self
            .rows
            .iter()
            .filter(|row| seq_i64(row, "seqStart").unwrap_or(0) > self.active_segment_start_seq)
            .filter_map(|row| row.get("turnId"))
            .map(|turn_id| turn_id.to_string())
            .collect();
        for row in &retired {
            if item_type(row) == Some("tool_call") {
                if let Some(identity) =
                    crate::timeline_identity::timeline_item_identity(&row["item"])
                {
                    self.retired_identities.insert(identity);
                }
            }
            if let Some(turn_id) = row.get("turnId") {
                if !active_turn_ids.contains(&turn_id.to_string()) {
                    let key = turn_id.as_str().unwrap_or_default().to_string();
                    self.retired_turn_ids.insert(key);
                }
            }
        }
        self.identities.retain(|_, index| *index < cut);
        while self.spans.last().is_some_and(|span| span.start >= cut) {
            self.spans.pop();
        }
        if let Some(last_span) = self.spans.last_mut() {
            let start = last_span.start;
            let mut end_seq = 0i64;
            for row in &self.rows[start..cut] {
                end_seq = end_seq.max(seq_i64(row, "seqEnd").unwrap_or(0));
            }
            last_span.end_seq = end_seq;
        }
        for range in &mut self.source_ranges {
            if range.row_index >= cut as i64 {
                range.row_index = -1;
            }
        }
        let retirement_seq = seq_i64(retirement, "seq").unwrap_or(0);
        self.source_ranges.push(SourceRange {
            start_seq: retirement_seq,
            end_seq: retirement_seq,
            row_index: -1,
        });
        self.retirements.push(retirement.clone());
        retired
    }

    /// `firstRowAnchoredAtOrAfter`: binary search over row `seqStart`s.
    fn first_row_anchored_at_or_after(&self, seq: i64) -> usize {
        let mut low = 0usize;
        let mut high = self.rows.len();
        while low < high {
            let middle = (low + high) / 2;
            if seq_i64(&self.rows[middle], "seqStart").unwrap_or(0) < seq {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        low
    }

    /// `hasActiveAnchorIn(startSeq, endSeq)`: an active row anchored in
    /// `[startSeq, endSeq)`.
    fn has_active_anchor_in(&self, start_seq: i64, end_seq: i64) -> bool {
        let index = self.first_row_anchored_at_or_after(start_seq);
        index < self.rows.len() && seq_i64(&self.rows[index], "seqStart").unwrap_or(0) < end_seq
    }

    fn coalesce_retirements(&self, retirements: &[Value]) -> Vec<Value> {
        coalesce_timeline_retirements(retirements, &|start, end| {
            self.has_active_anchor_in(start, end)
        })
    }

    /// TS `retirementsInSpan(startSeq, endSeq)`: retirements with seq in
    /// `[startSeq, endSeq]`, coalesced against active anchors.
    fn retirements_in_span(&self, start_seq: i64, end_seq: i64) -> Vec<Value> {
        let mut low = 0usize;
        let mut high = self.retirements.len();
        while low < high {
            let middle = (low + high) / 2;
            if seq_i64(&self.retirements[middle], "seq").unwrap_or(0) < start_seq {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        let in_span: Vec<Value> = self.retirements[low..]
            .iter()
            .take_while(|retirement| seq_i64(retirement, "seq").unwrap_or(0) <= end_seq)
            .cloned()
            .collect();
        self.coalesce_retirements(&in_span)
    }

    fn first_retirement_at_or_after(&self, seq: i64) -> usize {
        let mut low = 0usize;
        let mut high = self.retirements.len();
        while low < high {
            let middle = (low + high) / 2;
            if seq_i64(&self.retirements[middle], "seq").unwrap_or(0) < seq {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        low
    }

    /// TS `selectPage(input)`: window selection over the retained state.
    /// `options` carries `wholeTurns` (bool), `bounds` (`{minSeq, maxSeq}`),
    /// `direction`, and optional `cursorSeq`/`limit`.
    pub fn select_page(&self, options: &Value) -> Value {
        let bounds = &options["bounds"];
        let min_seq = seq_i64(bounds, "minSeq").unwrap_or(0);
        let max_seq = seq_i64(bounds, "maxSeq").unwrap_or(0);
        let direction = options["direction"].as_str().unwrap_or_default();
        let cursor_seq = seq_i64(options, "cursorSeq");
        let limit = seq_i64(options, "limit").unwrap_or(0).max(0);
        let whole_turns = options
            .get("wholeTurns")
            .is_some_and(|v| is_truthy(Some(v)));

        if self.rows.is_empty() && !self.source_ranges.is_empty() {
            // Every row is retired. Forward pages still advance; a tail
            // covers the whole window so a client can apply the retirements
            // to what it holds.
            if direction == "after" {
                return self.select_after(min_seq, max_seq, cursor_seq, limit);
            }
            if direction == "tail" {
                return page_result(
                    vec![],
                    Some(min_seq),
                    Some(max_seq),
                    false,
                    false,
                    self.retirements_in_span(min_seq, max_seq),
                );
            }
        }
        if self.rows.is_empty() {
            let cursor = match cursor_seq {
                Some(cursor) => cursor,
                None => {
                    if direction == "before" {
                        max_seq.saturating_add(1)
                    } else {
                        min_seq.saturating_sub(1)
                    }
                }
            };
            let version_has_older = if direction == "after" {
                cursor >= min_seq
            } else {
                direction == "before" && cursor > min_seq
            };
            let version_has_newer = if direction == "after" {
                cursor < max_seq
            } else {
                direction == "before" && cursor <= max_seq
            };
            return page_result(
                vec![],
                None,
                None,
                version_has_older,
                version_has_newer,
                vec![],
            );
        }
        match direction {
            "tail" => self.select_tail(min_seq, max_seq, limit, whole_turns),
            "after" => self.select_after(min_seq, max_seq, cursor_seq, limit),
            "before" => self.select_before(min_seq, max_seq, cursor_seq, limit, whole_turns),
            _ => page_result(vec![], None, None, false, false, vec![]),
        }
    }

    /// TS `selectTail`: the last `limit` rows (all when 0), extended back to
    /// the start of the coverage span holding the window's first row, and to
    /// the whole turn when `wholeTurns` asks.
    fn select_tail(&self, _min_seq: i64, max_seq: i64, limit: i64, whole_turns: bool) -> Value {
        let requested_start = if limit == 0 {
            0
        } else {
            self.rows.len().saturating_sub(limit as usize)
        };
        let covered_start = self.spans[self.span_index(requested_start)].start;
        let start = if whole_turns {
            self.whole_turn_window_start(covered_start)
        } else {
            covered_start
        };
        let page_start = seq_i64(&self.rows[start], "seqStart").unwrap_or(0);
        page_result(
            self.rows[start..].to_vec(),
            Some(page_start),
            Some(max_seq),
            start > 0,
            false,
            self.retirements_in_span(page_start, max_seq),
        )
    }

    /// TS `wholeTurnWindowStart`: walk back over rows continuing the turn,
    /// re-covering into earlier spans until the window start sits on a span
    /// boundary.
    fn whole_turn_window_start(&self, requested_start: usize) -> usize {
        let mut start = requested_start;
        loop {
            while start > 0 && continues_projected_turn(&self.rows[start - 1], &self.rows[start]) {
                start -= 1;
            }
            let covered_start = self.spans[self.span_index(start)].start;
            if covered_start == start {
                return start;
            }
            start = covered_start;
        }
    }

    /// TS `selectAfter`: page forward from `(cursorSeq ?? minSeq - 1) + 1`,
    /// collecting rows through the source-range log (retired seqs advance the
    /// cursor but add no entry). Each retirement crossed counts toward the
    /// limit so a page stays bounded however many it crosses.
    fn select_after(
        &self,
        min_seq: i64,
        max_seq: i64,
        cursor_seq: Option<i64>,
        limit: i64,
    ) -> Value {
        let start_seq = min_seq.max(cursor_seq.map(|c| c.saturating_add(1)).unwrap_or(min_seq));
        let mut low = 0usize;
        let mut high = self.source_ranges.len();
        while low < high {
            let middle = (low + high) / 2;
            if self.source_ranges[middle].end_seq < start_seq {
                low = middle + 1;
            } else {
                high = middle;
            }
        }

        let mut indexes: Vec<usize> = Vec::new();
        let mut covered: Vec<Value> = Vec::new();
        let mut retirement_index = self.first_retirement_at_or_after(start_seq);
        let mut retirements: Vec<Value> = Vec::new();
        for range in &self.source_ranges[low..] {
            if range.start_seq > max_seq {
                break;
            }
            if range.row_index >= 0 {
                let index = range.row_index as usize;
                if !indexes.contains(&index) {
                    indexes.push(index);
                }
            } else {
                let mut covered_range = JsonObject::new();
                covered_range.insert(
                    "startSeq".to_string(),
                    Value::Number(range.start_seq.max(start_seq).into()),
                );
                covered_range.insert("endSeq".to_string(), Value::Number(range.end_seq.into()));
                covered.push(Value::Object(covered_range));
                if let Some(retirement) = self.retirements.get(retirement_index) {
                    if seq_i64(retirement, "seq") == Some(range.start_seq) {
                        retirements.push(retirement.clone());
                        retirement_index += 1;
                    }
                }
            }
            if limit > 0 && indexes.len() + retirements.len() >= limit as usize {
                break;
            }
        }
        indexes.sort_unstable();
        let entries: Vec<Value> = indexes
            .iter()
            .map(|&index| self.rows[index].clone())
            .collect();
        let selected =
            select_projected_entries_after(&entries, &covered, start_seq, max_seq, limit);
        let end_seq = selected["endSeq"].as_i64();

        let page_retirements = match end_seq {
            None => Vec::new(),
            Some(end) => {
                let crossed: Vec<Value> = retirements
                    .into_iter()
                    .filter(|retirement| seq_i64(retirement, "seq").unwrap_or(0) <= end)
                    .collect();
                self.coalesce_retirements(&crossed)
            }
        };
        page_result(
            selected["entries"].as_array().cloned().unwrap_or_default(),
            end_seq.is_some().then_some(start_seq),
            end_seq,
            start_seq > min_seq,
            end_seq.is_some_and(|end| end < max_seq),
            page_retirements,
        )
    }

    /// TS `selectBefore`: page backward from just before the cursor, counting
    /// projected rows; whole-turn windows extend past the soft target and
    /// close the right edge at the next turn's anchor.
    fn select_before(
        &self,
        min_seq: i64,
        max_seq: i64,
        cursor_seq: Option<i64>,
        limit: i64,
        whole_turns: bool,
    ) -> Value {
        let end_seq = max_seq.min(cursor_seq.map(|c| c.saturating_sub(1)).unwrap_or(max_seq));
        let mut low = 0usize;
        let mut high = self.rows.len();
        while low < high {
            let middle = (low + high) / 2;
            if seq_i64(&self.rows[middle], "seqStart").unwrap_or(0) <= end_seq {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        // No active row starts by `endSeq`, as when a rewind retired
        // everything before the cursor.
        if end_seq < min_seq || low == 0 {
            return page_result(vec![], None, None, false, true, vec![]);
        }

        let requested_start = if limit == 0 {
            0
        } else {
            low.saturating_sub(limit as usize)
        };
        let start = if whole_turns {
            self.whole_turn_window_start(requested_start)
        } else {
            requested_start
        };
        // Choose the window before extending the right edge, so a prompt jump
        // cannot lose its target when the next turn is arbitrarily large.
        if whole_turns {
            while low < self.rows.len()
                && continues_projected_turn(&self.rows[low - 1], &self.rows[low])
            {
                low += 1;
            }
        }
        let selected_end = if whole_turns {
            if low == self.rows.len() {
                max_seq
            } else {
                seq_i64(&self.rows[low], "seqStart").unwrap_or(0) - 1
            }
        } else {
            end_seq
        };
        let page_start = self.rows[start..low]
            .first()
            .and_then(|row| seq_i64(row, "seqStart"));
        page_result(
            self.rows[start..low].to_vec(),
            page_start,
            Some(selected_end),
            start > 0,
            selected_end < max_seq,
            match page_start {
                Some(page_start) => self.retirements_in_span(page_start, selected_end),
                None => Vec::new(),
            },
        )
    }

    /// TS `getLastItem(seq)`: the item whose source coverage ends exactly at
    /// `seq`, when that coverage belongs to an active row.
    pub fn get_last_item(&self, seq: i64) -> Option<Value> {
        let last = self.source_ranges.last()?;
        if last.end_seq == seq && last.row_index >= 0 {
            self.rows[last.row_index as usize].get("item").cloned()
        } else {
            None
        }
    }

    /// TS `getLastAssistantMessage()`: concatenated text of the trailing
    /// assistant reply (notices with a matching message id do not break it).
    pub fn get_last_assistant_message(&self) -> Option<String> {
        last_assistant_message_text(&self.rows)
    }

    /// TS `enrichSubmittedUserMessage(clientMessageId, providerMessageId,
    /// options?)`: stamp the provider message id (and optionally prompt text)
    /// onto the submitted user row carrying `clientMessageId`.
    pub fn enrich_submitted_user_message(
        &mut self,
        client_message_id: &str,
        provider_message_id: &str,
        provider_prompt_text: Option<&Value>,
    ) -> Option<Value> {
        let index = self.rows.iter().position(|row| {
            item_type(row) == Some("user_message")
                && row["item"].get("clientMessageId")
                    == Some(&Value::String(client_message_id.to_string()))
        })?;
        let mut row = self.rows[index].as_object().cloned().unwrap_or_default();
        row.insert(
            "providerMessageId".to_string(),
            Value::String(provider_message_id.to_string()),
        );
        if let Some(text) = provider_prompt_text {
            row.insert("providerPromptText".to_string(), text.clone());
        }
        self.rows[index] = Value::Object(row);
        Some(self.rows[index].clone())
    }

    /// TS `stampTurnMetrics(metrics, turnId?)`: put a completed turn's metrics
    /// on the row the app hangs that turn's footer on.
    pub fn stamp_turn_metrics(&mut self, metrics: &Value, turn_id: Option<&str>) -> Option<Value> {
        let index = self.turn_footer_row_index(turn_id)?;
        let mut row = self.rows[index].as_object().cloned().unwrap_or_default();
        row.insert("turnMetrics".to_string(), metrics.clone());
        self.rows[index] = Value::Object(row);
        Some(self.rows[index].clone())
    }

    /// Mirrors the app's footer anchor: the turn's last assistant message,
    /// else its last row when that row is a tool call.
    fn turn_footer_row_index(&self, turn_id: Option<&str>) -> Option<usize> {
        let last = self.last_row_index_of_turn(turn_id)?;
        let mut index = last;
        loop {
            if index < last && !continues_projected_turn(&self.rows[index], &self.rows[index + 1]) {
                break;
            }
            if item_type(&self.rows[index]) == Some("assistant_message") {
                return Some(index);
            }
            if index == 0 {
                break;
            }
            index -= 1;
        }
        (item_type(&self.rows[last]) == Some("tool_call")).then_some(last)
    }

    /// TS `lastRowIndexOfTurn`: the turn's last row, or — for a replayed turn
    /// carrying no turn ids — the trailing row when it belongs to no turn.
    fn last_row_index_of_turn(&self, turn_id: Option<&str>) -> Option<usize> {
        let tail = self.rows.len().checked_sub(1)?;
        let Some(turn_id) = turn_id else {
            return Some(tail);
        };
        if let Some(index) = self.rows.iter().rposition(|row| {
            seq_i64(row, "seqStart").unwrap_or(0) > self.active_segment_start_seq
                && row.get("turnId") == Some(&Value::String(turn_id.to_string()))
        }) {
            return Some(index);
        }
        // Rows replayed from provider history carry no turn id, so the turn
        // is the trailing one. A tail owned by another turn means this turn
        // wrote no rows.
        let tail_row = &self.rows[tail];
        (seq_i64(tail_row, "seqStart").unwrap_or(0) > self.active_segment_start_seq
            && tail_row.get("turnId").is_none())
        .then_some(tail)
    }
}

/// One `ProjectedTimelinePageSelection` as JSON.
fn page_result(
    entries: Vec<Value>,
    start_seq: Option<i64>,
    end_seq: Option<i64>,
    has_older: bool,
    has_newer: bool,
    retirements: Vec<Value>,
) -> Value {
    let mut page = JsonObject::new();
    page.insert("entries".to_string(), Value::Array(entries));
    insert_opt_seq(&mut page, "startSeq", start_seq);
    insert_opt_seq(&mut page, "endSeq", end_seq);
    page.insert("hasOlder".to_string(), Value::Bool(has_older));
    page.insert("hasNewer".to_string(), Value::Bool(has_newer));
    page.insert("retirements".to_string(), Value::Array(retirements));
    Value::Object(page)
}

fn insert_opt_seq(obj: &mut JsonObject, key: &str, value: Option<i64>) {
    match value {
        Some(seq) => {
            obj.insert(key.to_string(), Value::Number(seq.into()));
        }
        None => {
            obj.insert(key.to_string(), Value::Null);
        }
    }
}

/// `lastAssistantMessageText` (assistant-message.ts) over projected rows:
/// walk the trailing reply newest-first, letting a notice with a matching
/// message id pass through without breaking the run.
fn last_assistant_message_text(rows: &[Value]) -> Option<String> {
    let mut chunks: Vec<String> = Vec::new();
    let mut next: Option<Value> = None;
    for row in rows.iter().rev() {
        if let Some(next_row) = next.as_ref() {
            if !continues_assistant_message(row, next_row) {
                if item_type(row) == Some("notification")
                    && next_row["item"].get("messageId").is_some()
                    && (row.get("turnId").is_none() || row.get("turnId") == next_row.get("turnId"))
                {
                    continue;
                }
                break;
            }
        }
        if item_type(row) == Some("assistant_message") {
            chunks.push(item_text(&row["item"]).to_string());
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

#[cfg(test)]
mod owned_seed_tests {
    use super::*;
    use serde_json::json;

    fn row(seq: i64, item: Value) -> Value {
        json!({"seq": seq, "timestamp": format!("t{seq}"), "turnId": "turn-1", "item": item})
    }

    #[test]
    fn from_owned_rows_matches_borrowed_seed() {
        // The owned seed path (migration) must land exactly
        // where the borrowed constructor does: assistant and
        // reasoning continuation folds, tool/plugin identity
        // folds, a provider-switch reset, pre-projected rows,
        // and odd field shapes (falsy provider, present-null
        // providerPromptText, turnMetrics) included.
        let rows = vec![
            row(
                1,
                json!({"type": "user_message", "text": "hi", "clientMessageId": "m1"}),
            ),
            row(
                2,
                json!({"type": "assistant_message", "text": "Hel", "messageId": "a1"}),
            ),
            row(
                3,
                json!({"type": "assistant_message", "text": "lo", "messageId": "a1"}),
            ),
            row(4, json!({"type": "reasoning", "text": "think "})),
            row(5, json!({"type": "reasoning", "text": "more"})),
            row(
                6,
                json!({"type": "tool_call", "callId": "c1", "name": "shell", "status": "running"}),
            ),
            row(
                7,
                json!({"type": "tool_call", "callId": "c1", "name": "shell", "status": "completed"}),
            ),
            row(8, json!({"type": "plugin", "pluginId": "p1", "text": "v1"})),
            row(9, json!({"type": "plugin", "pluginId": "p1", "text": "v2"})),
            json!({
                "seq": 10, "timestamp": "t10", "turnId": "turn-1",
                "provider": "", "providerPromptText": null,
                "rejected": true, "turnMetrics": {"tokens": 3},
                "item": {"type": "system", "text": "note"},
            }),
            row(
                11,
                json!({"type": "provider_switch", "fromProvider": "a", "toProvider": "b"}),
            ),
            row(
                12,
                json!({"type": "tool_call", "callId": "c1", "name": "shell", "status": "running"}),
            ),
            json!({
                "seqStart": 13, "seqEnd": 13, "timestamp": "t13",
                "sourceSeqRanges": [{"startSeq": 13, "endSeq": 13}],
                "collapsed": [],
                "item": {"type": "system", "text": "pre-projected"},
            }),
        ];
        let borrowed = TimelineProjection::new(&rows);
        let owned = TimelineProjection::from_owned_rows(rows);
        assert_eq!(owned.size(), borrowed.size());
        assert_eq!(
            owned.get_active_segment_start_seq(),
            borrowed.get_active_segment_start_seq()
        );
        assert_eq!(owned.get_rows(), borrowed.get_rows());
        assert_eq!(owned.into_rows(), borrowed.get_rows());
    }

    #[test]
    fn identity_map_first_insertion_wins_and_retire_reset_retain() {
        // A duplicate identity landing as a fresh row (no fold)
        // must not shadow the first row, matching the old Vec
        // find-first lookup.
        let mut projection = TimelineProjection::empty();
        let entry = |seq: i64| {
            json!({"seqStart": seq, "seqEnd": seq, "timestamp": "t",
                   "item": {"type": "tool_call", "callId": "c1", "name": "shell", "status": "running"}})
        };
        assert_eq!(
            projection.land_folded(Some("c1".into()), None, "", entry(1)),
            0
        );
        assert_eq!(
            projection.land_folded(Some("c1".into()), None, "", entry(2)),
            1
        );
        assert_eq!(projection.identity_row_index("c1"), Some(0));

        // Retire drops suffix identities into the retired set;
        // the surviving prefix identity stays live.
        let mut projection = TimelineProjection::new(&[
            row(
                1,
                json!({"type": "tool_call", "callId": "keep", "name": "shell", "status": "completed"}),
            ),
            row(
                2,
                json!({"type": "tool_call", "callId": "gone", "name": "shell", "status": "completed"}),
            ),
        ]);
        projection.retire(&json!({"seq": 3, "retireFromSeq": 2}));
        assert_eq!(projection.identity_row_index("keep"), Some(0));
        assert_eq!(projection.identity_row_index("gone"), None);
        assert!(projection.is_retired(&row(
            4,
            json!({"type": "tool_call", "callId": "gone", "name": "shell", "status": "completed"}),
        )));
        assert!(!projection.is_retired(&row(
            4,
            json!({"type": "tool_call", "callId": "keep", "name": "shell", "status": "completed"}),
        )));

        // Provider-switch reset clears retired keys and live
        // tool-call identities, so the same callId in the new
        // segment opens a fresh row instead of folding/retiring.
        projection.append(&row(
            5,
            json!({"type": "provider_switch", "fromProvider": "a", "toProvider": "b"}),
        ));
        assert_eq!(projection.identity_row_index("keep"), None);
        assert!(!projection.is_retired(&row(
            6,
            json!({"type": "tool_call", "callId": "gone", "name": "shell", "status": "running"}),
        )));
        let before = projection.size();
        projection.append(&row(
            6,
            json!({"type": "tool_call", "callId": "keep", "name": "shell", "status": "running"}),
        ));
        assert_eq!(projection.size(), before + 1);
    }
}
