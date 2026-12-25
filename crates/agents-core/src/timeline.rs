//! Timeline: items, projection, durable store.
//!
//! Ports `packages/agent-activity/src/timeline-projection.ts`
//! (assistant-entry merge, tool-call merge, source rows) and the
//! timeline ownership rules in `docs/timeline-sync.md`. The stream
//! coalescer lives in `agents-activity` (contract-tested) and is
//! hosted on the live stream path by `crate::stream_coalescer`:
//! rows are append-only with epochs, sequence numbers are the client dedup
//! key, the default fetch page is 200 items.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::PathBuf;

/// Default timeline fetch page size.
pub const DEFAULT_FETCH_PAGE: usize = 200;

/// Maximum timeline fetch page size on the operator surfaces
/// (`agents logs --limit`, daemon `agent.logs` `limit`): both
/// reject values outside `1..=MAX_FETCH_PAGE` instead of one
/// clamping silently and the other accepting unbounded.
pub const MAX_FETCH_PAGE: usize = 1000;

/// Highest valid stored timeline seq. Seqs are 1-based and the
/// wire/SQLite shape is `i64` with `nextSeq = maxSeq + 1`, so a
/// stored seq must leave room for its successor: anything at or
/// past `i64::MAX` (or 0, the unassigned placeholder) in a
/// durable row is corruption, not a sequence to seed from —
/// seeding a projection from it overflowed/wrapped the counter
/// and re-assigned seqs over existing rows.
pub(crate) const MAX_TIMELINE_SEQ: u64 = (i64::MAX - 1) as u64;

/// Whether `seq` can be a durable timeline row's sequence.
pub(crate) fn is_valid_stored_seq(seq: u64) -> bool {
    (1..=MAX_TIMELINE_SEQ).contains(&seq)
}

fn corrupt_seq_error(agent_id: &str, seq: u64) -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        format!("corrupt timeline seq {seq} for agent {agent_id}"),
    )
}

/// One timeline row: sequence + timestamp + turn + payload.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TimelineItem {
    /// Append-only sequence within the agent's timeline (dedup key).
    pub seq: u64,
    pub timestamp: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    #[serde(flatten)]
    pub kind: TimelineKind,
}

/// Timeline payload, discriminated on `type`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TimelineKind {
    UserMessage {
        message_id: String,
        text: String,
        /// Joined-batch group (loop 59 unit 6): prompts a queue
        /// drain dispatched as one joined provider turn share a
        /// batch id, so rewind ordinals count the batch as the
        /// one provider user message it was. Absent on lone and
        /// steered rows and on rows written before the field.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        batch_id: Option<String>,
    },
    AssistantMessage {
        message_id: String,
        text: String,
    },
    Reasoning {
        text: String,
    },
    ToolCall {
        call_id: String,
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        input: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        status: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
    ToolResult {
        call_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        output: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        status: Option<String>,
    },
    PermissionRequest {
        request_id: String,
        name: String,
    },
    System {
        text: String,
    },
    Error {
        text: String,
    },
    /// Provider-reported turn metrics / usage footer.
    TurnMetrics {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        metrics: Option<Vec<crate::agent::AgentMetric>>,
    },
    /// Provider switch marker: divides the timeline into provider
    /// segments (the kernel projection resets its segment here, and
    /// activity curation renders it as `[Switched provider: a -> b]`).
    /// Field names are camelCase, matching the kernel/TS item shape
    /// the handoff builder and curator read (`fromProvider`, …);
    /// `previousProvider`/`nextProvider` are accepted as read aliases
    /// for rows written in that shape.
    ProviderSwitch {
        #[serde(rename = "fromProvider", alias = "previousProvider")]
        from_provider: String,
        #[serde(rename = "toProvider", alias = "nextProvider")]
        to_provider: String,
        #[serde(default, rename = "fromModel", skip_serializing_if = "Option::is_none")]
        from_model: Option<String>,
        #[serde(default, rename = "toModel", skip_serializing_if = "Option::is_none")]
        to_model: Option<String>,
        #[serde(
            default,
            rename = "fromSessionId",
            skip_serializing_if = "Option::is_none"
        )]
        from_session_id: Option<String>,
        #[serde(
            default,
            rename = "toSessionId",
            skip_serializing_if = "Option::is_none"
        )]
        to_session_id: Option<String>,
        /// Handoff context summary (`includedItems`, `truncated`,
        /// `charCount`, `budgetChars`, …) from the handoff builder.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        context: Option<Value>,
    },
}

/// Row `type` values this build understands. A stored row with
/// any other type is from a newer/foreign writer: typed readers
/// skip it with a warning (the raw row stays on disk / on the
/// wire) instead of failing the whole fetch, while a malformed
/// row of a known type is corruption and still errors.
pub const KNOWN_TIMELINE_ITEM_TYPES: &[&str] = &[
    "user_message",
    "assistant_message",
    "reasoning",
    "tool_call",
    "tool_result",
    "permission_request",
    "system",
    "error",
    "turn_metrics",
    "provider_switch",
];

pub fn is_known_timeline_item_type(item_type: &str) -> bool {
    KNOWN_TIMELINE_ITEM_TYPES.contains(&item_type)
}

/// Bound one item's content before storage or live delivery:
/// 256 KiB per item, 64 KiB for tool calls, via the
/// contract-tested kernel limiter (docs/timeline-sync.md).
/// Items already within budget pass through untouched (no
/// serialize/deserialize round-trip); an item the limiter
/// somehow renders unparseable falls back to the original
/// rather than losing the row.
pub fn limit_timeline_item(item: TimelineItem) -> TimelineItem {
    let budget = if matches!(item.kind, TimelineKind::ToolCall { .. }) {
        64 * 1024
    } else {
        256 * 1024
    };
    // Measure without allocating: a tool input may be
    // 100 MiB, and cloning it into a Value plus a String
    // just to learn it is over a 64 KiB budget doubled the
    // peak. Only an over-budget item pays the Value clone
    // the kernel limiter operates on.
    if crate::provider::serialized_len_capped(&item, budget) <= budget {
        return item;
    }
    let Ok(value) = serde_json::to_value(&item) else {
        return item;
    };
    let limited =
        agents_activity::agent_timeline_content::limit_agent_timeline_item_content(&value);
    serde_json::from_value(limited).unwrap_or(item)
}

impl TimelineItem {
    pub fn new(turn_id: Option<String>, kind: TimelineKind) -> Self {
        TimelineItem {
            seq: 0,
            timestamp: Utc::now(),
            turn_id,
            kind,
        }
    }

    /// Does this assistant chunk continue `other`?
    /// Port of `continuesAssistantMessage`: same turn, same message id.
    pub fn continues_assistant(&self, other: &TimelineItem) -> bool {
        match (&self.kind, &other.kind) {
            (
                TimelineKind::AssistantMessage { message_id: m1, .. },
                TimelineKind::AssistantMessage { message_id: m2, .. },
            ) => m1 == m2 && self.turn_id == other.turn_id,
            _ => false,
        }
    }

    pub fn assistant_text(&self) -> Option<&str> {
        match &self.kind {
            TimelineKind::AssistantMessage { text, .. } => Some(text),
            _ => None,
        }
    }

    pub fn tool_call_id(&self) -> Option<&str> {
        match &self.kind {
            TimelineKind::ToolCall { call_id, .. } => Some(call_id),
            _ => None,
        }
    }
}

/// Merge an incoming tool-call update into a previous tool-call row.
/// Port of `mergeToolCallItems`: shallow spread with incoming winning,
/// status-driven `error` handling (`failed` keeps the incoming error,
/// `completed`/`canceled` clear it).
pub fn merge_tool_call_items(previous: &TimelineItem, incoming: &TimelineItem) -> TimelineItem {
    let (
        TimelineKind::ToolCall {
            call_id,
            name: _,
            input,
            status,
            error,
        },
        TimelineKind::ToolCall {
            call_id: _,
            name: in_name,
            input: in_input,
            status: in_status,
            error: in_error,
        },
    ) = (&previous.kind, &incoming.kind)
    else {
        return incoming.clone();
    };
    let status = in_status.clone().or_else(|| status.clone());
    // Error selection keys off the *incoming* status only, matching
    // the contract-tested agents-timeline merge: a `failed` update
    // without an error does not resurrect the previous row's stale
    // error, and completed/canceled clear it.
    let error = match in_status.as_deref() {
        Some("failed") => in_error.clone(),
        Some("completed") | Some("canceled") => None,
        _ => in_error.clone().or_else(|| error.clone()),
    };
    TimelineItem {
        seq: previous.seq,
        timestamp: incoming.timestamp,
        turn_id: incoming
            .turn_id
            .clone()
            .or_else(|| previous.turn_id.clone()),
        kind: TimelineKind::ToolCall {
            call_id: call_id.clone(),
            name: in_name.clone(),
            input: in_input.clone().or_else(|| input.clone()),
            status,
            error,
        },
    }
}

/// Stateful timeline projection: assigns sequences and folds continuations.
///
/// Port of the stateful `TimelineProjection` scan layer; the merge helpers
/// above are the pure leaves (`mergeAssistantEntries` /
/// `mergeToolCallItems`).
/// In-memory mirror caps per agent. The durable store
/// (SQLite, or JSONL on fallback) is authoritative for
/// history; the mirror only folds live appends and serves
/// this process's tail, so trimming its oldest rows loses
/// nothing durable — fetch/rewind merge or read the store.
/// Without a cap a long-lived daemon pinned every row of
/// every agent it ever ran (each row up to 256 KiB).
pub const MAX_MIRROR_ROWS: usize = 4096;
pub const MAX_MIRROR_BYTES: usize = 32 * 1024 * 1024;

/// Global byte budget for every agent's mirror combined.
/// The per-agent caps above bound one mirror; without a
/// global bound N agents retain N × [`MAX_MIRROR_BYTES`]
/// (100 agents ≈ 3.2 GiB). When the retained total passes
/// this budget the core evicts oldest rows from the
/// largest mirrors (deterministic order, one row per agent
/// always kept). Eviction trims memory only — durable
/// SQLite/JSONL rows are untouched and fetch/re-projection
/// still serve them — so a run result's `timelineCount`
/// (the mirror length at settle) may legitimately shrink
/// for an evicted agent.
pub const MAX_TOTAL_MIRROR_BYTES: usize = 256 * 1024 * 1024;

/// Approximate retained size of one row, charged per node
/// (see `crate::provider::retained_len_capped`): every field
/// counts, and a dense tool input/output `Value` charges its
/// node slots, not its two-bytes-per-element serialized form.
/// Exactness does not matter, only that the mirror total
/// stays bounded by what the rows actually pin. Fields are
/// charged one by one instead of serializing the item:
/// `kind` is `#[serde(flatten)]`, and serde's flatten
/// buffering would clone the payload into a `Content` tree
/// just to measure it.
fn approx_item_bytes(item: &TimelineItem) -> usize {
    approx_item_bytes_capped(item, MAX_MIRROR_BYTES)
}

/// [`approx_item_bytes`] with an explicit cap (the event
/// ring and turn channel charge a timeline item against
/// their own, larger budget): returns the `cap + 1`
/// sentinel once the charge passes `cap`.
pub(crate) fn approx_item_bytes_capped(item: &TimelineItem, cap: usize) -> usize {
    use crate::provider::retained_len_capped;
    // Item + kind containers, the seq node, then each field.
    let mut total: usize = 128 + 128 + 64;
    let mut add = |bytes: usize| {
        total = total.saturating_add(bytes);
        total <= cap
    };
    if !add(retained_len_capped(&item.timestamp, cap))
        || !add(retained_len_capped(&item.turn_id, cap))
    {
        return cap.saturating_add(1);
    }
    let within = match &item.kind {
        TimelineKind::UserMessage {
            message_id,
            text,
            batch_id,
        } => {
            add(retained_len_capped(message_id, cap))
                && add(retained_len_capped(text, cap))
                && add(retained_len_capped(batch_id, cap))
        }
        TimelineKind::AssistantMessage { message_id, text } => {
            add(retained_len_capped(message_id, cap)) && add(retained_len_capped(text, cap))
        }
        TimelineKind::Reasoning { text }
        | TimelineKind::System { text }
        | TimelineKind::Error { text } => add(retained_len_capped(text, cap)),
        TimelineKind::ToolCall {
            call_id,
            name,
            input,
            status,
            error,
        } => {
            add(retained_len_capped(call_id, cap))
                && add(retained_len_capped(name, cap))
                && add(retained_len_capped(input, cap))
                && add(retained_len_capped(status, cap))
                && add(retained_len_capped(error, cap))
        }
        TimelineKind::ToolResult {
            call_id,
            output,
            status,
        } => {
            add(retained_len_capped(call_id, cap))
                && add(retained_len_capped(output, cap))
                && add(retained_len_capped(status, cap))
        }
        TimelineKind::PermissionRequest { request_id, name } => {
            add(retained_len_capped(request_id, cap)) && add(retained_len_capped(name, cap))
        }
        TimelineKind::TurnMetrics { metrics } => add(retained_len_capped(metrics, cap)),
        TimelineKind::ProviderSwitch {
            from_provider,
            to_provider,
            from_model,
            to_model,
            from_session_id,
            to_session_id,
            context,
        } => {
            add(retained_len_capped(from_provider, cap))
                && add(retained_len_capped(to_provider, cap))
                && add(retained_len_capped(from_model, cap))
                && add(retained_len_capped(to_model, cap))
                && add(retained_len_capped(from_session_id, cap))
                && add(retained_len_capped(to_session_id, cap))
                && add(retained_len_capped(context, cap))
        }
    };
    if within {
        total
    } else {
        cap.saturating_add(1)
    }
}

#[derive(Debug, Default)]
pub struct TimelineProjection {
    /// Backing rows; the live mirror is `rows[head..]`.
    /// Trimming only advances `head` (amortized compaction
    /// below physically drops the trimmed prefix), so an
    /// append at the mirror cap no longer shifts every
    /// retained row the way `Vec::drain(..1)` did — that
    /// made a long stream quadratic in the cap.
    rows: Vec<TimelineItem>,
    head: usize,
    /// Approximate bytes of the trimmed prefix `rows[..head]`
    /// still awaiting compaction, so retained-but-trimmed
    /// payloads stay bounded between compactions.
    trimmed_bytes: usize,
    next_seq: u64,
    mirror_bytes: usize,
}

impl Clone for TimelineProjection {
    /// Clone only the live mirror, never the trimmed prefix
    /// awaiting compaction.
    fn clone(&self) -> Self {
        TimelineProjection {
            rows: self.rows().to_vec(),
            head: 0,
            trimmed_bytes: 0,
            next_seq: self.next_seq,
            mirror_bytes: self.mirror_bytes,
        }
    }
}

/// Undo log for one [`TimelineProjection::append_batch`]: the
/// counters, head offset, and row count at batch start, plus
/// a clone of each pre-batch row the batch first folded
/// into, keyed by its pre-batch index. Rows the batch trims
/// stay in the backing vec before the head offset
/// (compaction is suppressed while a checkpoint is live),
/// so rollback restores the head and truncates the batch
/// rows instead of moving drained rows through the undo
/// log. Rollback therefore costs the batch's footprint,
/// never a clone of the whole mirror — the JSONL fork copy
/// folds a chunk in place and rolls it back when the
/// chunk's durable write fails.
pub(crate) struct ProjectionCheckpoint {
    next_seq: u64,
    mirror_bytes: usize,
    trimmed_bytes: usize,
    initial_head: usize,
    initial_len: usize,
    /// Rows trimmed from the front so far, pre-batch and
    /// batch rows alike: the surviving pre-batch rows are
    /// always the first `initial_len - drained` live rows,
    /// since batch rows only ever append behind them.
    drained: usize,
    mutated_initial: Vec<(usize, TimelineItem)>,
    mutated_ordinals: std::collections::HashSet<usize>,
}

impl ProjectionCheckpoint {
    fn new(projection: &TimelineProjection) -> Self {
        ProjectionCheckpoint {
            next_seq: projection.next_seq,
            mirror_bytes: projection.mirror_bytes,
            trimmed_bytes: projection.trimmed_bytes,
            initial_head: projection.head,
            initial_len: projection.rows().len(),
            drained: 0,
            mutated_initial: Vec::new(),
            mutated_ordinals: std::collections::HashSet::new(),
        }
    }

    /// Record the pre-batch original of the live row at
    /// `pos` before a fold mutates it, when that row
    /// predates the batch and no earlier fold in the batch
    /// recorded it.
    fn record_mutation(&mut self, rows: &[TimelineItem], pos: usize) {
        let surviving_initial = self.initial_len.saturating_sub(self.drained);
        if pos >= surviving_initial {
            return;
        }
        let ordinal = self.drained + pos;
        if !self.mutated_ordinals.insert(ordinal) {
            return;
        }
        self.mutated_initial.push((ordinal, rows[pos].clone()));
    }

    /// Record `drop` rows trimmed from the front of the
    /// mirror. The rows themselves stay before the head
    /// offset for rollback; only the count is logged.
    fn record_drain(&mut self, drop: usize) {
        self.drained += drop;
    }
}

impl TimelineProjection {
    pub fn new() -> Self {
        TimelineProjection::default()
    }

    /// Start a projection whose next assigned sequence is `next_seq`.
    /// Used by the JSONL fallback path so a restart does not re-assign
    /// seqs 1.. over rows already durable in the JSONL file.
    pub fn with_next_seq(next_seq: u64) -> Self {
        TimelineProjection {
            next_seq,
            ..TimelineProjection::default()
        }
    }

    /// Build a mirror from rows already folded and sequenced by SQLite
    /// (e.g. after a rewind rebuild): rows are taken as-is, in order.
    /// `next_seq` is the highest row seq — a floor, not the last source
    /// sequence (a folded row's `seqEnd` can be higher); callers that
    /// append through SQLite use [`TimelineProjection::append_stored`],
    /// which advances the counter to the real stored sequence.
    pub fn from_stored_rows(rows: Vec<TimelineItem>) -> Self {
        Self::from_stored_rows_with_floor(rows, 0)
    }

    /// [`TimelineProjection::from_stored_rows`] with a sequence
    /// floor: `next_seq` never regresses below `floor` (the
    /// highest seq already consumed before a rewind retired
    /// the tail — the retirement seq on SQLite, the pre-cut
    /// max on the JSONL fallback), so a later append cannot
    /// re-assign a retired row's seq even when the retained
    /// tail ends well before the cut.
    pub fn from_stored_rows_with_floor(rows: Vec<TimelineItem>, floor: u64) -> Self {
        let next_seq = rows.iter().map(|r| r.seq).max().unwrap_or(0).max(floor);
        let mut projection = TimelineProjection {
            mirror_bytes: rows.iter().map(approx_item_bytes).sum(),
            rows,
            next_seq,
            ..TimelineProjection::default()
        };
        projection.trim_mirror();
        projection
    }

    /// Highest seq this projection has consumed (the next
    /// append assigns `next_seq + 1` on the JSONL path).
    pub fn next_seq(&self) -> u64 {
        self.next_seq
    }

    /// Drop oldest rows until both mirror caps hold. The
    /// newest row always stays (a single row is already
    /// content-bounded well under the byte cap), so assistant
    /// continuation folding into the last row keeps working.
    fn trim_mirror(&mut self) {
        self.trim_mirror_protect(None, None);
    }

    /// Trim oldest rows, never dropping `protect` (the live
    /// row a fold just merged into, whose reference the
    /// caller returns) or the newest row. Returns the
    /// protected row's new live index. If caps still do not
    /// hold because protected/newer rows alone exceed them,
    /// the next append trims further — overshoot is bounded
    /// by one fold's growth. Trimming advances the head
    /// offset; physical compaction is amortized (see
    /// [`TimelineProjection::compact_if_needed`]) and is
    /// suppressed while a batch checkpoint is live so
    /// rollback can restore the trimmed rows by rewinding
    /// the head.
    fn trim_mirror_protect(
        &mut self,
        protect: Option<usize>,
        checkpoint: Option<&mut ProjectionCheckpoint>,
    ) -> usize {
        let live_len = self.rows.len() - self.head;
        let mut drop = 0;
        let mut dropped_bytes = 0usize;
        while live_len - drop > 1
            && protect.is_none_or(|pos| drop < pos)
            && (live_len - drop > MAX_MIRROR_ROWS || self.mirror_bytes > MAX_MIRROR_BYTES)
        {
            let bytes = approx_item_bytes(&self.rows[self.head + drop]);
            dropped_bytes = dropped_bytes.saturating_add(bytes);
            self.mirror_bytes = self.mirror_bytes.saturating_sub(bytes);
            drop += 1;
        }
        if drop > 0 {
            self.head += drop;
            self.trimmed_bytes = self.trimmed_bytes.saturating_add(dropped_bytes);
            match checkpoint {
                Some(checkpoint) => checkpoint.record_drain(drop),
                None => self.compact_if_needed(),
            }
        }
        protect.map_or(0, |pos| pos - drop)
    }

    /// Physically drop the trimmed prefix once it is large
    /// enough that the shift is amortized over the rows it
    /// removes (at least 1024 rows and at least half the
    /// backing vec), or once its retained payload reaches
    /// 4 MiB (few-but-large rows: the live shift is then
    /// bounded by the byte cap's row count). Either way the
    /// trimmed prefix stays bounded and each row pays O(1)
    /// amortized for its own removal.
    fn compact_if_needed(&mut self) {
        const COMPACT_MIN_ROWS: usize = 1024;
        const COMPACT_MIN_BYTES: usize = 4 * 1024 * 1024;
        if self.head == 0 {
            return;
        }
        let amortized_rows = self.head >= COMPACT_MIN_ROWS && self.head * 2 >= self.rows.len();
        if amortized_rows || self.trimmed_bytes >= COMPACT_MIN_BYTES {
            self.rows.drain(..self.head);
            self.head = 0;
            self.trimmed_bytes = 0;
        }
    }

    pub fn rows(&self) -> &[TimelineItem] {
        &self.rows[self.head..]
    }

    /// Approximate bytes this mirror retains in memory:
    /// live rows plus the trimmed prefix still awaiting
    /// compaction. The global mirror budget accounts in
    /// these bytes, so an eviction must release the prefix
    /// too, not just move live bytes into it.
    pub fn retained_bytes(&self) -> usize {
        self.mirror_bytes.saturating_add(self.trimmed_bytes)
    }

    /// Whether global-budget eviction can still release
    /// bytes from this mirror: more than the one-row floor
    /// is live, or a trimmed prefix awaits compaction.
    pub(crate) fn can_evict_for_budget(&self) -> bool {
        self.rows().len() > 1 || self.head > 0
    }

    /// Evict oldest live rows until retained bytes fit
    /// `target`, always keeping the newest row (the
    /// one-row floor: a single row is content-bounded, and
    /// assistant continuation folds into the last row).
    /// Compaction is forced, unlike the amortized per-agent
    /// trim: global eviction must actually release the
    /// bytes it accounts, not move them into the trimmed
    /// prefix. Returns the retained bytes freed. Durable
    /// rows are untouched; this only shrinks the mirror.
    pub(crate) fn trim_to_bytes(&mut self, target: usize) -> usize {
        let before = self.retained_bytes();
        let mut drop = 0;
        let mut dropped_bytes = 0usize;
        while self.rows().len() - drop > 1 && self.mirror_bytes > target {
            let bytes = approx_item_bytes(&self.rows[self.head + drop]);
            dropped_bytes = dropped_bytes.saturating_add(bytes);
            self.mirror_bytes = self.mirror_bytes.saturating_sub(bytes);
            drop += 1;
        }
        if drop > 0 {
            self.head += drop;
            self.trimmed_bytes = self.trimmed_bytes.saturating_add(dropped_bytes);
        }
        if self.head > 0 {
            self.rows.drain(..self.head);
            self.head = 0;
            self.trimmed_bytes = 0;
        }
        before.saturating_sub(self.retained_bytes())
    }

    /// Append an item, assigning the next sequence. Assistant chunks that
    /// continue the previous assistant message are folded into it (text
    /// concatenated, sequence kept); tool-call updates for an existing
    /// `call_id` are merged in place.
    pub fn append(&mut self, item: TimelineItem) -> &TimelineItem {
        self.append_inner(item, None, None)
    }

    /// Fold a chunk of items in place, assigning sequences
    /// exactly as repeated [`TimelineProjection::append`]
    /// calls would, and return the folded row for each item
    /// (the rows a JSONL batch write persists) plus a
    /// checkpoint that rolls the whole chunk back. The
    /// caller writes the folded rows durably and either
    /// drops the checkpoint or rolls back on failure, so a
    /// failed chunk never advances the mirror — without
    /// cloning the mirror per row (or per chunk).
    pub(crate) fn append_batch(
        &mut self,
        items: Vec<TimelineItem>,
    ) -> (Vec<TimelineItem>, ProjectionCheckpoint) {
        let mut checkpoint = ProjectionCheckpoint::new(self);
        let folded = items
            .into_iter()
            .map(|item| self.append_inner(item, None, Some(&mut checkpoint)).clone())
            .collect();
        (folded, checkpoint)
    }

    /// Undo one [`TimelineProjection::append_batch`]: batch
    /// rows drop, trimmed pre-batch rows return to the front,
    /// folded pre-batch rows restore their originals, and
    /// the counters rewind. The checkpoint must be the one
    /// the batch returned and no other append may have run
    /// since (the per-agent timeline lock guarantees both on
    /// the fork copy path).
    pub(crate) fn rollback(&mut self, checkpoint: ProjectionCheckpoint) {
        // Compaction was suppressed during the batch, so the
        // pre-batch rows are still exactly where they were:
        // truncating the batch rows and rewinding the head
        // restores trimmed and surviving rows alike.
        self.rows
            .truncate(checkpoint.initial_head + checkpoint.initial_len);
        self.head = checkpoint.initial_head;
        debug_assert_eq!(self.rows().len(), checkpoint.initial_len);
        for (ordinal, original) in checkpoint.mutated_initial {
            if let Some(row) = self.rows.get_mut(checkpoint.initial_head + ordinal) {
                *row = original;
            }
        }
        self.next_seq = checkpoint.next_seq;
        self.mirror_bytes = checkpoint.mirror_bytes;
        self.trimmed_bytes = checkpoint.trimmed_bytes;
    }

    /// Append an entry already durably stored in SQLite with source
    /// sequence `stored_seq`, folding exactly like [`TimelineProjection::append`].
    ///
    /// SQLite consumes one source sequence per appended entry even when
    /// the entry folds into an existing row, so a new row takes
    /// `stored_seq` (not `next_seq + 1`) and the counter advances to at
    /// least `stored_seq` in every case — otherwise the mirror's rows
    /// would drift behind the durable sequence after each folded chunk.
    pub fn append_stored(&mut self, item: TimelineItem, stored_seq: u64) -> &TimelineItem {
        self.append_inner(item, Some(stored_seq), None)
    }

    fn append_inner(
        &mut self,
        mut item: TimelineItem,
        stored_seq: Option<u64>,
        mut checkpoint: Option<&mut ProjectionCheckpoint>,
    ) -> &TimelineItem {
        // A folded entry still consumes its SQLite source sequence.
        if let Some(seq) = stored_seq {
            self.next_seq = self.next_seq.max(seq);
        }
        // Tool-call update: fold into the existing row with this
        // call_id — but only within the current provider segment.
        // A `provider_switch` marker ends tool-call identity (the
        // SQLite backend clears `identity_live` for tool calls at
        // the marker): the new provider may reuse a call_id, and
        // folding across the marker would rewrite the previous
        // provider's row instead of opening a new one.
        if let Some(call_id) = item.tool_call_id() {
            // One reverse scan, stopping at whichever comes
            // first: the matching call (fold into it) or the
            // segment's provider-switch marker (no fold).
            // The previous two scans (find the marker, then
            // find the call) each walked the whole mirror,
            // so a stream of tool updates against a full
            // mirror was quadratic in the cap.
            let live = self.rows();
            let mut found = None;
            for (rev_idx, row) in live.iter().rev().enumerate() {
                if matches!(row.kind, TimelineKind::ProviderSwitch { .. }) {
                    break;
                }
                if row.tool_call_id() == Some(call_id) {
                    found = Some(live.len() - 1 - rev_idx);
                    break;
                }
            }
            if let Some(pos) = found {
                if let Some(checkpoint) = checkpoint.as_deref_mut() {
                    checkpoint.record_mutation(self.rows(), pos);
                }
                let physical = self.head + pos;
                let merged = merge_tool_call_items(&self.rows[physical], &item);
                self.mirror_bytes = self
                    .mirror_bytes
                    .saturating_sub(approx_item_bytes(&self.rows[physical]))
                    .saturating_add(approx_item_bytes(&merged));
                self.rows[physical] = merged;
                let pos = self.trim_mirror_protect(Some(pos), checkpoint);
                return &self.rows[self.head + pos];
            }
        }
        // Assistant continuation: fold into the previous row.
        if self
            .rows()
            .last()
            .is_some_and(|last| item.continues_assistant(last))
        {
            if let Some(checkpoint) = checkpoint.as_deref_mut() {
                checkpoint.record_mutation(self.rows(), self.rows().len() - 1);
            }
            let before = approx_item_bytes(self.rows().last().unwrap());
            let timestamp = item.timestamp;
            // Move the chunk text out and push it in place:
            // rebuilding the folded string per chunk copied
            // the whole accumulated text every time, which
            // is quadratic in the message length.
            if let TimelineKind::AssistantMessage { text: new_text, .. } = item.kind {
                let last = self.rows.last_mut().unwrap();
                if let TimelineKind::AssistantMessage { text, .. } = &mut last.kind {
                    text.push_str(&new_text);
                    // The durable row is content-bounded to
                    // 256 KiB; an unbounded fold concatenation
                    // would pin the mirror past every cap.
                    // Keep the tail (most recent text) on a
                    // char boundary.
                    const MAX_FOLDED_TEXT: usize = 256 * 1024;
                    if text.len() > MAX_FOLDED_TEXT {
                        let mut start = text.len() - MAX_FOLDED_TEXT;
                        while !text.is_char_boundary(start) {
                            start += 1;
                        }
                        text.drain(..start);
                    }
                }
                last.timestamp = timestamp;
            }
            self.mirror_bytes = self
                .mirror_bytes
                .saturating_sub(before)
                .saturating_add(approx_item_bytes(self.rows().last().unwrap()));
            let pos = self.rows().len() - 1;
            let pos = self.trim_mirror_protect(Some(pos), checkpoint);
            return &self.rows[self.head + pos];
        }
        let seq = match stored_seq {
            Some(seq) => seq,
            None => {
                // Checked: a counter seeded at the top of the
                // range (corrupt JSONL) must never wrap to 0/1
                // and re-assign seqs over existing rows. The
                // JSONL append path refuses such a seed before
                // reaching here; saturating is the last line of
                // defense for direct `with_next_seq` callers.
                self.next_seq = self
                    .next_seq
                    .checked_add(1)
                    .unwrap_or(MAX_TIMELINE_SEQ)
                    .min(MAX_TIMELINE_SEQ);
                self.next_seq
            }
        };
        item.seq = seq;
        self.mirror_bytes = self.mirror_bytes.saturating_add(approx_item_bytes(&item));
        self.rows.push(item);
        let pos = self.rows().len() - 1;
        let pos = self.trim_mirror_protect(Some(pos), checkpoint);
        &self.rows[self.head + pos]
    }

    /// Fetch a page of rows (authoritative catch-up): `after_seq` is
    /// exclusive; at most `limit` rows, oldest first.
    pub fn fetch_page(&self, after_seq: u64, limit: usize) -> Vec<&TimelineItem> {
        self.rows()
            .iter()
            .filter(|r| r.seq > after_seq)
            .take(limit)
            .collect()
    }
}

// ---------------------------------------------------------------------------
// Durable timeline store (JSONL per agent)
// ---------------------------------------------------------------------------

/// Append-only JSONL timeline store at `$HOME/timeline/{agent_id}.jsonl`.
/// The TS daemon uses SQLite (`timeline_*` tables in `paseo.db`); the JSONL
/// store keeps the same row shape and is the fallback durable backend for
/// the Rust core when `paseo.db` cannot be opened — the orchestrator's
/// write path is SQLite by default (see `crate::orchestrator`), and this
/// store only sees writes while SQLite is unavailable for a process.
#[derive(Debug, Clone)]
pub struct TimelineStore {
    root: PathBuf,
}

/// Which slice of a JSONL timeline a windowed load retains.
/// Retention is bounded by the window size (plus one folded
/// update per retained seq), never by the full history; the
/// scan itself streams line by line.
#[derive(Debug, Clone, Copy)]
pub(crate) enum TimelineWindow {
    All,
    /// The `n` largest seqs.
    Tail(usize),
    /// The `limit` smallest seqs greater than `seq`.
    After {
        seq: u64,
        limit: usize,
    },
    /// The `limit` smallest seqs at or after `seq` (the fork
    /// copy's first page: `seq` 0 keeps a mirror row the
    /// full load would have included).
    AtOrAfter {
        seq: u64,
        limit: usize,
    },
    /// The `limit` largest seqs smaller than `seq`.
    Before {
        seq: u64,
        limit: usize,
    },
}

/// A windowed JSONL load: retained rows ascending by seq,
/// plus the true min/max seq over every typed row in the
/// file (retained or not), so callers can answer gap /
/// hasOlder / hasNewer without holding the full history.
pub(crate) struct WindowedRows {
    pub rows: Vec<TimelineItem>,
    pub min_seq: Option<u64>,
    pub max_seq: Option<u64>,
}

/// A streaming rewind-cut scan (see
/// [`TimelineStore::scan_rewind`]): cut seq, user ordinal
/// before it, typed rows removed at/after it, the merged
/// max seq (the mirror's sequence floor after the cut), and
/// the bounded on-disk window at/below the cut.
pub(crate) struct RewindScan {
    pub cut_seq: u64,
    pub ordinal: usize,
    pub removed: usize,
    pub max_seq: Option<u64>,
    pub disk_rows: Vec<TimelineItem>,
    /// Joined provider text when the cut heads a joined
    /// batch (loop 59 unit 6); see `RewindCut::text`.
    pub joined_text: Option<String>,
}

impl TimelineStore {
    pub fn new(home: impl Into<PathBuf>) -> Self {
        TimelineStore {
            root: home.into().join("timeline"),
        }
    }

    pub fn path_for(&self, agent_id: &str) -> PathBuf {
        self.root.join(format!("{agent_id}.jsonl"))
    }

    pub fn append(&self, agent_id: &str, item: &TimelineItem) -> std::io::Result<()> {
        self.append_batch(agent_id, std::slice::from_ref(item))
    }

    /// Append a chunk of folded rows with one torn-tail
    /// repair, one open, and one `sync_data` (the fork copy's
    /// JSONL path; per-row appends paid a repair scan and a
    /// sync per row). Every seq is validated before the file
    /// is touched, and a write/sync failure truncates the
    /// file back to its pre-batch length, so a failed chunk
    /// leaves no partial lines behind for the mirror rollback
    /// to disagree with. A crash mid-batch can still leave a
    /// torn tail, which the next append repairs and the fork
    /// journal reconciliation discards with the unpublished
    /// timeline.
    pub fn append_batch(&self, agent_id: &str, items: &[TimelineItem]) -> std::io::Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        // Never write a row the loader would call corrupt
        // (seq 0 is the unassigned placeholder).
        for item in items {
            if !is_valid_stored_seq(item.seq) {
                return Err(corrupt_seq_error(agent_id, item.seq));
            }
        }
        let root_existed = self.root.is_dir();
        agents_fs::ensure_private_dir(&self.root)?;
        let path = self.path_for(agent_id);
        use std::io::Write as _;
        Self::repair_torn_tail(&path, crate::line_reader::MAX_STDIO_LINE_BYTES as u64)?;
        // Regular-file append: a FIFO planted at the timeline
        // path must error, not block the append forever.
        let mut file = agents_fs::regular_file::open_private_regular_file_append(&path)?;
        let original_len = file.metadata()?.len();
        // First append to a new (or still-empty) file: the
        // directory entry itself is not durable until the
        // parent directory is fsynced — `sync_data` alone
        // can leave an acknowledged first row in a file
        // that vanishes on power loss. A timeline root this
        // append created needs its own parent synced for
        // the same reason. Later appends only extend an
        // already-durable entry, so they skip both.
        let sync_parents = original_len == 0;
        let write_batch = |file: &mut std::fs::File| -> std::io::Result<()> {
            for item in items {
                let mut line = serde_json::to_string(item).map_err(std::io::Error::other)?;
                line.push('\n');
                file.write_all(line.as_bytes())?;
            }
            file.sync_data()?;
            if sync_parents {
                agents_fs::atomic_file::sync_parent_dir(&path)?;
                if !root_existed {
                    agents_fs::atomic_file::sync_parent_dir(&self.root)?;
                }
            }
            Ok(())
        };
        if let Err(e) = write_batch(&mut file) {
            // Best-effort truncate back: the caller rolls the
            // mirror back and surfaces `e` either way.
            let _ = file.set_len(original_len);
            let _ = file.sync_data();
            return Err(e);
        }
        Ok(())
    }

    /// Repair a torn tail (crash mid-append left no newline):
    /// a partial final line is truncated (it was never a
    /// complete record; keeping it would make it a corrupt
    /// middle line), a complete final line just gains its
    /// newline. The tail read is capped: a hostile/corrupt
    /// file with no newline for gigabytes must not be slurped
    /// whole to decide torn-vs-complete — past the cap it
    /// cannot be a record the loader would accept, so it is
    /// torn by definition and truncated unread.
    fn repair_torn_tail(path: &std::path::Path, cap: u64) -> std::io::Result<()> {
        use std::io::{Read as _, Seek as _, SeekFrom, Write as _};
        let meta = match std::fs::metadata(path) {
            Ok(meta) => meta,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        };
        if !meta.is_file() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("{} is not a regular file", path.display()),
            ));
        }
        if meta.len() == 0 {
            return Ok(());
        }
        let mut existing = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)?;
        existing.seek(SeekFrom::End(-1))?;
        let mut byte = [0u8; 1];
        existing.read_exact(&mut byte)?;
        if byte[0] == b'\n' {
            return Ok(());
        }
        // Scan backwards for the previous newline.
        let len = meta.len();
        let mut window_end = len;
        let tail_start;
        loop {
            let window_start = window_end.saturating_sub(64 * 1024);
            let mut buf = vec![0u8; (window_end - window_start) as usize];
            existing.seek(SeekFrom::Start(window_start))?;
            existing.read_exact(&mut buf)?;
            if let Some(pos) = buf.iter().rposition(|b| *b == b'\n') {
                tail_start = window_start + pos as u64 + 1;
                break;
            }
            if window_start == 0 {
                tail_start = 0;
                break;
            }
            window_end = window_start;
        }
        if len - tail_start > cap {
            existing.set_len(tail_start)?;
            return existing.sync_data();
        }
        let mut tail = vec![0u8; (len - tail_start) as usize];
        existing.seek(SeekFrom::Start(tail_start))?;
        existing.read_exact(&mut tail)?;
        // A complete JSON line is a complete record even when
        // its row type is unknown to this build — truncating
        // it would destroy a newer writer's row. Only a
        // partial (unparseable) tail is torn.
        if serde_json::from_slice::<Value>(&tail).is_ok() {
            existing.seek(SeekFrom::End(0))?;
            existing.write_all(b"\n")?;
        } else {
            existing.set_len(tail_start)?;
        }
        existing.sync_data()
    }

    pub fn load(&self, agent_id: &str) -> std::io::Result<Vec<TimelineItem>> {
        Ok(self.load_window(agent_id, TimelineWindow::All)?.rows)
    }

    /// Stream the JSONL file line by line (per-line cap,
    /// regular-file open so a FIFO errors instead of blocking,
    /// missing file = no lines). The callback receives each
    /// non-blank line plus whether it is the final line of a
    /// file with no trailing newline — the only line a torn
    /// append may have truncated, and so the only unparseable
    /// line a reader may skip.
    fn scan_lines<F>(&self, agent_id: &str, mut on_line: F) -> std::io::Result<()>
    where
        F: FnMut(&str, bool) -> std::io::Result<()>,
    {
        let path = self.path_for(agent_id);
        let mut file = match crate::open_regular_file(&path) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        };
        let torn_tail_possible = {
            use std::io::{Read as _, Seek as _, SeekFrom};
            let len = file.metadata()?.len();
            let torn = len > 0 && file.seek(SeekFrom::End(-1)).is_ok() && {
                let mut byte = [0u8; 1];
                file.read_exact(&mut byte).is_ok() && byte[0] != b'\n'
            };
            file.seek(SeekFrom::Start(0))?;
            torn
        };
        let mut reader = std::io::BufReader::new(file);
        let mut pending =
            read_line_capped_sync(&mut reader, crate::line_reader::MAX_STDIO_LINE_BYTES as u64)?;
        while let Some(line) = pending.take() {
            pending = read_line_capped_sync(
                &mut reader,
                crate::line_reader::MAX_STDIO_LINE_BYTES as u64,
            )?;
            if line.trim().is_empty() {
                continue;
            }
            on_line(&line, pending.is_none() && torn_tail_possible)?;
        }
        Ok(())
    }

    pub(crate) fn load_window(
        &self,
        agent_id: &str,
        window: TimelineWindow,
    ) -> std::io::Result<WindowedRows> {
        // The store is append-only, but the projection folds continuations
        // in place: an update to an existing row is appended as a new line
        // with the SAME seq. Loading keeps the last line per seq (the
        // folded version), mirroring the SQLite backend's fold behaviour.
        // A windowed load retains only its slice: eviction sets a
        // watermark so a later folded update to an evicted seq
        // cannot re-enter and displace a retained row.
        let mut retained: std::collections::BTreeMap<u64, TimelineItem> =
            std::collections::BTreeMap::new();
        let mut min_seq: Option<u64> = None;
        let mut max_seq: Option<u64> = None;
        let mut low_watermark: u64 = 0;
        let mut high_watermark: u64 = u64::MAX;
        let mut unknown_type_rows = 0usize;
        self.scan_lines(agent_id, |line, torn_tail| {
            let item = match serde_json::from_str::<TimelineItem>(line) {
                Ok(item) => item,
                Err(error) => {
                    // Unknown row type (newer/foreign writer):
                    // skip that row with a warning and keep the
                    // rest of the history; the row stays on disk
                    // for a build that understands it.
                    #[derive(serde::Deserialize)]
                    struct TypeHead<'a> {
                        #[serde(rename = "type", borrow)]
                        item_type: Option<&'a str>,
                    }
                    let unknown_type = serde_json::from_str::<TypeHead>(line)
                        .ok()
                        .and_then(|head| head.item_type)
                        .filter(|t| !is_known_timeline_item_type(t));
                    if let Some(item_type) = unknown_type {
                        unknown_type_rows += 1;
                        if unknown_type_rows == 1 {
                            eprintln!(
                                "warning: skipping timeline row with unknown type \
                                 '{}' for agent {}",
                                agents_text::log_sanitize::sanitize_log_field(item_type),
                                agents_text::log_sanitize::sanitize_log_field(agent_id),
                            );
                        }
                        return Ok(());
                    }
                    // Torn final append: keep every complete row
                    // instead of failing the whole history. A
                    // corrupt line with more lines after it is
                    // still an error.
                    if torn_tail {
                        return Ok(());
                    }
                    return Err(std::io::Error::other(error));
                }
            };
            if !is_valid_stored_seq(item.seq) {
                return Err(corrupt_seq_error(agent_id, item.seq));
            }
            min_seq = Some(min_seq.map_or(item.seq, |m: u64| m.min(item.seq)));
            max_seq = Some(max_seq.map_or(item.seq, |m: u64| m.max(item.seq)));
            let (eligible, cap, evict_smallest) = match window {
                TimelineWindow::All => (true, usize::MAX, true),
                TimelineWindow::Tail(n) => (true, n, true),
                TimelineWindow::After { seq, limit } => (item.seq > seq, limit, false),
                TimelineWindow::AtOrAfter { seq, limit } => (item.seq >= seq, limit, false),
                TimelineWindow::Before { seq, limit } => (item.seq < seq, limit, true),
            };
            if !eligible || cap == 0 {
                return Ok(());
            }
            if !retained.contains_key(&item.seq)
                && (item.seq <= low_watermark || item.seq >= high_watermark)
            {
                return Ok(());
            }
            retained.insert(item.seq, item);
            while retained.len() > cap {
                if evict_smallest {
                    let evicted = *retained.keys().next().expect("non-empty");
                    retained.remove(&evicted);
                    low_watermark = low_watermark.max(evicted);
                } else {
                    let evicted = *retained.keys().next_back().expect("non-empty");
                    retained.remove(&evicted);
                    high_watermark = high_watermark.min(evicted);
                }
            }
            Ok(())
        })?;
        if unknown_type_rows > 1 {
            eprintln!(
                "warning: skipped {unknown_type_rows} timeline rows with unknown types for agent {}",
                agents_text::log_sanitize::sanitize_log_field(agent_id),
            );
        }
        Ok(WindowedRows {
            rows: retained.into_values().collect(),
            min_seq,
            max_seq,
        })
    }

    /// Streaming rewind-cut scan over the JSONL fallback,
    /// merged with the live mirror (mirror wins a shared seq,
    /// as in the merged window loads): the first user row
    /// carrying `message_id` by seq is the cut (duplicates
    /// after it retire with it), `ordinal` counts user rows
    /// before it, `removed` counts typed rows at/after it.
    /// Retention is one small flag per distinct seq (folded
    /// updates replace their seq's flag, last line wins) plus
    /// the bounded tail window below — never the full rows or
    /// their text. `disk_rows` holds the on-disk window of
    /// the `tail_cap + 1` largest seqs at/below the cut (the
    /// target row when it is on disk, plus the tail before
    /// it); the caller merges mirror rows over it and trims
    /// to `tail_cap`. `Ok(None)` when no user row carries the
    /// id. A corrupt line errors like a windowed load; the
    /// caller falls back to the mirror alone, as the merged
    /// loads do.
    pub(crate) fn scan_rewind(
        &self,
        agent_id: &str,
        message_id: &str,
        mirror: &[TimelineItem],
        tail_cap: usize,
    ) -> std::io::Result<Option<RewindScan>> {
        #[derive(Clone, Copy, PartialEq)]
        enum RowFlag {
            Other,
            User,
            Target,
        }
        // Head-only row shape: seq/type/id, no text retention.
        #[derive(Deserialize)]
        struct RowHead {
            seq: u64,
            #[serde(rename = "type")]
            item_type: String,
            #[serde(default)]
            message_id: Option<String>,
            #[serde(default)]
            batch_id: Option<String>,
        }
        let mut flags: std::collections::HashMap<u64, (RowFlag, Option<String>)> =
            std::collections::HashMap::new();
        self.scan_lines(agent_id, |line, torn_tail| {
            let head = match serde_json::from_str::<RowHead>(line) {
                Ok(head) => head,
                Err(error) => {
                    let unknown_type = serde_json::from_str::<Value>(line)
                        .ok()
                        .and_then(|v| v.get("type").and_then(Value::as_str).map(str::to_string))
                        .filter(|t| !is_known_timeline_item_type(t));
                    if unknown_type.is_some() || torn_tail {
                        return Ok(());
                    }
                    return Err(std::io::Error::other(error));
                }
            };
            if !is_known_timeline_item_type(&head.item_type) {
                return Ok(());
            }
            if !is_valid_stored_seq(head.seq) {
                return Err(corrupt_seq_error(agent_id, head.seq));
            }
            let flag = if head.item_type != "user_message" {
                RowFlag::Other
            } else if head.message_id.as_deref() == Some(message_id) {
                RowFlag::Target
            } else {
                RowFlag::User
            };
            let batch_id = (flag != RowFlag::Other).then_some(head.batch_id).flatten();
            flags.insert(head.seq, (flag, batch_id));
            Ok(())
        })?;
        for item in mirror {
            let (flag, batch_id) = match &item.kind {
                TimelineKind::UserMessage {
                    message_id: m,
                    batch_id,
                    ..
                } if m == message_id => (RowFlag::Target, batch_id.clone()),
                TimelineKind::UserMessage { batch_id, .. } => (RowFlag::User, batch_id.clone()),
                _ => (RowFlag::Other, None),
            };
            flags.insert(item.seq, (flag, batch_id));
        }
        let Some(cut_seq) = flags
            .iter()
            .filter(|(_, (flag, _))| *flag == RowFlag::Target)
            .map(|(seq, _)| *seq)
            .min()
        else {
            return Ok(None);
        };
        // Grouped ordinal (loop 59 unit 6): consecutive user
        // rows sharing a batch id count once.
        let mut user_seqs: Vec<u64> = flags
            .iter()
            .filter(|(seq, (flag, _))| **seq < cut_seq && *flag != RowFlag::Other)
            .map(|(seq, _)| *seq)
            .collect();
        user_seqs.sort_unstable();
        let mut ordinal = 0usize;
        let mut prev_batch: Option<&str> = None;
        for seq in &user_seqs {
            let batch = flags[seq].1.as_deref();
            if batch.is_none() || batch != prev_batch {
                ordinal += 1;
            }
            prev_batch = batch;
        }
        // Non-head batch member: its ordinal is the group's
        // index (the head already counted above).
        if let Some(target_batch) = flags.get(&cut_seq).and_then(|(_, b)| b.as_deref()) {
            if prev_batch == Some(target_batch) {
                ordinal -= 1;
            }
        }
        let removed = flags.keys().filter(|seq| **seq >= cut_seq).count();
        let max_seq = flags.keys().max().copied();
        // One bounded window pass for the target row + tail:
        // the largest `tail_cap + 1` on-disk seqs at/below the
        // cut. The mirror may hold the target instead (or
        // override it); the caller resolves that merge.
        let disk_rows = self
            .load_window(
                agent_id,
                TimelineWindow::Before {
                    seq: cut_seq.saturating_add(1),
                    limit: tail_cap.saturating_add(1),
                },
            )?
            .rows;
        // Batch head: joined provider text from the group
        // members at/after the cut (disk window merged with
        // the mirror, mirror wins a shared seq).
        let joined_text = flags
            .get(&cut_seq)
            .and_then(|(_, batch)| batch.clone())
            .and_then(|batch_id| {
                let is_head = user_seqs
                    .last()
                    .is_none_or(|seq| flags[seq].1.as_deref() != Some(batch_id.as_str()));
                if !is_head {
                    return None;
                }
                let after = self
                    .load_window(
                        agent_id,
                        TimelineWindow::AtOrAfter {
                            seq: cut_seq,
                            limit: 128,
                        },
                    )
                    .ok()?
                    .rows;
                let mut by_seq: std::collections::BTreeMap<u64, TimelineItem> =
                    std::collections::BTreeMap::new();
                for row in after {
                    by_seq.insert(row.seq, row);
                }
                for item in mirror {
                    if item.seq >= cut_seq {
                        by_seq.insert(item.seq, item.clone());
                    }
                }
                let texts: Vec<String> = by_seq
                    .values()
                    .filter_map(|row| match &row.kind {
                        TimelineKind::UserMessage {
                            text, batch_id: b, ..
                        } if b.as_deref() == Some(batch_id.as_str()) => Some(text.clone()),
                        _ => None,
                    })
                    .collect();
                (texts.len() > 1).then(|| texts.join("\n"))
            });
        Ok(Some(RewindScan {
            cut_seq,
            ordinal,
            removed,
            max_seq,
            disk_rows,
            joined_text,
        }))
    }

    /// Highest `seq` present in the file, counting rows whose
    /// type this build does not understand (typed `load` skips
    /// those, but their seqs are taken: seeding a projection
    /// from typed rows alone could re-assign an unknown row's
    /// seq and collide with it). Unparseable lines contribute
    /// nothing (a torn tail is truncated by the next append,
    /// so its seq is not taken); a missing file reads as 0. A
    /// parseable row whose `seq` is missing, not an unsigned
    /// integer, or out of the valid stored range is corruption
    /// and errors: silently ignoring it would seed the
    /// projection under a taken seq.
    pub fn max_seq(&self, agent_id: &str) -> std::io::Result<u64> {
        let mut max_seq = 0u64;
        self.scan_lines(agent_id, |line, _torn_tail| {
            if let Ok(value) = serde_json::from_str::<Value>(line) {
                let seq = value
                    .get("seq")
                    .and_then(Value::as_u64)
                    .filter(|seq| is_valid_stored_seq(*seq))
                    .ok_or_else(|| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            format!(
                                "corrupt timeline seq in JSONL row for agent {agent_id}: {}",
                                value
                                    .get("seq")
                                    .map_or("missing".to_string(), |v| v.to_string())
                            ),
                        )
                    })?;
                max_seq = max_seq.max(seq);
            }
            Ok(())
        })?;
        Ok(max_seq)
    }

    pub fn clear(&self, agent_id: &str) -> std::io::Result<()> {
        let path = self.path_for(agent_id);
        if path.exists() {
            agents_fs::atomic_file::remove_file_durable(&path)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assistant(message_id: &str, text: &str, turn: &str) -> TimelineItem {
        TimelineItem::new(
            Some(turn.into()),
            TimelineKind::AssistantMessage {
                message_id: message_id.into(),
                text: text.into(),
            },
        )
    }

    #[test]
    fn projection_batch_fold_matches_appends_and_rolls_back() {
        // Pre-batch mirror at the row cap, ending in a tool
        // call and an assistant row the batch folds into, so
        // the batch exercises every rollback leg: mutated
        // pre-batch rows, new rows, and cap trims draining
        // pre-batch rows from the front.
        let tool = |status: &str| {
            TimelineItem::new(
                Some("t1".into()),
                TimelineKind::ToolCall {
                    call_id: "c1".into(),
                    name: "bash".into(),
                    input: Some(serde_json::json!({ "command": "ls" })),
                    status: Some(status.into()),
                    error: None,
                },
            )
        };
        let mut p = TimelineProjection::new();
        for i in 0..(MAX_MIRROR_ROWS - 2) {
            p.append(assistant(&format!("m{i}"), "x", "t1"));
        }
        p.append(tool("running"));
        p.append(assistant("tail", "Hel", "t1"));
        assert_eq!(p.rows().len(), MAX_MIRROR_ROWS);
        let before = serde_json::to_string(p.rows()).unwrap();
        let before_next_seq = p.next_seq();

        let batch = vec![
            assistant("tail", "lo", "t1"),
            tool("completed"),
            assistant("new-1", "one", "t1"),
            assistant("new-2", "two", "t1"),
            assistant("new-3", "three", "t1"),
        ];
        // Batch fold equals one-by-one appends on a clone.
        let mut oracle = p.clone();
        let oracle_folded: Vec<TimelineItem> = batch
            .iter()
            .cloned()
            .map(|item| oracle.append(item).clone())
            .collect();
        let (folded, checkpoint) = p.append_batch(batch);
        assert_eq!(
            serde_json::to_string(&folded).unwrap(),
            serde_json::to_string(&oracle_folded).unwrap()
        );
        assert_eq!(
            serde_json::to_string(p.rows()).unwrap(),
            serde_json::to_string(oracle.rows()).unwrap()
        );
        assert_eq!(p.next_seq(), oracle.next_seq());

        // Rollback restores the exact pre-batch mirror.
        p.rollback(checkpoint);
        assert_eq!(serde_json::to_string(p.rows()).unwrap(), before);
        assert_eq!(p.next_seq(), before_next_seq);
    }

    #[test]
    fn jsonl_append_batch_validates_before_writing() {
        let dir = tempfile::tempdir().unwrap();
        let store = TimelineStore::new(dir.path());
        let mut good = assistant("m1", "hi", "t1");
        good.seq = 1;
        store
            .append_batch("a1", std::slice::from_ref(&good))
            .unwrap();
        // A corrupt seq anywhere in the batch writes nothing.
        let mut bad = assistant("m2", "bad", "t1");
        bad.seq = 0;
        let mut later = assistant("m3", "later", "t1");
        later.seq = 3;
        assert!(store.append_batch("a1", &[later, bad]).is_err());
        let rows = store.load("a1").unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].seq, 1);
        // Empty batch creates no file.
        store.append_batch("empty", &[]).unwrap();
        assert!(!store.path_for("empty").exists());
    }

    #[test]
    fn jsonl_first_append_creates_timeline_dir_and_file() {
        // First append into a home with no `timeline/` yet:
        // it creates the root and the file and fsyncs both
        // parent directories (not observable from userspace;
        // this pins the create-and-load path it rides on),
        // and a second append extends the same file.
        let dir = tempfile::tempdir().unwrap();
        let store = TimelineStore::new(dir.path());
        assert!(!dir.path().join("timeline").exists());
        let mut first = assistant("m1", "hi", "t1");
        first.seq = 1;
        store.append("a1", &first).unwrap();
        assert!(store.path_for("a1").is_file());
        let mut second = assistant("m2", "again", "t1");
        second.seq = 2;
        store.append("a1", &second).unwrap();
        let rows = store.load("a1").unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1].seq, 2);
        // A pre-existing empty file (created by an append
        // that crashed before writing) is a first append
        // too: it fills in place.
        std::fs::write(store.path_for("a2"), "").unwrap();
        store.append("a2", &first).unwrap();
        assert_eq!(store.load("a2").unwrap().len(), 1);
    }

    #[test]
    fn projection_folds_assistant_continuation() {
        let mut p = TimelineProjection::new();
        p.append(assistant("m1", "Hello ", "t1"));
        p.append(assistant("m1", "world", "t1"));
        assert_eq!(p.rows().len(), 1);
        assert_eq!(p.rows()[0].seq, 1);
        assert_eq!(p.rows()[0].assistant_text(), Some("Hello world"));
        // a different message id starts a new row
        p.append(assistant("m2", "New", "t1"));
        assert_eq!(p.rows().len(), 2);
        assert_eq!(p.rows()[1].seq, 2);
    }

    #[test]
    fn mirror_caps_rows_and_folded_text() {
        let mut p = TimelineProjection::new();
        for i in 0..(MAX_MIRROR_ROWS + 100) {
            p.append(assistant(&format!("m{i}"), "x", "t1"));
        }
        assert_eq!(p.rows().len(), MAX_MIRROR_ROWS);
        // Oldest trimmed, newest kept, seqs still monotonic.
        assert_eq!(p.rows()[0].seq, 101);
        assert_eq!(p.rows().last().unwrap().seq, (MAX_MIRROR_ROWS + 100) as u64);
        // Folded assistant text is bounded to the stored budget.
        let mut p = TimelineProjection::new();
        for _ in 0..4 {
            p.append(assistant("big", &"y".repeat(200 * 1024), "t1"));
        }
        assert_eq!(p.rows().len(), 1);
        assert!(p.rows()[0].assistant_text().unwrap().len() <= 256 * 1024);
        // from_stored_rows trims too (rewind rebuild path).
        let rows: Vec<TimelineItem> = (1..=(MAX_MIRROR_ROWS as u64 + 10))
            .map(|seq| {
                let mut item = assistant(&format!("s{seq}"), "x", "t1");
                item.seq = seq;
                item
            })
            .collect();
        let p = TimelineProjection::from_stored_rows(rows);
        assert_eq!(p.rows().len(), MAX_MIRROR_ROWS);
        assert_eq!(p.rows().last().unwrap().seq, MAX_MIRROR_ROWS as u64 + 10);
    }

    #[test]
    fn approx_item_bytes_charges_dense_value_per_node() {
        // A tool input of 10k zeros serializes to ~20 KiB
        // (inside the 64 KiB tool budget) but retains ~640 KiB
        // of node slots; the mirror must charge the retained
        // size or dense rows pin far past MAX_MIRROR_BYTES.
        let item = TimelineItem::new(
            Some("t1".into()),
            TimelineKind::ToolCall {
                call_id: "c1".into(),
                name: "bash".into(),
                input: Some(Value::Array(vec![Value::from(0); 10_000])),
                status: None,
                error: None,
            },
        );
        assert!(crate::provider::serialized_len_capped(&item, usize::MAX) < 64 * 1024);
        assert!(approx_item_bytes(&item) >= 10_000 * 64);
        // Kinds the old estimator charged as a flat 256 now
        // charge their real fields: metrics and provider
        // switch context included.
        let metrics = TimelineItem::new(
            None,
            TimelineKind::TurnMetrics {
                metrics: Some(
                    (0..100)
                        .map(|_| crate::agent::AgentMetric {
                            label: "l".into(),
                            value: "v".into(),
                            tooltip: None,
                        })
                        .collect(),
                ),
            },
        );
        assert!(approx_item_bytes(&metrics) >= 100 * 256);
        let switch = TimelineItem::new(
            None,
            TimelineKind::ProviderSwitch {
                from_provider: "a".into(),
                to_provider: "b".into(),
                from_model: None,
                to_model: None,
                from_session_id: None,
                to_session_id: None,
                context: Some(Value::Array(vec![Value::Null; 1_000])),
            },
        );
        assert!(approx_item_bytes(&switch) >= 1_000 * 64);
        // The projection total carries the dense charge.
        let mut p = TimelineProjection::new();
        p.append(item);
        assert!(p.retained_bytes() >= 10_000 * 64);
    }

    #[test]
    fn limit_timeline_item_bounds_oversize_and_passes_small() {
        let small = assistant("m1", "hello", "t1");
        let limited = limit_timeline_item(small);
        assert_eq!(limited.assistant_text(), Some("hello"));
        // Oversize assistant item: bounded to the 256 KiB budget
        // with the truncation marker, identity fields intact.
        let big = assistant("m2", &"x".repeat(1024 * 1024), "t1");
        let limited = limit_timeline_item(big);
        let serialized = serde_json::to_string(&limited).unwrap();
        assert!(
            serialized.len() <= 256 * 1024,
            "limited item {} bytes",
            serialized.len()
        );
        assert!(serialized.contains("truncated"), "marker present");
        assert!(serialized.contains("\"m2\""), "message id survives");
        // Idempotent.
        let again = limit_timeline_item(limited.clone());
        assert_eq!(
            serde_json::to_string(&again).unwrap(),
            serialized,
            "limiting twice is stable"
        );
        // Tool calls get the tighter 64 KiB budget.
        let tool = TimelineItem::new(
            Some("t1".into()),
            TimelineKind::ToolCall {
                call_id: "c1".into(),
                name: "bash".into(),
                input: Some(serde_json::json!({ "command": "y".repeat(200 * 1024) })),
                status: None,
                error: None,
            },
        );
        let limited = limit_timeline_item(tool);
        assert!(serde_json::to_string(&limited).unwrap().len() <= 64 * 1024);
    }

    #[test]
    fn jsonl_windowed_load_retains_only_the_slice() {
        // Planted assembled history: 100 rows, then folded
        // updates to an evicted seq (1) and a retained seq
        // (100). Windowed loads must keep only their slice,
        // apply the retained fold, ignore the evicted fold's
        // re-entry, and still report true bounds.
        let dir = tempfile::tempdir().unwrap();
        let store = TimelineStore::new(dir.path());
        for seq in 1..=100u64 {
            let mut item = assistant(&format!("m{seq}"), &format!("row {seq}"), "t1");
            item.seq = seq;
            store.append("a1", &item).unwrap();
        }
        for (seq, text) in [(1u64, "folded old"), (100, "folded new")] {
            let mut item = assistant(&format!("m{seq}"), text, "t1");
            item.seq = seq;
            store.append("a1", &item).unwrap();
        }
        let seqs = |rows: &[TimelineItem]| rows.iter().map(|r| r.seq).collect::<Vec<_>>();
        let tail = store.load_window("a1", TimelineWindow::Tail(3)).unwrap();
        assert_eq!(seqs(&tail.rows), vec![98, 99, 100]);
        assert_eq!(tail.rows[2].assistant_text(), Some("folded new"));
        assert_eq!((tail.min_seq, tail.max_seq), (Some(1), Some(100)));
        let after = store
            .load_window("a1", TimelineWindow::After { seq: 10, limit: 2 })
            .unwrap();
        assert_eq!(seqs(&after.rows), vec![11, 12]);
        assert_eq!((after.min_seq, after.max_seq), (Some(1), Some(100)));
        let before = store
            .load_window("a1", TimelineWindow::Before { seq: 50, limit: 2 })
            .unwrap();
        assert_eq!(seqs(&before.rows), vec![48, 49]);
        // Full load still applies both folds.
        let all = store.load("a1").unwrap();
        assert_eq!(all.len(), 100);
        assert_eq!(all[0].assistant_text(), Some("folded old"));
    }

    #[test]
    fn jsonl_rewind_scan_duplicate_ordinal_removed_and_tail() {
        // Planted assembled history with a duplicate user id
        // and a folded assistant update (same seq, later
        // line). The streaming scan must resolve the same cut
        // a full merged load would: first duplicate wins,
        // ordinal/removed count distinct seqs, the disk
        // window holds the target plus the bounded tail
        // before it, and the mirror can override a disk row.
        let dir = tempfile::tempdir().unwrap();
        let store = TimelineStore::new(dir.path());
        let user = |seq: u64, id: &str, text: &str| {
            let mut item = TimelineItem::new(
                Some("t1".into()),
                TimelineKind::UserMessage {
                    message_id: id.into(),
                    text: text.into(),
                    batch_id: None,
                },
            );
            item.seq = seq;
            item
        };
        for item in [
            user(1, "m1", "first"),
            {
                let mut item = assistant("a1", "Hel", "t1");
                item.seq = 2;
                item
            },
            user(3, "m2", "second"),
            user(4, "m1", "duplicate"),
            user(5, "m3", "last"),
        ] {
            store.append("a1", &item).unwrap();
        }
        // Folded update to seq 2.
        let mut folded = assistant("a1", "Hello", "t1");
        folded.seq = 2;
        store.append("a1", &folded).unwrap();

        let scan = store.scan_rewind("a1", "m2", &[], 10).unwrap().unwrap();
        assert_eq!(scan.cut_seq, 3);
        assert_eq!((scan.ordinal, scan.removed), (1, 3));
        assert_eq!(scan.max_seq, Some(5));
        assert_eq!(
            scan.disk_rows.iter().map(|r| r.seq).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert_eq!(scan.disk_rows[1].assistant_text(), Some("Hello"));
        // Bounded tail: cap 1 keeps only seq 2 plus the target.
        let scan = store.scan_rewind("a1", "m2", &[], 1).unwrap().unwrap();
        assert_eq!(
            scan.disk_rows.iter().map(|r| r.seq).collect::<Vec<_>>(),
            vec![2, 3]
        );
        // First duplicate wins; last row ordinal counts all users.
        let scan = store.scan_rewind("a1", "m1", &[], 0).unwrap().unwrap();
        assert_eq!((scan.cut_seq, scan.ordinal, scan.removed), (1, 0, 5));
        let scan = store.scan_rewind("a1", "m3", &[], 0).unwrap().unwrap();
        assert_eq!((scan.cut_seq, scan.ordinal, scan.removed), (5, 3, 1));
        // Assistant id / unknown id: no cut.
        assert!(store.scan_rewind("a1", "a1", &[], 0).unwrap().is_none());
        assert!(store.scan_rewind("a1", "nope", &[], 0).unwrap().is_none());
        // Mirror override: seq 3 becomes a different user id
        // in the mirror, so m2 no longer resolves and the
        // mirror id cuts at seq 3 with the same counts.
        let mirror = vec![user(3, "m2-mirror", "second (mirror)")];
        assert!(store.scan_rewind("a1", "m2", &mirror, 0).unwrap().is_none());
        let scan = store
            .scan_rewind("a1", "m2-mirror", &mirror, 0)
            .unwrap()
            .unwrap();
        assert_eq!((scan.cut_seq, scan.ordinal, scan.removed), (3, 1, 3));
    }

    #[test]
    fn from_stored_rows_with_floor_never_regresses_next_seq() {
        // A rewind tail ending at seq 2 with a pre-cut floor
        // of 9: the next append assigns 10, never reusing a
        // retired seq. A floor below the tail max is inert.
        let rows: Vec<TimelineItem> = (1..=2u64)
            .map(|seq| {
                let mut item = assistant(&format!("s{seq}"), "x", "t1");
                item.seq = seq;
                item
            })
            .collect();
        let mut p = TimelineProjection::from_stored_rows_with_floor(rows.clone(), 9);
        assert_eq!(p.next_seq(), 9);
        assert_eq!(p.append(assistant("next", "y", "t1")).seq, 10);
        let p = TimelineProjection::from_stored_rows_with_floor(rows, 1);
        assert_eq!(p.next_seq(), 2);
    }

    #[test]
    fn jsonl_torn_tail_loads_and_append_repairs() {
        let dir = tempfile::tempdir().unwrap();
        let store = TimelineStore::new(dir.path());
        let mut first = assistant("m1", "hello", "t1");
        first.seq = 1;
        store.append("a1", &first).unwrap();
        // Simulate crash mid-append: partial line, no newline.
        use std::io::Write as _;
        let mut raw = std::fs::OpenOptions::new()
            .append(true)
            .open(store.path_for("a1"))
            .unwrap();
        raw.write_all(b"{\"seq\":2,\"kind\":").unwrap();
        drop(raw);
        let loaded = store.load("a1").unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].assistant_text(), Some("hello"));
        // Next append repairs the newline; history stays loadable.
        let mut second = assistant("m2", "world", "t1");
        second.seq = 3;
        store.append("a1", &second).unwrap();
        let loaded = store.load("a1").unwrap();
        assert_eq!(loaded.len(), 2);
        assert_eq!(loaded[1].assistant_text(), Some("world"));
    }

    #[test]
    fn append_stored_tracks_sqlite_source_sequences() {
        // SQLite consumes one source sequence per appended entry even when
        // the entry folds: user (1), chunk "Hel" (2), chunk "lo" (3,
        // folded into the row at seq 2). The mirror must hand the next
        // new row seq 4, not 3.
        let mut p = TimelineProjection::new();
        let user = TimelineItem::new(
            Some("t1".into()),
            TimelineKind::UserMessage {
                message_id: "u1".into(),
                text: "hi".into(),
                batch_id: None,
            },
        );
        p.append_stored(user, 1);
        p.append_stored(assistant("m1", "Hel", "t1"), 2);
        p.append_stored(assistant("m1", "lo", "t1"), 3);
        assert_eq!(p.rows().len(), 2);
        assert_eq!(p.rows()[1].seq, 2);
        assert_eq!(p.rows()[1].assistant_text(), Some("Hello"));
        p.append_stored(assistant("m2", "next", "t1"), 4);
        assert_eq!(p.rows().len(), 3);
        assert_eq!(p.rows()[2].seq, 4);
    }

    #[test]
    fn from_stored_rows_keeps_sequences() {
        let mut first = assistant("m1", "Hello", "t1");
        first.seq = 2;
        let mut user = TimelineItem::new(
            Some("t1".into()),
            TimelineKind::UserMessage {
                message_id: "u1".into(),
                text: "hi".into(),
                batch_id: None,
            },
        );
        user.seq = 1;
        let p = TimelineProjection::from_stored_rows(vec![user, first]);
        assert_eq!(p.rows().len(), 2);
        assert_eq!(p.rows()[1].seq, 2);
        assert_eq!(p.rows()[1].assistant_text(), Some("Hello"));
    }

    #[test]
    fn projection_merges_tool_call_updates() {
        let mut p = TimelineProjection::new();
        let call = TimelineItem::new(
            Some("t1".into()),
            TimelineKind::ToolCall {
                call_id: "c1".into(),
                name: "shell".into(),
                input: None,
                status: Some("running".into()),
                error: Some("stale".into()),
            },
        );
        p.append(call);
        // A failed update carrying no error must not resurrect the
        // stale previous error (contract merge semantics).
        let failed_no_error = TimelineItem::new(
            Some("t1".into()),
            TimelineKind::ToolCall {
                call_id: "c1".into(),
                name: "shell".into(),
                input: None,
                status: Some("failed".into()),
                error: None,
            },
        );
        p.append(failed_no_error);
        match &p.rows()[0].kind {
            TimelineKind::ToolCall { status, error, .. } => {
                assert_eq!(status.as_deref(), Some("failed"));
                assert_eq!(error, &None);
            }
            _ => panic!("expected tool call"),
        }
        let update = TimelineItem::new(
            Some("t1".into()),
            TimelineKind::ToolCall {
                call_id: "c1".into(),
                name: "shell".into(),
                input: None,
                status: Some("completed".into()),
                error: Some("stale".into()),
            },
        );
        p.append(update);
        assert_eq!(p.rows().len(), 1);
        match &p.rows()[0].kind {
            TimelineKind::ToolCall { status, error, .. } => {
                assert_eq!(status.as_deref(), Some("completed"));
                assert_eq!(error, &None); // completed clears the error
            }
            _ => panic!("expected tool call"),
        }
    }

    #[test]
    fn fetch_page_is_authoritative_catch_up() {
        let mut p = TimelineProjection::new();
        for i in 0..5 {
            p.append(assistant(&format!("m{i}"), "x", "t1"));
        }
        let page = p.fetch_page(2, 2);
        assert_eq!(page.len(), 2);
        assert_eq!(page[0].seq, 3);
        assert_eq!(page[1].seq, 4);
    }

    fn provider_switch() -> TimelineItem {
        TimelineItem::new(
            None,
            TimelineKind::ProviderSwitch {
                from_provider: "mock-a".into(),
                to_provider: "mock-b".into(),
                from_model: Some("a-1".into()),
                to_model: Some("b-1".into()),
                from_session_id: Some("sess-a".into()),
                to_session_id: Some("sess-b".into()),
                context: Some(serde_json::json!({
                    "includedItems": 2,
                    "truncated": false,
                    "charCount": 42,
                    "budgetChars": 100000,
                })),
            },
        )
    }

    #[test]
    fn provider_switch_serde_is_camel_case() {
        let value = serde_json::to_value(provider_switch()).unwrap();
        assert_eq!(value["type"], "provider_switch");
        assert_eq!(value["fromProvider"], "mock-a");
        assert_eq!(value["toProvider"], "mock-b");
        assert_eq!(value["fromModel"], "a-1");
        assert_eq!(value["toModel"], "b-1");
        assert_eq!(value["fromSessionId"], "sess-a");
        assert_eq!(value["toSessionId"], "sess-b");
        assert_eq!(value["context"]["includedItems"], 2);
        assert!(value.get("from_provider").is_none());
        let back: TimelineItem = serde_json::from_value(value).unwrap();
        assert!(matches!(
            back.kind,
            TimelineKind::ProviderSwitch { ref to_provider, .. } if to_provider == "mock-b"
        ));
        // Minimal marker (optional fields absent) and the
        // previous/next alias shape both read.
        let minimal: TimelineItem = serde_json::from_value(serde_json::json!({
            "seq": 3,
            "timestamp": "2026-12-13T00:00:00Z",
            "type": "provider_switch",
            "previousProvider": "claude",
            "nextProvider": "codex",
        }))
        .unwrap();
        assert!(matches!(
            minimal.kind,
            TimelineKind::ProviderSwitch {
                ref from_provider,
                ref to_provider,
                from_model: None,
                context: None,
                ..
            } if from_provider == "claude" && to_provider == "codex"
        ));
    }

    #[test]
    fn provider_switch_projection_and_jsonl_round_trip() {
        // The marker divides the projection: an assistant chunk after
        // it does not fold into the pre-switch row, even with the
        // same message id and turn.
        let mut p = TimelineProjection::new();
        p.append(assistant("m1", "before", "t1"));
        p.append(provider_switch());
        p.append(assistant("m1", "after", "t1"));
        assert_eq!(p.rows().len(), 3);
        assert_eq!(p.rows()[0].assistant_text(), Some("before"));
        assert_eq!(p.rows()[2].assistant_text(), Some("after"));

        let dir = tempfile::tempdir().unwrap();
        let store = TimelineStore::new(dir.path());
        let mut marker = provider_switch();
        marker.seq = 2;
        store.append("a1", &marker).unwrap();
        let loaded = store.load("a1").unwrap();
        assert_eq!(loaded.len(), 1);
        assert!(matches!(
            &loaded[0].kind,
            TimelineKind::ProviderSwitch { from_provider, to_provider, context, .. }
                if from_provider == "mock-a"
                    && to_provider == "mock-b"
                    && context.as_ref().unwrap()["charCount"] == 42
        ));
    }

    #[test]
    fn tool_call_not_folded_across_provider_switch() {
        // The new provider may reuse a call_id: its update must
        // open a new row after the marker, not rewrite the
        // previous provider's tool-call row (SQLite clears
        // identity_live for tool calls at the marker).
        let tool = |status: &str| {
            TimelineItem::new(
                Some("t1".into()),
                TimelineKind::ToolCall {
                    call_id: "c1".into(),
                    name: "shell".into(),
                    input: None,
                    status: Some(status.into()),
                    error: None,
                },
            )
        };
        let mut p = TimelineProjection::new();
        p.append(tool("running"));
        p.append(provider_switch());
        p.append(tool("completed"));
        assert_eq!(p.rows().len(), 3, "rows: {:?}", p.rows());
        match &p.rows()[0].kind {
            TimelineKind::ToolCall { status, .. } => {
                assert_eq!(
                    status.as_deref(),
                    Some("running"),
                    "pre-switch row untouched"
                )
            }
            other => panic!("expected tool call, got {other:?}"),
        }
        // A further update in the new segment folds into the
        // new row, not the pre-switch one.
        p.append(tool("failed"));
        assert_eq!(p.rows().len(), 3);
        match &p.rows()[2].kind {
            TimelineKind::ToolCall { status, .. } => {
                assert_eq!(status.as_deref(), Some("failed"))
            }
            other => panic!("expected tool call, got {other:?}"),
        }
    }

    #[test]
    fn tool_call_scan_stops_at_switch_and_finds_nearest() {
        // Equivalence for the single reverse scan: with a
        // long filler tail, an update whose call_id only
        // exists before the switch opens a new row (scan
        // stops at the marker), and once the new segment has
        // its own row for the call_id, updates fold into
        // that nearest row, never the pre-switch one.
        let tool = |call_id: &str, status: &str| {
            TimelineItem::new(
                Some("t1".into()),
                TimelineKind::ToolCall {
                    call_id: call_id.into(),
                    name: "bash".into(),
                    input: None,
                    status: Some(status.into()),
                    error: None,
                },
            )
        };
        let status_of = |p: &TimelineProjection, pos: usize| match &p.rows()[pos].kind {
            TimelineKind::ToolCall { status, .. } => status.clone(),
            other => panic!("expected tool call, got {other:?}"),
        };
        let mut p = TimelineProjection::new();
        p.append(tool("c1", "running"));
        p.append(provider_switch());
        for i in 0..500 {
            p.append(assistant(&format!("f{i}"), "x", "t1"));
        }
        // No c1 in the new segment yet: new row at the tail.
        let folded = p.append(tool("c1", "completed")).clone();
        assert_eq!(p.rows().len(), 503);
        assert_eq!(folded.seq, 503);
        assert_eq!(status_of(&p, 0).as_deref(), Some("running"));
        assert_eq!(status_of(&p, 502).as_deref(), Some("completed"));
        // Now the nearest c1 is the post-switch row: fold
        // into it in place, pre-switch row still untouched.
        for i in 0..500 {
            p.append(assistant(&format!("g{i}"), "x", "t1"));
        }
        let folded = p.append(tool("c1", "failed")).clone();
        assert_eq!(p.rows().len(), 1003);
        assert_eq!(folded.seq, 503, "fold keeps the post-switch row's seq");
        assert_eq!(status_of(&p, 0).as_deref(), Some("running"));
        assert_eq!(status_of(&p, 502).as_deref(), Some("failed"));
        // An unknown call_id with no switch in the mirror
        // scans to the front and opens a new row.
        let mut q = TimelineProjection::new();
        for i in 0..500 {
            q.append(assistant(&format!("f{i}"), "x", "t1"));
        }
        q.append(tool("nope", "running"));
        assert_eq!(q.rows().len(), 501);
        q.append(tool("nope", "completed"));
        assert_eq!(q.rows().len(), 501);
        assert_eq!(status_of(&q, 500).as_deref(), Some("completed"));
    }

    #[test]
    fn assistant_fold_truncation_matches_naive_oracle() {
        // Equivalence for in-place push_str folding: the
        // folded text must match the old rebuild-and-truncate
        // algorithm chunk for chunk, including multibyte
        // characters straddling the 256 KiB tail cut.
        const MAX_FOLDED_TEXT: usize = 256 * 1024;
        let naive_fold = |chunks: &[String]| {
            let mut text = String::new();
            for chunk in chunks {
                text = format!("{text}{chunk}");
                if text.len() > MAX_FOLDED_TEXT {
                    let mut start = text.len() - MAX_FOLDED_TEXT;
                    while !text.is_char_boundary(start) {
                        start += 1;
                    }
                    text.drain(..start);
                }
            }
            text
        };
        // Many small chunks, then large multibyte chunks
        // that push the fold past the cap repeatedly.
        let mut chunks: Vec<String> = (0..1000).map(|i| format!("chunk-{i};")).collect();
        chunks.push("é".repeat(100 * 1024));
        chunks.push("🦀".repeat(60 * 1024));
        chunks.push("x".repeat(300 * 1024));
        chunks.push("é".repeat(1000));
        let mut p = TimelineProjection::new();
        for chunk in &chunks {
            p.append(assistant("big", chunk, "t1"));
        }
        assert_eq!(p.rows().len(), 1);
        assert_eq!(p.rows()[0].seq, 1);
        assert_eq!(
            p.rows()[0].assistant_text().unwrap(),
            naive_fold(&chunks).as_str()
        );
        assert!(p.rows()[0].assistant_text().unwrap().len() <= MAX_FOLDED_TEXT);
    }

    #[test]
    fn rollback_after_compaction_and_batch_trimming_past_initial() {
        // Fill well past the cap so head-offset trims and
        // amortized compactions have both run, then fold a
        // batch large enough to trim every pre-batch row
        // (and some batch rows) with folds into pre-batch
        // rows first. Rollback must restore the exact
        // pre-batch mirror and sequence counter.
        let tool = |status: &str| {
            TimelineItem::new(
                Some("t1".into()),
                TimelineKind::ToolCall {
                    call_id: "c1".into(),
                    name: "bash".into(),
                    input: None,
                    status: Some(status.into()),
                    error: None,
                },
            )
        };
        let mut p = TimelineProjection::new();
        for i in 0..(MAX_MIRROR_ROWS + 2500) {
            p.append(assistant(&format!("m{i}"), "x", "t1"));
        }
        p.append(tool("running"));
        p.append(assistant("tail", "Hel", "t1"));
        assert_eq!(p.rows().len(), MAX_MIRROR_ROWS);
        let before = serde_json::to_string(p.rows()).unwrap();
        let before_next_seq = p.next_seq();

        let mut batch = vec![assistant("tail", "lo", "t1"), tool("completed")];
        for i in 0..(MAX_MIRROR_ROWS + 500) {
            batch.push(assistant(&format!("b{i}"), "y", "t1"));
        }
        // Batch fold equals one-by-one appends on a clone
        // (the clone drops the trimmed prefix, so this also
        // proves head state does not leak into semantics).
        let mut oracle = p.clone();
        let oracle_folded: Vec<TimelineItem> = batch
            .iter()
            .cloned()
            .map(|item| oracle.append(item).clone())
            .collect();
        let (folded, checkpoint) = p.append_batch(batch);
        assert_eq!(
            serde_json::to_string(&folded).unwrap(),
            serde_json::to_string(&oracle_folded).unwrap()
        );
        assert_eq!(
            serde_json::to_string(p.rows()).unwrap(),
            serde_json::to_string(oracle.rows()).unwrap()
        );

        p.rollback(checkpoint);
        assert_eq!(serde_json::to_string(p.rows()).unwrap(), before);
        assert_eq!(p.next_seq(), before_next_seq);
        // The mirror keeps working after rollback: the tail
        // fold and the next sequence are the pre-batch ones.
        let folded = p.append(assistant("tail", "lo", "t1")).clone();
        assert_eq!(folded.assistant_text(), Some("Hello"));
        assert_eq!(p.next_seq(), before_next_seq);
        let next = p.append(assistant("after", "z", "t1")).clone();
        assert_eq!(next.seq, before_next_seq + 1);
    }

    #[test]
    fn jsonl_unknown_row_type_skipped_corrupt_known_errors() {
        let dir = tempfile::tempdir().unwrap();
        let store = TimelineStore::new(dir.path());
        let mut first = assistant("m1", "before", "t1");
        first.seq = 1;
        let mut last = assistant("m2", "after", "t1");
        last.seq = 6;
        std::fs::create_dir_all(store.path_for("a1").parent().unwrap()).unwrap();
        std::fs::write(
            store.path_for("a1"),
            format!(
                "{}\n{{\"seq\":5,\"timestamp\":\"2026-12-16T00:00:00Z\",\"type\":\"future_kind\",\"payload\":1}}\n{}\n",
                serde_json::to_string(&first).unwrap(),
                serde_json::to_string(&last).unwrap()
            ),
        )
        .unwrap();
        // Unknown row skipped, known history survives; its seq
        // still counts for seeding so appends cannot collide.
        let loaded = store.load("a1").unwrap();
        assert_eq!(loaded.iter().map(|r| r.seq).collect::<Vec<_>>(), vec![1, 6]);
        assert_eq!(store.max_seq("a1").unwrap(), 6);

        // A malformed row of a known type is corruption, not a
        // forward-compat skip: load still errors.
        std::fs::write(
            store.path_for("a2"),
            format!(
                "{}\n{{\"seq\":2,\"timestamp\":\"2026-12-16T00:00:00Z\",\"type\":\"assistant_message\"}}\n",
                serde_json::to_string(&first).unwrap()
            ),
        )
        .unwrap();
        assert!(store.load("a2").is_err(), "corrupt known row must error");

        // An unknown-type final line without a newline is a
        // complete record: append repairs the newline and keeps
        // the row instead of truncating it as torn.
        std::fs::write(
            store.path_for("a3"),
            "{\"seq\":5,\"timestamp\":\"2026-12-16T00:00:00Z\",\"type\":\"future_kind\"}",
        )
        .unwrap();
        let mut next = assistant("m3", "next", "t1");
        next.seq = 7;
        store.append("a3", &next).unwrap();
        let raw = std::fs::read_to_string(store.path_for("a3")).unwrap();
        assert!(raw.contains("future_kind"), "unknown row kept: {raw}");
        assert_eq!(store.load("a3").unwrap().len(), 1);
    }

    #[test]
    fn jsonl_corrupt_seq_rejected_not_seeded() {
        let dir = tempfile::tempdir().unwrap();
        let store = TimelineStore::new(dir.path());
        std::fs::create_dir_all(store.path_for("a1").parent().unwrap()).unwrap();
        // seq 0 (unassigned placeholder), past-i64 seq, negative
        // seq, and a parseable row with no seq are all corrupt:
        // load/max_seq error instead of seeding a projection
        // that wraps or re-assigns over durable rows.
        for (agent, line) in [
            (
                "zero",
                r#"{"seq":0,"timestamp":"2026-12-16T00:00:00Z","type":"system","text":"x"}"#,
            ),
            (
                "huge",
                r#"{"seq":18446744073709551615,"timestamp":"2026-12-16T00:00:00Z","type":"system","text":"x"}"#,
            ),
            (
                "past-i64",
                r#"{"seq":9223372036854775807,"timestamp":"2026-12-16T00:00:00Z","type":"system","text":"x"}"#,
            ),
            (
                "negative",
                r#"{"seq":-1,"timestamp":"2026-12-16T00:00:00Z","type":"system","text":"x"}"#,
            ),
            (
                "missing",
                r#"{"timestamp":"2026-12-16T00:00:00Z","type":"system","text":"x"}"#,
            ),
        ] {
            std::fs::write(store.path_for(agent), format!("{line}\n")).unwrap();
            assert!(store.max_seq(agent).is_err(), "max_seq must reject {agent}");
            if agent != "missing" {
                assert!(store.load(agent).is_err(), "load must reject {agent}");
            }
        }
        // An unknown-type row with a corrupt seq still blocks
        // seeding (its seq would be taken), even though typed
        // load skips the row itself.
        std::fs::write(
            store.path_for("future"),
            "{\"seq\":18446744073709551615,\"timestamp\":\"2026-12-16T00:00:00Z\",\"type\":\"future_kind\"}\n",
        )
        .unwrap();
        assert!(store.max_seq("future").is_err());
        // Append refuses to write a corrupt seq in the first place.
        let mut item = assistant("m1", "hello", "t1");
        assert!(store.append("a1", &item).is_err(), "seq 0 append refused");
        item.seq = u64::MAX;
        assert!(
            store.append("a1", &item).is_err(),
            "huge seq append refused"
        );
        // Projection counter saturates instead of wrapping.
        let mut projection = TimelineProjection::with_next_seq(u64::MAX);
        let row = projection.append(assistant("m2", "hi", "t1")).clone();
        assert_eq!(row.seq, MAX_TIMELINE_SEQ, "no wrap to 0/1");
    }

    #[cfg(unix)]
    #[test]
    fn fifo_at_timeline_path_errors_instead_of_hanging() {
        // Load, seed scan, and append would each block forever
        // on a plain open of the FIFO; timeout-guard the thread
        // so a regression fails instead of wedging the suite.
        let dir = tempfile::tempdir().unwrap();
        let store = TimelineStore::new(dir.path());
        std::fs::create_dir_all(store.path_for("a1").parent().unwrap()).unwrap();
        let path = store.path_for("a1");
        let c_path = std::ffi::CString::new(path.to_string_lossy().as_bytes()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0);
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut item = assistant("m1", "hello", "t1");
            item.seq = 1;
            let results = (
                store.load("a1").is_err(),
                store.max_seq("a1").is_err(),
                store.append("a1", &item).is_err(),
            );
            let _ = tx.send(results);
        });
        let (load_err, seed_err, append_err) = rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("FIFO timeline opens must error, not hang");
        assert!(load_err && seed_err && append_err);
        assert!(!std::fs::metadata(&path).unwrap().is_file());
    }

    #[test]
    fn timeline_store_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let store = TimelineStore::new(dir.path());
        let mut item = assistant("m1", "hello", "t1");
        item.seq = 1;
        store.append("a1", &item).unwrap();
        let loaded = store.load("a1").unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].assistant_text(), Some("hello"));
        assert!(store.load("missing").unwrap().is_empty());
    }
    #[test]
    fn torn_tail_over_cap_truncated_unread() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.jsonl");
        std::fs::write(&path, format!("{{\"ok\":1}}\n{}", "x".repeat(5000))).unwrap();
        TimelineStore::repair_torn_tail(&path, 1024).unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "{\"ok\":1}\n");
        // Complete JSON tail under cap gains its newline.
        std::fs::write(&path, "{\"ok\":1}").unwrap();
        TimelineStore::repair_torn_tail(&path, 1024).unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "{\"ok\":1}\n");
    }
}

/// Read one line (without trailing newline) with allocation
/// bounded by `cap + 1`; `Ok(None)` at EOF.
// Kept beside its only caller tests below; moving it churns the file.
#[allow(clippy::items_after_test_module)]
pub(crate) fn read_line_capped_sync(
    reader: &mut impl std::io::BufRead,
    cap: u64,
) -> std::io::Result<Option<String>> {
    let mut bytes: Vec<u8> = Vec::new();
    loop {
        let buf = reader.fill_buf()?;
        if buf.is_empty() {
            break;
        }
        let (chunk, done) = match buf.iter().position(|b| *b == b'\n') {
            Some(pos) => (&buf[..=pos], true),
            None => (buf, false),
        };
        if bytes.len() as u64 + chunk.len() as u64 > cap + 1 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("line exceeds {cap} byte limit"),
            ));
        }
        bytes.extend_from_slice(chunk);
        let consumed = chunk.len();
        reader.consume(consumed);
        if done {
            break;
        }
    }
    if bytes.is_empty() {
        return Ok(None);
    }
    if bytes.len() as u64 > cap && !(bytes.len() as u64 == cap + 1 && bytes.last() == Some(&b'\n'))
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("line exceeds {cap} byte limit"),
        ));
    }
    while matches!(bytes.last(), Some(b'\n' | b'\r')) {
        bytes.pop();
    }
    String::from_utf8(bytes)
        .map(Some)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
}
