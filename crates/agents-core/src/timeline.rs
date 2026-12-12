//! Timeline: items, projection, stream coalescer, durable store.
//!
//! Ports `packages/agent-activity/src/timeline-projection.ts`
//! (assistant-entry merge, tool-call merge, source rows),
//! `packages/server/src/server/agent/agent-stream-coalescer.ts`
//! (deterministic coalescing core — also ported in Rust at
//! `crates/paseo-core-protocol/src/agent_stream_coalescer.rs`), and the
//! timeline ownership rules in `docs/timeline-sync.md`:
//! rows are append-only with epochs, sequence numbers are the client dedup
//! key, the default fetch page is 200 items.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::path::PathBuf;

/// Default timeline fetch page size.
pub const DEFAULT_FETCH_PAGE: usize = 200;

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
    let error = match status.as_deref() {
        Some("failed") => in_error.clone().or_else(|| error.clone()),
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
#[derive(Debug, Default)]
pub struct TimelineProjection {
    rows: Vec<TimelineItem>,
    next_seq: u64,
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
            rows: Vec::new(),
            next_seq,
        }
    }

    /// Build a mirror from rows already folded and sequenced by SQLite
    /// (e.g. after a rewind rebuild): rows are taken as-is, in order.
    /// `next_seq` is the highest row seq — a floor, not the last source
    /// sequence (a folded row's `seqEnd` can be higher); callers that
    /// append through SQLite use [`TimelineProjection::append_stored`],
    /// which advances the counter to the real stored sequence.
    pub fn from_stored_rows(rows: Vec<TimelineItem>) -> Self {
        let next_seq = rows.iter().map(|r| r.seq).max().unwrap_or(0);
        TimelineProjection { rows, next_seq }
    }

    pub fn rows(&self) -> &[TimelineItem] {
        &self.rows
    }

    /// Append an item, assigning the next sequence. Assistant chunks that
    /// continue the previous assistant message are folded into it (text
    /// concatenated, sequence kept); tool-call updates for an existing
    /// `call_id` are merged in place.
    pub fn append(&mut self, item: TimelineItem) -> &TimelineItem {
        self.append_inner(item, None)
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
        self.append_inner(item, Some(stored_seq))
    }

    fn append_inner(&mut self, mut item: TimelineItem, stored_seq: Option<u64>) -> &TimelineItem {
        // A folded entry still consumes its SQLite source sequence.
        if let Some(seq) = stored_seq {
            self.next_seq = self.next_seq.max(seq);
        }
        // Tool-call update: fold into the existing row with this call_id.
        if let Some(call_id) = item.tool_call_id().map(str::to_string) {
            if let Some(pos) = self
                .rows
                .iter()
                .rposition(|r| r.tool_call_id() == Some(call_id.as_str()))
            {
                let merged = merge_tool_call_items(&self.rows[pos], &item);
                self.rows[pos] = merged;
                return &self.rows[pos];
            }
        }
        // Assistant continuation: fold into the previous row.
        if let Some(last) = self.rows.last() {
            if item.continues_assistant(last) {
                let prev_text = last.assistant_text().unwrap_or("").to_string();
                let new_text = item.assistant_text().unwrap_or("").to_string();
                if let TimelineKind::AssistantMessage { text, .. } =
                    &mut self.rows.last_mut().unwrap().kind
                {
                    *text = format!("{prev_text}{new_text}");
                }
                self.rows.last_mut().unwrap().timestamp = item.timestamp;
                return self.rows.last().unwrap();
            }
        }
        let seq = match stored_seq {
            Some(seq) => seq,
            None => {
                self.next_seq += 1;
                self.next_seq
            }
        };
        item.seq = seq;
        self.rows.push(item);
        self.rows.last().unwrap()
    }

    /// Fetch a page of rows (authoritative catch-up): `after_seq` is
    /// exclusive; at most `limit` rows, oldest first.
    pub fn fetch_page(&self, after_seq: u64, limit: usize) -> Vec<&TimelineItem> {
        self.rows
            .iter()
            .filter(|r| r.seq > after_seq)
            .take(limit)
            .collect()
    }
}

// ---------------------------------------------------------------------------
// Stream coalescer
// ---------------------------------------------------------------------------

/// Deterministic stream-coalescing core.
///
/// Port of `AgentStreamCoalescer`
/// (`packages/server/src/server/agent/agent-stream-coalescer.ts`): per-agent
/// buffers in first-use order, empty-text drop before buffering, tool-call
/// updates folded in place by `callId`, terminal tool-call statuses
/// (`completed`/`failed`/`canceled`) flushing immediately, leading-edge
/// flush when no trailing window is pending and the last flush is at least
/// `window_ms` old (or never happened), trailing flush once per window at a
/// deadline fixed when the window opens.
///
/// The TS class uses OS timers and an `onFlush` callback; here time is
/// explicit (`now_ms` / `tick`) and flushes are returned values — the same
/// contract the Rust kernel port uses.
#[derive(Debug)]
pub struct AgentStreamCoalescer {
    window_ms: u64,
    buffers: HashMap<String, CoalescerBuffer>,
    order: Vec<String>,
}

#[derive(Debug)]
struct CoalescerBuffer {
    items: Vec<TimelineItem>,
    /// Deadline of the open trailing window, if any.
    deadline: Option<u64>,
    last_flush_at: Option<u64>,
    flushing: bool,
}

/// One flush: the buffered items for one agent, in order.
#[derive(Debug, Clone)]
pub struct Flush {
    pub agent_id: String,
    pub items: Vec<TimelineItem>,
}

impl AgentStreamCoalescer {
    pub fn new(window_ms: u64) -> Self {
        AgentStreamCoalescer {
            window_ms,
            buffers: HashMap::new(),
            order: Vec::new(),
        }
    }

    fn buffer_for(&mut self, agent_id: &str) -> &mut CoalescerBuffer {
        if !self.buffers.contains_key(agent_id) {
            self.order.push(agent_id.to_string());
            self.buffers.insert(
                agent_id.to_string(),
                CoalescerBuffer {
                    items: Vec::new(),
                    deadline: None,
                    last_flush_at: None,
                    flushing: false,
                },
            );
        }
        self.buffers.get_mut(agent_id).unwrap()
    }

    /// Append an item. Returns a flush when the item triggers one
    /// (leading-edge or terminal tool-call status).
    pub fn append(&mut self, agent_id: &str, item: TimelineItem, now_ms: u64) -> Option<Flush> {
        // Empty-text assistant chunks are dropped before buffering.
        if let TimelineKind::AssistantMessage { text, .. } = &item.kind {
            if text.is_empty() {
                return None;
            }
        }
        let window_ms = self.window_ms;
        let buf = self.buffer_for(agent_id);
        // Tool-call updates fold in place by callId (first-arrival order kept).
        if let Some(call_id) = item.tool_call_id().map(str::to_string) {
            if let Some(pos) = buf
                .items
                .iter()
                .rposition(|r| r.tool_call_id() == Some(call_id.as_str()))
            {
                let merged = merge_tool_call_items(&buf.items[pos], &item);
                buf.items[pos] = merged;
                // Terminal tool-call statuses flush immediately.
                let terminal = matches!(
                    &buf.items[pos].kind,
                    TimelineKind::ToolCall { status: Some(s), .. }
                        if s == "completed" || s == "failed" || s == "canceled"
                );
                if terminal {
                    return Some(self.flush_buffer(agent_id, now_ms));
                }
                return None;
            }
        }
        // Adjacent-text collapse: a chunk continuing the last buffered
        // assistant message folds into it.
        if let Some(last) = buf.items.last() {
            if item.continues_assistant(last) {
                let prev_text = last.assistant_text().unwrap_or("").to_string();
                let new_text = item.assistant_text().unwrap_or("").to_string();
                if let TimelineKind::AssistantMessage { text, .. } =
                    &mut buf.items.last_mut().unwrap().kind
                {
                    *text = format!("{prev_text}{new_text}");
                }
                return None;
            }
        }
        buf.items.push(item);
        // Leading-edge flush: no trailing window pending and the last flush
        // is at least window_ms old (or never happened).
        let leading = buf.deadline.is_none()
            && buf
                .last_flush_at
                .map(|t| now_ms.saturating_sub(t) >= window_ms)
                .unwrap_or(true);
        if leading {
            Some(self.flush_buffer(agent_id, now_ms))
        } else {
            if buf.deadline.is_none() {
                buf.deadline = Some(now_ms + window_ms);
            }
            None
        }
    }

    /// Fire due trailing windows at `now_ms`.
    pub fn tick(&mut self, now_ms: u64) -> Vec<Flush> {
        let due: Vec<String> = self
            .order
            .iter()
            .filter(|id| {
                self.buffers
                    .get(*id)
                    .and_then(|b| b.deadline)
                    .map(|d| now_ms >= d)
                    .unwrap_or(false)
            })
            .cloned()
            .collect();
        due.into_iter()
            .map(|id| self.flush_buffer(&id, now_ms))
            .collect()
    }

    /// Flush one agent's buffer now.
    pub fn flush_for(&mut self, agent_id: &str, now_ms: u64) -> Option<Flush> {
        if self
            .buffers
            .get(agent_id)
            .map(|b| b.items.is_empty())
            .unwrap_or(true)
        {
            return None;
        }
        Some(self.flush_buffer(agent_id, now_ms))
    }

    /// Flush every non-empty buffer, in first-use order.
    pub fn flush_all(&mut self, now_ms: u64) -> Vec<Flush> {
        let ids: Vec<String> = self.order.clone();
        ids.into_iter()
            .filter_map(|id| self.flush_for(&id, now_ms))
            .collect()
    }

    /// Discard one agent's buffer and forget its flush state, so a stale
    /// deadline cannot fire into a reused agent id.
    pub fn flush_and_discard(&mut self, agent_id: &str) {
        if let Some(buf) = self.buffers.get_mut(agent_id) {
            buf.items.clear();
            buf.deadline = None;
            buf.last_flush_at = None;
        }
    }

    fn flush_buffer(&mut self, agent_id: &str, now_ms: u64) -> Flush {
        let buf = self.buffers.get_mut(agent_id).unwrap();
        buf.flushing = true;
        let items = std::mem::take(&mut buf.items);
        buf.deadline = None;
        buf.last_flush_at = Some(now_ms);
        buf.flushing = false;
        Flush {
            agent_id: agent_id.to_string(),
            items,
        }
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
        std::fs::create_dir_all(&self.root)?;
        let path = self.path_for(agent_id);
        let mut line = serde_json::to_string(item).map_err(std::io::Error::other)?;
        line.push('\n');
        use std::io::Write as _;
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)?;
        file.write_all(line.as_bytes())
    }

    pub fn load(&self, agent_id: &str) -> std::io::Result<Vec<TimelineItem>> {
        let path = self.path_for(agent_id);
        let text = match std::fs::read_to_string(&path) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e),
        };
        let mut out: Vec<TimelineItem> = Vec::new();
        // The store is append-only, but the projection folds continuations
        // in place: an update to an existing row is appended as a new line
        // with the SAME seq. Loading keeps the last line per seq (the
        // folded version), mirroring the SQLite backend's fold behaviour.
        let mut by_seq: HashMap<u64, usize> = HashMap::new();
        for line in text.lines() {
            if line.trim().is_empty() {
                continue;
            }
            let item = serde_json::from_str::<TimelineItem>(line).map_err(std::io::Error::other)?;
            match by_seq.get(&item.seq) {
                Some(&pos) => out[pos] = item,
                None => {
                    by_seq.insert(item.seq, out.len());
                    out.push(item);
                }
            }
        }
        Ok(out)
    }

    pub fn clear(&self, agent_id: &str) -> std::io::Result<()> {
        let path = self.path_for(agent_id);
        if path.exists() {
            std::fs::remove_file(path)?;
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
                error: None,
            },
        );
        p.append(call);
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

    #[test]
    fn coalescer_leading_edge_and_trailing_window() {
        let mut c = AgentStreamCoalescer::new(100);
        // first item flushes immediately (leading edge, never flushed before)
        let f = c.append("a1", assistant("m1", "hi", "t1"), 0);
        assert!(f.is_some());
        assert_eq!(f.unwrap().items.len(), 1);
        // within the window: buffered, trailing deadline opens
        assert!(c.append("a1", assistant("m2", "more", "t1"), 50).is_none());
        assert!(c.tick(99).is_empty());
        let flushed = c.tick(150);
        assert_eq!(flushed.len(), 1);
        assert_eq!(flushed[0].items.len(), 1);
    }

    #[test]
    fn coalescer_folds_adjacent_text_and_tool_calls() {
        let mut c = AgentStreamCoalescer::new(1000);
        c.append("a1", assistant("m1", "Hello ", "t1"), 0);
        // leading-edge flushed the first chunk; new chunk buffers…
        let _ = c.append("a1", assistant("m1", "world", "t1"), 10);
        let flushed = c.flush_all(10);
        assert_eq!(flushed.len(), 1);
        assert_eq!(flushed[0].items.len(), 1);
        assert_eq!(flushed[0].items[0].assistant_text(), Some("world"));
    }

    #[test]
    fn coalescer_discard_forgets_deadline() {
        let mut c = AgentStreamCoalescer::new(100);
        c.append("a1", assistant("m1", "x", "t1"), 0);
        c.append("a1", assistant("m2", "y", "t1"), 10);
        c.flush_and_discard("a1");
        assert!(c.tick(10_000).is_empty());
        // reused agent id starts fresh: leading edge again
        let f = c.append("a1", assistant("m3", "z", "t1"), 10_000);
        assert!(f.is_some());
    }

    #[test]
    fn timeline_store_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let store = TimelineStore::new(dir.path());
        let item = assistant("m1", "hello", "t1");
        store.append("a1", &item).unwrap();
        let loaded = store.load("a1").unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].assistant_text(), Some("hello"));
        assert!(store.load("missing").unwrap().is_empty());
    }
}
