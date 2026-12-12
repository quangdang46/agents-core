//! Port of `AgentStreamCoalescer` from
//! `packages/server/src/server/agent/agent-stream-coalescer.ts` — the
//! deterministic core only.
//!
//! The TS class buffers timeline items per agent and re-emits them coalesced:
//! adjacent text chunks of the same stream are concatenated, tool-call updates
//! for the same `callId` are merged in place, terminal tool-call statuses
//! flush immediately, the first chunk after an idle window flushes on the
//! leading edge, and sustained bursts flush once per trailing window. This
//! port preserves those rules exactly, with time made explicit:
//!
//! - Injected `setTimeout`/`clearTimeout` become a per-buffer
//!   `flush_deadline_ms`. The trailing flush fires when the caller invokes
//!   [`AgentStreamCoalescer::tick`] at or after the deadline. The deadline is
//!   fixed when the window opens and is never extended by later chunks,
//!   matching TS (a pending timer is left alone).
//! - `Date.now` becomes the `now_ms` parameter on every entry point. A timer
//!   expiry is stamped with its deadline, not the current time, matching fake
//!   timer semantics in the TS tests (real timers may fire marginally late;
//!   the port idealizes that away).
//! - The `onFlush` callback becomes returned `Vec<AgentStreamCoalescerFlush>`
//!   values. Entries are drained before emission, so — as in TS — chunks that
//!   arrive after a flush start belong to the next batch. The TS `flushing`
//!   re-entrancy guard is retained, but under `&mut self` a re-entrant call
//!   during emission is unrepresentable, so the guard is structural rather
//!   than reachable.
//! - The stale-timer `expectedBuffer` identity check maps to storing the
//!   deadline inside the buffer itself: `flush_and_discard` removes the whole
//!   buffer, so a deadline captured from a discarded buffer cannot fire into
//!   a later buffer that reuses the agent id.
//! - `handle` applies a due trailing expiry before appending the new event.
//!   In TS the timer callback runs before a later event is processed; the
//!   port reproduces that order so callers do not strictly need to `tick`
//!   before handling. With a diligent `tick` caller the two are identical.
//!
//! The host owns the clock: it arms a real timer for `next_deadline_ms()`
//! and calls `tick` when it fires (JS side: `TimerHost` in
//! `packages/server`); no OS timers, threads, or clock access live here.
//!
//! Items are modeled as opaque JSON values, matching `tool_call_merge.rs`:
//! only `type`, `text`, `messageId`, `callId`, and `status` are read, and
//! tool-call folding delegates to [`agents_kernel_store::tool_call_merge::merge_tool_call_items`].
//! The `AgentStreamEvent` union outside timeline items does not exist here —
//! the caller extracts `item`/`provider`/`turnId`, and a non-coalescable item
//! type makes `handle` return `consumed: false` untouched, as TS does for
//! non-timeline events. `provider` is an opaque string; the TS provider union
//! is not ported.

use std::collections::HashMap;

use serde_json::Value;

use agents_kernel_store::tool_call_merge::merge_tool_call_items;

/// Default coalescing window, `AGENT_STREAM_COALESCE_DEFAULT_WINDOW_MS` in TS.
pub const AGENT_STREAM_COALESCE_DEFAULT_WINDOW_MS: i64 = 60;

/// The timeline-event fields the coalescer reads, extracted by the caller from
/// a TS `timeline` stream event. `turn_id: None` stands for TS `turnId`
/// being `undefined`.
#[derive(Clone, Debug, PartialEq)]
pub struct CoalescerEvent {
    pub item: Value,
    pub provider: String,
    pub turn_id: Option<String>,
}

/// One coalesced item ready to record/stream, TS `AgentStreamCoalescerFlush`.
#[derive(Clone, Debug, PartialEq)]
pub struct AgentStreamCoalescerFlush {
    pub agent_id: String,
    pub item: Value,
    pub provider: String,
    pub turn_id: Option<String>,
}

/// Result of [`AgentStreamCoalescer::handle`]: `consumed` mirrors the TS
/// boolean (true when the event was coalescable — including dropped empty
/// text — false when the caller must process it itself), and `flushes` are
/// the items this call emitted synchronously (leading edge, terminal tool
/// call, or an expired trailing window).
#[derive(Clone, Debug, PartialEq)]
pub struct HandleOutcome {
    pub consumed: bool,
    pub flushes: Vec<AgentStreamCoalescerFlush>,
}

struct PendingTextEntry {
    item: Value,
    text: String,
    provider: String,
    turn_id: Option<String>,
}

struct PendingToolCallEntry {
    item: Value,
    provider: String,
    turn_id: Option<String>,
}

enum PendingEntry {
    Text(PendingTextEntry),
    ToolCall(PendingToolCallEntry),
}

struct PendingBuffer {
    agent_id: String,
    entries: Vec<PendingEntry>,
    tool_call_entry_indexes: HashMap<Option<String>, usize>,
    /// Trailing-window deadline in injected milliseconds; `Some` stands for
    /// TS `timer !== null` (a flush is scheduled).
    flush_deadline_ms: Option<i64>,
    flushing: bool,
    last_flush_at_ms: Option<i64>,
}

/// Stateful-but-deterministic coalescer. Buffers are kept in first-use order,
/// matching the insertion order of the TS `Map` (observable in `flush_all`
/// and in `tick` tie-breaking).
pub struct AgentStreamCoalescer {
    buffers: Vec<PendingBuffer>,
    window_ms: i64,
}

impl Default for AgentStreamCoalescer {
    fn default() -> Self {
        Self::new(AGENT_STREAM_COALESCE_DEFAULT_WINDOW_MS)
    }
}

impl AgentStreamCoalescer {
    pub fn new(window_ms: i64) -> Self {
        Self {
            buffers: Vec::new(),
            window_ms,
        }
    }

    pub fn window_ms(&self) -> i64 {
        self.window_ms
    }

    /// TS `handle(agentId, event)`. See the module docs for the explicit-time
    /// mapping; the branch order below follows the TS method step for step.
    pub fn handle(&mut self, agent_id: &str, event: CoalescerEvent, now_ms: i64) -> HandleOutcome {
        let item_type = event.item.get("type").and_then(Value::as_str);
        let is_text = matches!(item_type, Some("assistant_message") | Some("reasoning"));
        let is_tool_call = item_type == Some("tool_call");
        if !is_text && !is_tool_call {
            return HandleOutcome {
                consumed: false,
                flushes: Vec::new(),
            };
        }

        if is_text {
            // TS drops empty text before any buffer is touched. A missing or
            // non-string `text` is outside the TS types; treat it as empty.
            let text = event.item.get("text").and_then(Value::as_str).unwrap_or("");
            if text.is_empty() {
                return HandleOutcome {
                    consumed: true,
                    flushes: Vec::new(),
                };
            }
        }

        let mut flushes = Vec::new();

        // A due trailing window flushes before this event is appended, the
        // order the TS event loop guarantees (timer callback first). Stamped
        // at the deadline, as a firing timer would be.
        if let Some(deadline) = self.flush_deadline(agent_id) {
            if deadline <= now_ms {
                flushes.extend(self.flush_buffer_at(agent_id, deadline));
            }
        }

        let is_terminal_tool_call = is_tool_call
            && matches!(
                event.item.get("status").and_then(Value::as_str),
                Some("completed") | Some("failed") | Some("canceled")
            );

        let buffer_index = self.get_or_create_buffer_index(agent_id);
        append_to_buffer(&mut self.buffers[buffer_index], event);

        if is_terminal_tool_call {
            flushes.extend(self.flush_buffer_at(agent_id, now_ms));
            return HandleOutcome {
                consumed: true,
                flushes,
            };
        }

        // Leading edge: with no trailing flush pending, the first event after
        // an idle window flushes synchronously; inside the window it opens
        // the trailing deadline instead. A pending deadline is left alone.
        if self.buffers[buffer_index].flush_deadline_ms.is_none() {
            let idle = match self.buffers[buffer_index].last_flush_at_ms {
                None => true,
                Some(last_flush_at) => now_ms - last_flush_at >= self.window_ms,
            };
            if idle {
                flushes.extend(self.flush_buffer_at(agent_id, now_ms));
            } else {
                self.buffers[buffer_index].flush_deadline_ms = Some(now_ms + self.window_ms);
            }
        }

        HandleOutcome {
            consumed: true,
            flushes,
        }
    }

    /// Earliest pending trailing-window deadline across all buffers, or
    /// `None` when no flush is scheduled. This is the host's timer input:
    /// a host with a real event loop waits until this instant, then calls
    /// `tick(that_instant)`. Stands in for reading TS `buffer.timer` state.
    pub fn next_deadline_ms(&self) -> Option<i64> {
        self.buffers
            .iter()
            .filter_map(|buffer| buffer.flush_deadline_ms)
            .min()
    }

    /// Fire every trailing window whose deadline has been reached, earliest
    /// deadline first (insertion order breaks ties), each stamped at its own
    /// deadline. Stands in for the OS timer callbacks.
    pub fn tick(&mut self, now_ms: i64) -> Vec<AgentStreamCoalescerFlush> {
        let mut flushes = Vec::new();
        loop {
            let mut due: Option<(i64, String)> = None;
            for buffer in &self.buffers {
                if let Some(deadline) = buffer.flush_deadline_ms {
                    if deadline <= now_ms {
                        match &due {
                            Some((earliest, _)) if *earliest <= deadline => {}
                            _ => due = Some((deadline, buffer.agent_id.clone())),
                        }
                    }
                }
            }
            let Some((deadline, agent_id)) = due else {
                break;
            };
            flushes.extend(self.flush_buffer_at(&agent_id, deadline));
        }
        flushes
    }

    /// TS `flushFor(agentId)`: emit everything buffered for one agent now.
    pub fn flush_for(&mut self, agent_id: &str, now_ms: i64) -> Vec<AgentStreamCoalescerFlush> {
        self.flush_buffer_at(agent_id, now_ms)
    }

    /// TS `flushAll()`: flush each known agent once, in first-use order.
    pub fn flush_all(&mut self, now_ms: i64) -> Vec<AgentStreamCoalescerFlush> {
        let agent_ids: Vec<String> = self
            .buffers
            .iter()
            .map(|buffer| buffer.agent_id.clone())
            .collect();
        let mut flushes = Vec::new();
        for agent_id in &agent_ids {
            flushes.extend(self.flush_buffer_at(agent_id, now_ms));
        }
        flushes
    }

    /// TS `flushAndDiscard(agentId)`: flush, then drop the buffer entirely —
    /// including its deadline and `last_flush_at`, so the next event for the
    /// agent leads again and no stale deadline can fire into it.
    pub fn flush_and_discard(
        &mut self,
        agent_id: &str,
        now_ms: i64,
    ) -> Vec<AgentStreamCoalescerFlush> {
        let flushes = self.flush_buffer_at(agent_id, now_ms);
        if let Some(index) = self.buffer_index(agent_id) {
            self.buffers.remove(index);
        }
        flushes
    }

    fn buffer_index(&self, agent_id: &str) -> Option<usize> {
        self.buffers
            .iter()
            .position(|buffer| buffer.agent_id == agent_id)
    }

    fn flush_deadline(&self, agent_id: &str) -> Option<i64> {
        self.buffer_index(agent_id)
            .and_then(|index| self.buffers[index].flush_deadline_ms)
    }

    fn get_or_create_buffer_index(&mut self, agent_id: &str) -> usize {
        if let Some(index) = self.buffer_index(agent_id) {
            return index;
        }
        self.buffers.push(PendingBuffer {
            agent_id: agent_id.to_string(),
            entries: Vec::new(),
            tool_call_entry_indexes: HashMap::new(),
            flush_deadline_ms: None,
            flushing: false,
            last_flush_at_ms: None,
        });
        self.buffers.len() - 1
    }

    /// TS `flushBuffer(agentId)`: clear the pending deadline, drain the
    /// entries, stamp `last_flush_at`, and emit the collapsed items. An empty
    /// buffer emits nothing and leaves `last_flush_at` untouched.
    fn flush_buffer_at(&mut self, agent_id: &str, at_ms: i64) -> Vec<AgentStreamCoalescerFlush> {
        let Some(index) = self.buffer_index(agent_id) else {
            return Vec::new();
        };
        let buffer = &mut self.buffers[index];
        if buffer.flushing {
            return Vec::new();
        }
        buffer.flush_deadline_ms = None;
        if buffer.entries.is_empty() {
            return Vec::new();
        }

        let entries = std::mem::take(&mut buffer.entries);
        buffer.tool_call_entry_indexes.clear();
        buffer.flushing = true;
        buffer.last_flush_at_ms = Some(at_ms);

        let mut flushes = Vec::new();
        for entry in collapse_entries(entries) {
            let (item, provider, turn_id) = match entry {
                PendingEntry::Text(text_entry) => (
                    text_flush_item(&text_entry),
                    text_entry.provider,
                    text_entry.turn_id,
                ),
                PendingEntry::ToolCall(tool_entry) => {
                    (tool_entry.item, tool_entry.provider, tool_entry.turn_id)
                }
            };
            flushes.push(AgentStreamCoalescerFlush {
                agent_id: buffer.agent_id.clone(),
                item,
                provider,
                turn_id,
            });
        }
        buffer.flushing = false;
        flushes
    }
}

/// TS `appendToBuffer`: text appends; a tool call replaces the buffered entry
/// for its `callId` in place (first-arrival order kept), folding the new
/// snapshot into the old via `mergeToolCallItems` so an update carrying less
/// cannot erase what was buffered. The replacement entry takes the incoming
/// event's provider and turnId, as in TS.
fn append_to_buffer(buffer: &mut PendingBuffer, event: CoalescerEvent) {
    let item_type = event.item.get("type").and_then(Value::as_str);
    if matches!(item_type, Some("assistant_message") | Some("reasoning")) {
        let text = event
            .item
            .get("text")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        buffer.entries.push(PendingEntry::Text(PendingTextEntry {
            item: event.item,
            text,
            provider: event.provider,
            turn_id: event.turn_id,
        }));
        return;
    }

    // TS keys the index by callId itself; a missing/non-string callId is
    // outside the TS types and keys here as `None`.
    let call_id = event
        .item
        .get("callId")
        .and_then(Value::as_str)
        .map(str::to_string);
    if let Some(existing_index) = buffer.tool_call_entry_indexes.get(&call_id).copied() {
        let merged_item = match buffer.entries.get(existing_index) {
            Some(PendingEntry::ToolCall(existing)) => {
                merge_tool_call_items(&existing.item, &event.item)
            }
            _ => event.item.clone(),
        };
        buffer.entries[existing_index] = PendingEntry::ToolCall(PendingToolCallEntry {
            item: merged_item,
            provider: event.provider,
            turn_id: event.turn_id,
        });
        return;
    }

    buffer
        .tool_call_entry_indexes
        .insert(call_id, buffer.entries.len());
    buffer
        .entries
        .push(PendingEntry::ToolCall(PendingToolCallEntry {
            item: event.item,
            provider: event.provider,
            turn_id: event.turn_id,
        }));
}

/// TS `collapseEntries`: fold adjacent text entries of the same stream (same
/// kind, same provider, same turnId, and — for assistant messages — same
/// messageId) into the first entry of the run, concatenating text. The first
/// entry's item shape is kept; only its text grows.
fn collapse_entries(entries: Vec<PendingEntry>) -> Vec<PendingEntry> {
    let mut collapsed: Vec<PendingEntry> = Vec::new();
    for entry in entries {
        let can_merge = match (collapsed.last(), &entry) {
            (Some(PendingEntry::Text(previous)), PendingEntry::Text(next)) => {
                previous.provider == next.provider
                    && previous.turn_id == next.turn_id
                    && is_same_text_stream(previous, next)
            }
            _ => false,
        };
        if can_merge {
            if let (Some(PendingEntry::Text(previous)), PendingEntry::Text(next)) =
                (collapsed.last_mut(), &entry)
            {
                previous.text.push_str(&next.text);
            }
            continue;
        }
        collapsed.push(entry);
    }
    collapsed
}

/// TS `isSameTextStream`: kinds must match; assistant messages must also
/// agree on messageId (both absent counts as agreeing), reasoning chunks
/// always continue each other's stream.
fn is_same_text_stream(previous: &PendingTextEntry, next: &PendingTextEntry) -> bool {
    let previous_type = previous.item.get("type").and_then(Value::as_str);
    let next_type = next.item.get("type").and_then(Value::as_str);
    if previous_type != next_type {
        return false;
    }
    if previous_type == Some("assistant_message") {
        previous.item.get("messageId") == next.item.get("messageId")
    } else {
        true
    }
}

/// TS emits `{ ...entry.item, text: entry.text }` for text entries: the first
/// chunk's item with its text replaced by the collapsed run.
fn text_flush_item(entry: &PendingTextEntry) -> Value {
    match entry.item.as_object() {
        Some(_) => {
            let mut item = entry.item.clone();
            if let Some(object) = item.as_object_mut() {
                object.insert("text".to_string(), Value::String(entry.text.clone()));
            }
            item
        }
        // Non-object items are outside the TS types; pass through unchanged.
        None => entry.item.clone(),
    }
}
