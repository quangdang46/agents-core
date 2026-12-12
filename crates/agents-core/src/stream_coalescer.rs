//! Live-path host for the contract-tested kernel stream coalescer.
//!
//! The kernel (`agents-kernel-activity`) is deterministic and clock-free:
//! it reads TS-shaped timeline items (`messageId`/`callId`) and explicit
//! `now_ms` values. This adapter is the item-shape bridge plus the timer
//! host state the orchestrator drives from its run loop:
//!
//! - core `TimelineItem`s are serialized with their snake_case ids kept and
//!   the camelCase aliases the coalescer reads added (`messageId`,
//!   `callId`), mirroring `agents_store::migrate::agents_core_item_to_kernel_item`;
//!   flushed items deserialize back to `TimelineItem` unchanged apart from
//!   coalesced text / merged tool-call snapshots;
//! - only assistant/reasoning/tool-call timeline items enter the
//!   coalescer. Every other event — non-coalescable timeline items and all
//!   non-timeline stream events, turn-terminal ones included — first
//!   flushes whatever is buffered for the agent, so published order is
//!   exactly provider order with bursts collapsed, never reordered;
//! - the trailing window is driven by [`StreamCoalescerHost::next_deadline_ms`]
//!   plus [`StreamCoalescerHost::tick`]; the orchestrator arms a Tokio
//!   sleep for the deadline inside its `select!` loop. No thread or OS
//!   timer lives here.

use std::time::Instant;

use agents_kernel_activity::agent_stream_coalescer::{
    AgentStreamCoalescer, AgentStreamCoalescerFlush, CoalescerEvent,
};
use serde_json::Value;

use crate::provider::AgentStreamEvent;
use crate::timeline::{TimelineItem, TimelineKind};

/// Private keys carrying the timeline event's non-item metadata through
/// the coalescer buffer. They are stripped on flush and never reach the
/// durable store or the wire.
const EVENT_TIMESTAMP_KEY: &str = "_coalescerEventTimestamp";
const EVENT_TURN_METRICS_KEY: &str = "_coalescerTurnMetrics";

/// Stateful coalescer host for one provider run. Buffers are per agent
/// inside the kernel coalescer; the orchestrator creates one host per
/// turn and flushes it before settling the turn, so no buffered chunk
/// can outlive the run that produced it.
pub struct StreamCoalescerHost {
    coalescer: AgentStreamCoalescer,
    started: Instant,
}

impl Default for StreamCoalescerHost {
    fn default() -> Self {
        Self::new()
    }
}

impl StreamCoalescerHost {
    pub fn new() -> Self {
        StreamCoalescerHost {
            coalescer: AgentStreamCoalescer::default(),
            started: Instant::now(),
        }
    }

    /// Monotonic milliseconds since this host was created — the clock the
    /// kernel coalescer's explicit-time API is fed from.
    pub fn now_ms(&self) -> i64 {
        i64::try_from(self.started.elapsed().as_millis()).unwrap_or(i64::MAX)
    }

    /// Earliest pending trailing-window deadline, in [`Self::now_ms`]
    /// terms. The orchestrator sleeps until this instant, then ticks.
    pub fn next_deadline_ms(&self) -> Option<i64> {
        self.coalescer.next_deadline_ms()
    }

    /// Feed one provider stream event at the current time; returns the
    /// events to record/publish now, in order.
    pub fn handle(&mut self, agent_id: &str, event: AgentStreamEvent) -> Vec<AgentStreamEvent> {
        let now_ms = self.now_ms();
        self.handle_at(agent_id, event, now_ms)
    }

    /// [`Self::handle`] with an explicit clock, for deterministic tests.
    pub fn handle_at(
        &mut self,
        agent_id: &str,
        event: AgentStreamEvent,
        now_ms: i64,
    ) -> Vec<AgentStreamEvent> {
        let AgentStreamEvent::Timeline {
            item,
            provider,
            turn_id,
            timestamp,
            turn_metrics,
        } = event
        else {
            // Non-timeline event: buffered timeline chunks came first.
            let mut out = self.flush_at(agent_id, now_ms);
            out.push(event);
            return out;
        };

        if !matches!(
            item.kind,
            TimelineKind::AssistantMessage { .. }
                | TimelineKind::Reasoning { .. }
                | TimelineKind::ToolCall { .. }
        ) {
            let mut out = self.flush_at(agent_id, now_ms);
            out.push(AgentStreamEvent::Timeline {
                item,
                provider,
                turn_id,
                timestamp,
                turn_metrics,
            });
            return out;
        }

        let kernel_item = timeline_item_to_kernel_item(&item, timestamp.as_deref(), &turn_metrics);
        let outcome = self.coalescer.handle(
            agent_id,
            CoalescerEvent {
                item: kernel_item,
                provider: provider.clone(),
                turn_id: turn_id.clone().or_else(|| item.turn_id.clone()),
            },
            now_ms,
        );
        if !outcome.consumed {
            // Defensive: the kinds above are exactly the coalescable set,
            // so this is unreachable today. If the kernel ever narrows
            // that set, the event passes through after a flush rather
            // than being dropped or reordered.
            let mut out = self.flush_at(agent_id, now_ms);
            out.push(AgentStreamEvent::Timeline {
                item,
                provider,
                turn_id,
                timestamp,
                turn_metrics,
            });
            return out;
        }
        outcome.flushes.into_iter().map(flush_to_event).collect()
    }

    /// Fire trailing windows whose deadline has been reached.
    pub fn tick(&mut self) -> Vec<AgentStreamEvent> {
        let now_ms = self.now_ms();
        self.tick_at(now_ms)
    }

    /// [`Self::tick`] with an explicit clock, for deterministic tests.
    pub fn tick_at(&mut self, now_ms: i64) -> Vec<AgentStreamEvent> {
        self.coalescer
            .tick(now_ms)
            .into_iter()
            .map(flush_to_event)
            .collect()
    }

    /// Flush everything buffered for one agent now (turn-terminal and
    /// run-end ordering barrier).
    pub fn flush(&mut self, agent_id: &str) -> Vec<AgentStreamEvent> {
        let now_ms = self.now_ms();
        self.flush_at(agent_id, now_ms)
    }

    /// [`Self::flush`] with an explicit clock, for deterministic tests.
    pub fn flush_at(&mut self, agent_id: &str, now_ms: i64) -> Vec<AgentStreamEvent> {
        self.coalescer
            .flush_for(agent_id, now_ms)
            .into_iter()
            .map(flush_to_event)
            .collect()
    }
}

/// Serialize a core timeline item into the kernel item shape: snake_case
/// fields kept, `messageId`/`callId` aliases added for the coalescer,
/// event metadata parked under private keys for the flush.
fn timeline_item_to_kernel_item(
    item: &TimelineItem,
    event_timestamp: Option<&str>,
    turn_metrics: &Option<Vec<crate::agent::AgentMetric>>,
) -> Value {
    let mut value = serde_json::to_value(item).unwrap_or(Value::Null);
    if let Some(object) = value.as_object_mut() {
        match &item.kind {
            TimelineKind::AssistantMessage { message_id, .. } => {
                object.insert("messageId".into(), Value::String(message_id.clone()));
            }
            TimelineKind::ToolCall { call_id, .. } => {
                object.insert("callId".into(), Value::String(call_id.clone()));
            }
            _ => {}
        }
        if let Some(timestamp) = event_timestamp {
            object.insert(
                EVENT_TIMESTAMP_KEY.into(),
                Value::String(timestamp.to_string()),
            );
        }
        if let Some(metrics) = turn_metrics {
            if let Ok(metrics) = serde_json::to_value(metrics) {
                object.insert(EVENT_TURN_METRICS_KEY.into(), metrics);
            }
        }
    }
    value
}

/// Turn one kernel flush back into a core timeline stream event. The
/// item deserializes through the snake_case ids that were kept alongside
/// the aliases; aliases and private metadata keys are stripped first so
/// nothing kernel-shaped leaks into the durable store or the wire.
fn flush_to_event(flush: AgentStreamCoalescerFlush) -> AgentStreamEvent {
    let mut item_value = flush.item;
    let mut timestamp = None;
    let mut turn_metrics = None;
    if let Some(object) = item_value.as_object_mut() {
        object.remove("messageId");
        object.remove("callId");
        if let Some(Value::String(ts)) = object.remove(EVENT_TIMESTAMP_KEY) {
            timestamp = Some(ts);
        }
        if let Some(metrics) = object.remove(EVENT_TURN_METRICS_KEY) {
            turn_metrics = serde_json::from_value(metrics).ok();
        }
        // Tool-call merge can leave `error: null` behind (completed /
        // canceled clear it); the core shape omits the field instead.
        if matches!(object.get("error"), Some(Value::Null)) {
            object.remove("error");
        }
    }
    let item: TimelineItem = serde_json::from_value(item_value).unwrap_or_else(|_| {
        // Unreachable for items this adapter serialized; keep the flush
        // visible as a system row rather than dropping streamed content.
        TimelineItem::new(
            flush.turn_id.clone(),
            TimelineKind::System {
                text: String::new(),
            },
        )
    });
    AgentStreamEvent::Timeline {
        item,
        provider: flush.provider,
        turn_id: flush.turn_id,
        timestamp,
        turn_metrics,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assistant(message_id: &str, text: &str) -> AgentStreamEvent {
        AgentStreamEvent::Timeline {
            item: TimelineItem::new(
                Some("turn-1".into()),
                TimelineKind::AssistantMessage {
                    message_id: message_id.into(),
                    text: text.into(),
                },
            ),
            provider: "mock".into(),
            turn_id: Some("turn-1".into()),
            timestamp: None,
            turn_metrics: None,
        }
    }

    fn tool_call(call_id: &str, status: &str, input: &str) -> AgentStreamEvent {
        AgentStreamEvent::Timeline {
            item: TimelineItem::new(
                Some("turn-1".into()),
                TimelineKind::ToolCall {
                    call_id: call_id.into(),
                    name: "bash".into(),
                    input: Some(serde_json::json!({ "command": input })),
                    status: Some(status.into()),
                    error: None,
                },
            ),
            provider: "mock".into(),
            turn_id: Some("turn-1".into()),
            timestamp: None,
            turn_metrics: None,
        }
    }

    fn texts(events: &[AgentStreamEvent]) -> Vec<String> {
        events
            .iter()
            .filter_map(|event| match event {
                AgentStreamEvent::Timeline { item, .. } => match &item.kind {
                    TimelineKind::AssistantMessage { text, .. } => Some(text.clone()),
                    _ => None,
                },
                _ => None,
            })
            .collect()
    }

    #[test]
    fn burst_coalesces_leading_then_trailing_without_loss() {
        let mut host = StreamCoalescerHost::new();
        // Leading edge flushes immediately.
        assert_eq!(
            texts(&host.handle_at("a1", assistant("m1", "hel"), 0)),
            ["hel"]
        );
        // Rest of the burst buffers inside the window.
        assert!(host.handle_at("a1", assistant("m1", "lo "), 10).is_empty());
        assert!(host
            .handle_at("a1", assistant("m1", "world"), 20)
            .is_empty());
        assert_eq!(host.next_deadline_ms(), Some(70));
        assert!(host.tick_at(69).is_empty());
        // Trailing flush carries the collapsed remainder, nothing lost.
        assert_eq!(texts(&host.tick_at(70)), ["lo world"]);
        assert_eq!(host.next_deadline_ms(), None);
    }

    #[test]
    fn non_timeline_event_flushes_buffered_chunks_first() {
        let mut host = StreamCoalescerHost::new();
        host.handle_at("a1", assistant("m1", "hel"), 0);
        host.handle_at("a1", assistant("m1", "lo"), 10);
        let out = host.handle_at(
            "a1",
            AgentStreamEvent::TurnCompleted {
                provider: "mock".into(),
                usage: None,
                turn_id: Some("turn-1".into()),
                metrics: None,
            },
            20,
        );
        assert_eq!(texts(&out), ["lo"]);
        assert!(matches!(
            out.last(),
            Some(AgentStreamEvent::TurnCompleted { .. })
        ));
    }

    #[test]
    fn non_coalescable_timeline_item_flushes_first_and_passes_through() {
        let mut host = StreamCoalescerHost::new();
        host.handle_at("a1", assistant("m1", "hel"), 0);
        host.handle_at("a1", assistant("m1", "lo"), 10);
        let system = AgentStreamEvent::Timeline {
            item: TimelineItem::new(
                Some("turn-1".into()),
                TimelineKind::System {
                    text: "note".into(),
                },
            ),
            provider: "mock".into(),
            turn_id: Some("turn-1".into()),
            timestamp: None,
            turn_metrics: None,
        };
        let out = host.handle_at("a1", system, 20);
        assert_eq!(out.len(), 2);
        assert_eq!(texts(&out[..1]), ["lo"]);
        assert!(matches!(
            &out[1],
            AgentStreamEvent::Timeline { item, .. }
                if matches!(&item.kind, TimelineKind::System { text } if text == "note")
        ));
    }

    #[test]
    fn tool_call_updates_merge_by_call_id_and_terminal_flushes() {
        let mut host = StreamCoalescerHost::new();
        host.handle_at("a1", assistant("m1", "working"), 0);
        assert!(host
            .handle_at("a1", tool_call("c1", "running", "ls"), 10)
            .is_empty());
        assert!(host
            .handle_at("a1", tool_call("c1", "running", "ls -la"), 20)
            .is_empty());
        // Terminal status flushes the whole buffer immediately, latest
        // snapshot winning for the call.
        let out = host.handle_at("a1", tool_call("c1", "completed", "ls -la"), 30);
        assert_eq!(out.len(), 1);
        match &out[0] {
            AgentStreamEvent::Timeline { item, .. } => match &item.kind {
                TimelineKind::ToolCall {
                    call_id,
                    input,
                    status,
                    error,
                    ..
                } => {
                    assert_eq!(call_id, "c1");
                    assert_eq!(status.as_deref(), Some("completed"));
                    assert_eq!(
                        input
                            .as_ref()
                            .and_then(|v| v.get("command"))
                            .and_then(Value::as_str),
                        Some("ls -la")
                    );
                    assert_eq!(*error, None);
                }
                other => panic!("expected tool call, got {other:?}"),
            },
            other => panic!("expected timeline event, got {other:?}"),
        }
    }

    #[test]
    fn distinct_message_ids_do_not_collapse_into_each_other() {
        let mut host = StreamCoalescerHost::new();
        host.handle_at("a1", assistant("m1", "first"), 0);
        host.handle_at("a1", assistant("m1", " message"), 10);
        host.handle_at("a1", assistant("m2", "second"), 20);
        assert_eq!(
            texts(&host.flush_at("a1", 30)),
            [" message", "second"],
            "adjacent runs keep their message identity"
        );
    }

    #[test]
    fn empty_text_is_dropped_like_ts() {
        let mut host = StreamCoalescerHost::new();
        assert!(host.handle_at("a1", assistant("m1", ""), 0).is_empty());
        assert_eq!(
            texts(&host.handle_at("a1", assistant("m1", "real"), 0)),
            ["real"],
            "empty chunk does not consume the leading edge"
        );
    }
}
