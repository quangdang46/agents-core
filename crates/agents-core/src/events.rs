//! Event bus: the core's fan-out for agent state and stream events.
//!
//! Ports the `AgentManager.subscribe` → `AgentManagerEvent` surface from
//! `docs/paseo-core-boundary.md`:
//! `agent_state`, `agent_removed`, `agent_stream`, `timeline_retirement`,
//! `provider_subagent`, `background_work`.
//! Subscribers receive from a byte-weighted broadcast ring; slow
//! subscribers lag (and are told so) rather than blocking the core.

use crate::provider::AgentStreamEvent;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use tokio::sync::{broadcast, Notify};

pub const EVENT_CHANNEL_CAPACITY: usize = 1024;
/// Queued-byte budget for the event ring, charged on serialized
/// event size. 64 MiB is the scale the daemon outbound, turn-event,
/// and provider-incoming budgets already use; the count cap alone
/// let 1024 large stream/subagent/background-work payloads pin far
/// more. A single event over the budget is retained alone (older
/// events evict, slow receivers lag) rather than dropped silently.
pub const EVENT_CHANNEL_BYTES_BUDGET: usize = 64 * 1024 * 1024;

/// Events the core emits. `agent_stream` carries one provider stream event;
/// the other variants are lifecycle notifications.
// Boxing the stream variant would churn every match site for a
// channel-cloned event; size is acceptable at this capacity.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone)]
pub enum CoreEvent {
    /// An agent's state changed (status, title, labels, attention…).
    AgentState { agent_id: String },
    /// An agent was deleted (not archived).
    AgentRemoved { agent_id: String },
    /// One provider stream event for an agent.
    AgentStream {
        agent_id: String,
        event: AgentStreamEvent,
    },
    /// Timeline rows were retired (rewind): rows anchored in
    /// `[retire_from_seq, seq)` left the conversation. `seq` is
    /// the retirement's own position when SQLite recorded one.
    TimelineRetirement {
        agent_id: String,
        retire_from_seq: u64,
        seq: Option<u64>,
    },
    /// A provider-owned subagent event.
    ProviderSubagent {
        agent_id: String,
        event: serde_json::Value,
    },
    /// Full replacement of an agent's live background work.
    BackgroundWork {
        agent_id: String,
        items: Option<Vec<serde_json::Value>>,
    },
    /// An agent's attention flag changed.
    Attention { agent_id: String, reason: String },
    /// An agent's message queue changed (admission, hold/reopen,
    /// dispatch start/settle, withdraw, promote, clear).
    /// Subscribers refetch the queue snapshot; the event carries
    /// no rows and no cursor (docs/agent-lifecycle.md).
    QueueChanged { agent_id: String },
    /// A workspace's observed git snapshot changed
    /// (`docs/file-observation.md`); not agent-scoped.
    WorkspaceGitStatus {
        workspace_id: String,
        status: crate::workspace_git::WorkspaceGitStatus,
    },
}

impl CoreEvent {
    /// Owning agent, or `None` for workspace-scoped events.
    pub fn agent_id(&self) -> Option<&str> {
        match self {
            CoreEvent::AgentState { agent_id }
            | CoreEvent::AgentRemoved { agent_id }
            | CoreEvent::AgentStream { agent_id, .. }
            | CoreEvent::TimelineRetirement { agent_id, .. }
            | CoreEvent::ProviderSubagent { agent_id, .. }
            | CoreEvent::BackgroundWork { agent_id, .. }
            | CoreEvent::Attention { agent_id, .. }
            | CoreEvent::QueueChanged { agent_id } => Some(agent_id),
            CoreEvent::WorkspaceGitStatus { .. } => None,
        }
    }
}

/// Serialized-size charge for one event: the payload that
/// dominates its memory.
fn event_bytes(event: &CoreEvent) -> usize {
    match event {
        CoreEvent::AgentStream { agent_id, event } => {
            agent_id.len() + crate::provider::serialized_len_capped(event, 64 * 1024 * 1024)
        }
        CoreEvent::ProviderSubagent { agent_id, event } => {
            agent_id.len() + crate::provider::value_serialized_len(event)
        }
        CoreEvent::BackgroundWork { agent_id, items } => {
            agent_id.len()
                + items
                    .as_ref()
                    .map(|items| {
                        items
                            .iter()
                            .map(crate::provider::value_serialized_len)
                            .sum::<usize>()
                    })
                    .unwrap_or(0)
        }
        CoreEvent::WorkspaceGitStatus {
            workspace_id,
            status,
        } => workspace_id.len() + crate::provider::serialized_len_capped(status, 64 * 1024 * 1024),
        CoreEvent::Attention { agent_id, reason } => agent_id.len() + reason.len() + 64,
        other => other.agent_id().map(str::len).unwrap_or(0) + 64,
    }
}

struct RingState {
    events: VecDeque<(u64, Arc<CoreEvent>, usize)>,
    queued_bytes: usize,
    next_seq: u64,
    sender_count: usize,
    receiver_count: usize,
}

struct RingShared {
    state: Mutex<RingState>,
    notify: Notify,
    capacity: usize,
    byte_budget: usize,
}

/// Broadcast event bus: a ring bounded by both event count
/// ([`EVENT_CHANNEL_CAPACITY`]) and queued bytes
/// ([`EVENT_CHANNEL_BYTES_BUDGET`]). Publishing never blocks;
/// when either bound would pass, the oldest events evict and
/// receivers that had not read them get `RecvError::Lagged(n)`
/// (the tokio broadcast error types are reused so call sites
/// keep their lag handling), then resume at the oldest retained
/// event. A receiver created now starts at the next published
/// event, like `broadcast::Sender::subscribe`.
pub struct EventBus {
    shared: Arc<RingShared>,
}

impl Clone for EventBus {
    fn clone(&self) -> Self {
        self.shared.state.lock().unwrap().sender_count += 1;
        EventBus {
            shared: self.shared.clone(),
        }
    }
}

impl Drop for EventBus {
    fn drop(&mut self) {
        let mut state = self.shared.state.lock().unwrap();
        state.sender_count = state.sender_count.saturating_sub(1);
        let closed = state.sender_count == 0;
        drop(state);
        if closed {
            self.shared.notify.notify_waiters();
        }
    }
}

impl Default for EventBus {
    fn default() -> Self {
        EventBus::new()
    }
}

impl EventBus {
    pub fn new() -> Self {
        Self::with_limits(EVENT_CHANNEL_CAPACITY, EVENT_CHANNEL_BYTES_BUDGET)
    }

    /// Explicit limits (tests inject small budgets).
    pub fn with_limits(capacity: usize, byte_budget: usize) -> Self {
        EventBus {
            shared: Arc::new(RingShared {
                state: Mutex::new(RingState {
                    events: VecDeque::new(),
                    queued_bytes: 0,
                    next_seq: 0,
                    sender_count: 1,
                    receiver_count: 0,
                }),
                notify: Notify::new(),
                capacity: capacity.max(1),
                byte_budget,
            }),
        }
    }

    pub fn subscribe(&self) -> EventReceiver {
        let mut state = self.shared.state.lock().unwrap();
        state.receiver_count += 1;
        EventReceiver {
            shared: self.shared.clone(),
            cursor: state.next_seq,
        }
    }

    /// Subscribe to events for one agent only. The returned receiver
    /// yields only matching events (filtering happens at receive time;
    /// lagged messages surface as `RecvError::Lagged`).
    pub fn subscribe_agent(&self, agent_id: impl Into<String>) -> AgentSubscription {
        AgentSubscription {
            agent_id: agent_id.into(),
            rx: self.subscribe(),
        }
    }

    /// Publish an event, evicting oldest events past the count or
    /// byte bound. Returns the number of receivers. Publishing
    /// never blocks and never fails when nobody listens.
    pub fn publish(&self, event: CoreEvent) -> usize {
        let bytes = event_bytes(&event);
        let receivers = {
            let mut state = self.shared.state.lock().unwrap();
            while !state.events.is_empty()
                && (state.events.len() >= self.shared.capacity
                    || state.queued_bytes.saturating_add(bytes) > self.shared.byte_budget)
            {
                if let Some((_, _, evicted)) = state.events.pop_front() {
                    state.queued_bytes = state.queued_bytes.saturating_sub(evicted);
                }
            }
            let seq = state.next_seq;
            state.next_seq += 1;
            state.queued_bytes = state.queued_bytes.saturating_add(bytes);
            state.events.push_back((seq, Arc::new(event), bytes));
            state.receiver_count
        };
        self.shared.notify.notify_waiters();
        receivers
    }

    pub fn receiver_count(&self) -> usize {
        self.shared.state.lock().unwrap().receiver_count
    }

    /// Bytes currently retained in the ring.
    pub fn queued_bytes(&self) -> usize {
        self.shared.state.lock().unwrap().queued_bytes
    }
}

/// Receiving half of [`EventBus`]; see the bus docs for lag and
/// close semantics. `recv` is cancel-safe: the cursor advances
/// only when an event (or a lag report) is handed back.
pub struct EventReceiver {
    shared: Arc<RingShared>,
    cursor: u64,
}

impl Drop for EventReceiver {
    fn drop(&mut self) {
        let mut state = self.shared.state.lock().unwrap();
        state.receiver_count = state.receiver_count.saturating_sub(1);
    }
}

impl EventReceiver {
    fn poll(&mut self) -> Result<Option<CoreEvent>, broadcast::error::RecvError> {
        // Clone only the Arc under the lock; clone the
        // (potentially large) event itself after dropping it so
        // publishers/other receivers are not stalled behind it.
        let found = {
            let state = self.shared.state.lock().unwrap();
            if let Some((oldest, _, _)) = state.events.front() {
                if self.cursor < *oldest {
                    let lagged = *oldest - self.cursor;
                    self.cursor = *oldest;
                    return Err(broadcast::error::RecvError::Lagged(lagged));
                }
                // Seqs are contiguous from `oldest` (publish
                // assigns next_seq, eviction pops the front), so
                // the cursor indexes directly instead of scanning
                // the ring on every poll.
                let index = usize::try_from(self.cursor - *oldest).unwrap_or(usize::MAX);
                match state.events.get(index) {
                    Some((seq, event, _)) if *seq == self.cursor => {
                        let event = event.clone();
                        self.cursor += 1;
                        Some(event)
                    }
                    _ if state.sender_count == 0 => {
                        return Err(broadcast::error::RecvError::Closed);
                    }
                    _ => None,
                }
            } else if state.sender_count == 0 {
                return Err(broadcast::error::RecvError::Closed);
            } else {
                None
            }
        };
        Ok(found.map(|event| (*event).clone()))
    }

    pub async fn recv(&mut self) -> Result<CoreEvent, broadcast::error::RecvError> {
        loop {
            let shared = self.shared.clone();
            let notified = shared.notify.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            match self.poll() {
                Ok(Some(event)) => return Ok(event),
                Ok(None) => notified.await,
                Err(error) => return Err(error),
            }
        }
    }

    pub fn try_recv(&mut self) -> Result<CoreEvent, broadcast::error::TryRecvError> {
        match self.poll() {
            Ok(Some(event)) => Ok(event),
            Ok(None) => Err(broadcast::error::TryRecvError::Empty),
            Err(broadcast::error::RecvError::Lagged(n)) => {
                Err(broadcast::error::TryRecvError::Lagged(n))
            }
            Err(broadcast::error::RecvError::Closed) => Err(broadcast::error::TryRecvError::Closed),
        }
    }
}

impl std::fmt::Debug for EventBus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EventBus")
            .field("queued_bytes", &self.queued_bytes())
            .field("receiver_count", &self.receiver_count())
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for EventReceiver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EventReceiver")
            .field("cursor", &self.cursor)
            .finish_non_exhaustive()
    }
}

/// A filtered subscription for a single agent.
pub struct AgentSubscription {
    agent_id: String,
    rx: EventReceiver,
}

impl AgentSubscription {
    pub async fn recv(&mut self) -> Result<CoreEvent, broadcast::error::RecvError> {
        loop {
            let event = self.rx.recv().await?;
            if event.agent_id() == Some(self.agent_id.as_str()) {
                return Ok(event);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::provider::AgentStreamEvent;

    #[tokio::test]
    async fn publish_and_receive() {
        let bus = EventBus::new();
        let mut rx = bus.subscribe();
        bus.publish(CoreEvent::AgentState {
            agent_id: "a1".into(),
        });
        let ev = rx.recv().await.unwrap();
        assert_eq!(ev.agent_id(), Some("a1"));
    }

    #[tokio::test]
    async fn agent_subscription_filters() {
        let bus = EventBus::new();
        let mut sub = bus.subscribe_agent("a1");
        bus.publish(CoreEvent::AgentState {
            agent_id: "other".into(),
        });
        bus.publish(CoreEvent::AgentStream {
            agent_id: "a1".into(),
            event: AgentStreamEvent::TurnStarted {
                provider: "mock".into(),
                turn_id: Some("t1".into()),
            },
        });
        let ev = sub.recv().await.unwrap();
        assert_eq!(ev.agent_id(), Some("a1"));
        assert!(matches!(ev, CoreEvent::AgentStream { .. }));
    }

    #[test]
    fn publish_without_subscribers_is_ok() {
        let bus = EventBus::new();
        assert_eq!(
            bus.publish(CoreEvent::AgentRemoved {
                agent_id: "x".into()
            }),
            0
        );
    }

    fn big_stream(agent: &str, text_len: usize) -> CoreEvent {
        CoreEvent::ProviderSubagent {
            agent_id: agent.into(),
            event: serde_json::json!({ "text": "x".repeat(text_len) }),
        }
    }

    #[tokio::test]
    async fn byte_budget_evicts_oldest_and_reports_lagged() {
        // ~110 serialized bytes per event, 250-byte budget: the
        // third publish evicts the first.
        let bus = EventBus::with_limits(1024, 250);
        let mut rx = bus.subscribe();
        bus.publish(big_stream("a", 100));
        bus.publish(big_stream("a", 100));
        bus.publish(big_stream("a", 100));
        assert!(bus.queued_bytes() <= 250, "queued {}", bus.queued_bytes());
        match rx.recv().await {
            Err(broadcast::error::RecvError::Lagged(1)) => {}
            other => panic!("expected Lagged(1), got {other:?}"),
        }
        // Resumes at the oldest retained event.
        assert!(rx.recv().await.is_ok());
        assert!(rx.recv().await.is_ok());
        assert!(matches!(
            rx.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn count_cap_still_evicts_and_lags() {
        let bus = EventBus::with_limits(2, EVENT_CHANNEL_BYTES_BUDGET);
        let mut rx = bus.subscribe();
        for _ in 0..3 {
            bus.publish(CoreEvent::AgentState {
                agent_id: "a".into(),
            });
        }
        assert!(matches!(
            rx.recv().await,
            Err(broadcast::error::RecvError::Lagged(1))
        ));
        assert!(rx.recv().await.is_ok());
        assert!(rx.recv().await.is_ok());
    }

    #[tokio::test]
    async fn single_oversize_event_retained_alone() {
        let bus = EventBus::with_limits(1024, 100);
        let mut rx = bus.subscribe();
        bus.publish(CoreEvent::AgentState {
            agent_id: "a".into(),
        });
        bus.publish(big_stream("a", 500));
        // Older small event evicted; the oversize event itself is
        // retained and delivered after the lag report.
        assert!(matches!(
            rx.recv().await,
            Err(broadcast::error::RecvError::Lagged(1))
        ));
        assert!(matches!(
            rx.recv().await,
            Ok(CoreEvent::ProviderSubagent { .. })
        ));
    }

    #[test]
    fn indexed_poll_drains_retained_window_in_order() {
        // Cursor indexing must land on the exact retained events
        // after front eviction, not rescan or skip.
        let bus = EventBus::with_limits(4, EVENT_CHANNEL_BYTES_BUDGET);
        let mut rx = bus.subscribe();
        for i in 0..7 {
            bus.publish(CoreEvent::AgentState {
                agent_id: format!("a{i}"),
            });
        }
        assert!(matches!(
            rx.try_recv(),
            Err(broadcast::error::TryRecvError::Lagged(3))
        ));
        for i in 3..7 {
            assert_eq!(
                rx.try_recv().unwrap().agent_id(),
                Some(format!("a{i}").as_str())
            );
        }
        assert!(matches!(
            rx.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn closed_when_all_buses_dropped_and_drained() {
        let bus = EventBus::new();
        let mut rx = bus.subscribe();
        bus.publish(CoreEvent::AgentState {
            agent_id: "a".into(),
        });
        drop(bus);
        assert!(rx.recv().await.is_ok());
        assert!(matches!(
            rx.recv().await,
            Err(broadcast::error::RecvError::Closed)
        ));
    }

    #[tokio::test]
    async fn late_subscriber_starts_at_next_event() {
        let bus = EventBus::new();
        bus.publish(CoreEvent::AgentState {
            agent_id: "before".into(),
        });
        let mut rx = bus.subscribe();
        assert!(matches!(
            rx.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
        bus.publish(CoreEvent::AgentState {
            agent_id: "after".into(),
        });
        assert_eq!(rx.recv().await.unwrap().agent_id(), Some("after"));
        assert_eq!(bus.receiver_count(), 1);
        drop(rx);
        assert_eq!(bus.receiver_count(), 0);
    }
}
