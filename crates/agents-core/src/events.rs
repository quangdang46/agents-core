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
/// Queued-byte budget for the event ring, charged on retained
/// event size (per node). 64 MiB is the scale the daemon outbound, turn-event,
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

/// Retained-size charge for one event, per node (see
/// `crate::provider::retained_len_capped`): serialized length
/// undercounted a dense subagent/background-work `Value` by
/// an order of magnitude, so the ring could pin far past its
/// byte budget. Capped at the budget: a single event over it
/// charges the `budget + 1` sentinel and is retained alone.
fn event_bytes(event: &CoreEvent) -> usize {
    // `CoreEvent` itself is not `Serialize`; charge the id
    // plus the payload each variant retains. The match is
    // exhaustive so a new payload variant cannot silently
    // charge as a bare id.
    use crate::provider::retained_len_capped;
    match event {
        CoreEvent::AgentStream { agent_id, event } => {
            retained_len_capped(agent_id, EVENT_CHANNEL_BYTES_BUDGET)
                .saturating_add(crate::provider::stream_event_retained_len_capped(
                    event,
                    EVENT_CHANNEL_BYTES_BUDGET,
                ))
                .min(EVENT_CHANNEL_BYTES_BUDGET + 1)
        }
        CoreEvent::ProviderSubagent { agent_id, event } => {
            retained_len_capped(&(agent_id, event), EVENT_CHANNEL_BYTES_BUDGET)
        }
        CoreEvent::BackgroundWork { agent_id, items } => {
            retained_len_capped(&(agent_id, items), EVENT_CHANNEL_BYTES_BUDGET)
        }
        CoreEvent::WorkspaceGitStatus {
            workspace_id,
            status,
        } => retained_len_capped(&(workspace_id, status), EVENT_CHANNEL_BYTES_BUDGET),
        CoreEvent::Attention { agent_id, reason } => {
            retained_len_capped(&(agent_id, reason), EVENT_CHANNEL_BYTES_BUDGET)
        }
        CoreEvent::TimelineRetirement {
            agent_id,
            retire_from_seq,
            seq,
        } => retained_len_capped(
            &(agent_id, retire_from_seq, seq),
            EVENT_CHANNEL_BYTES_BUDGET,
        ),
        CoreEvent::AgentState { agent_id }
        | CoreEvent::AgentRemoved { agent_id }
        | CoreEvent::QueueChanged { agent_id } => {
            retained_len_capped(agent_id, EVENT_CHANNEL_BYTES_BUDGET)
        }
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
/// event, like `broadcast::Sender::subscribe`. Publishing with
/// no receivers advances the sequence without charging or
/// retaining the event (and drops any ring left behind by the
/// last receiver): a later subscriber neither replays it nor
/// is told it lagged behind it.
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
    /// never blocks and never fails when nobody listens: with no
    /// receivers the sequence still advances (so a subscriber
    /// created later starts after this event, with no replay and
    /// no lag report for it), but the event is neither charged
    /// against the byte budget nor retained, and any ring the
    /// last receiver left behind is dropped instead of pinning
    /// its bytes until some future publish evicts them.
    pub fn publish(&self, event: CoreEvent) -> usize {
        // Peek before charging: `event_bytes` walks the payload,
        // which is wasted work when nobody can receive it. The
        // receiver count is rechecked under the lock after
        // charging, since the last receiver may drop meanwhile.
        {
            let mut state = self.shared.state.lock().unwrap();
            if state.receiver_count == 0 {
                state.next_seq += 1;
                let stale = std::mem::take(&mut state.events);
                state.queued_bytes = 0;
                drop(state);
                drop(stale);
                return 0;
            }
        }
        let bytes = event_bytes(&event);
        let (receivers, stale) = {
            let mut state = self.shared.state.lock().unwrap();
            if state.receiver_count == 0 {
                state.next_seq += 1;
                let stale = std::mem::take(&mut state.events);
                state.queued_bytes = 0;
                (0, stale)
            } else {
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
                (state.receiver_count, VecDeque::new())
            }
        };
        // Dropped outside the lock: freeing a retained ring can
        // deallocate large payloads.
        drop(stale);
        if receivers > 0 {
            self.shared.notify.notify_waiters();
        }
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
    /// Poll for the next event as the ring's shared `Arc`, so a
    /// caller that may discard it (see [`AgentSubscription`])
    /// filters before paying for a deep clone of a potentially
    /// large payload. The cursor advances only when an event
    /// (or a lag report) is handed back.
    fn poll_arc(&mut self) -> Result<Option<Arc<CoreEvent>>, broadcast::error::RecvError> {
        let state = self.shared.state.lock().unwrap();
        if let Some((oldest, _, _)) = state.events.front() {
            if self.cursor < *oldest {
                let lagged = *oldest - self.cursor;
                self.cursor = *oldest;
                return Err(broadcast::error::RecvError::Lagged(lagged));
            }
            // Seqs are contiguous from `oldest` (publish assigns
            // next_seq, eviction pops the front, and a
            // no-receiver publish clears the ring), so the cursor
            // indexes directly instead of scanning the ring on
            // every poll.
            let index = usize::try_from(self.cursor - *oldest).unwrap_or(usize::MAX);
            match state.events.get(index) {
                Some((seq, event, _)) if *seq == self.cursor => {
                    let event = event.clone();
                    self.cursor += 1;
                    Ok(Some(event))
                }
                _ if state.sender_count == 0 => Err(broadcast::error::RecvError::Closed),
                _ => Ok(None),
            }
        } else if self.cursor < state.next_seq {
            // The ring was cleared past this cursor (a
            // no-receiver publish after the last other receiver
            // dropped cannot strand a live cursor this way, but
            // report the gap as lag rather than waiting forever
            // for a seq that will never be retained).
            let lagged = state.next_seq - self.cursor;
            self.cursor = state.next_seq;
            Err(broadcast::error::RecvError::Lagged(lagged))
        } else if state.sender_count == 0 {
            Err(broadcast::error::RecvError::Closed)
        } else {
            Ok(None)
        }
    }

    fn poll(&mut self) -> Result<Option<CoreEvent>, broadcast::error::RecvError> {
        // Clone the (potentially large) event itself after
        // `poll_arc` has dropped the lock, so publishers/other
        // receivers are not stalled behind it.
        Ok(self.poll_arc()?.map(|event| (*event).clone()))
    }

    async fn recv_arc(&mut self) -> Result<Arc<CoreEvent>, broadcast::error::RecvError> {
        loop {
            let shared = self.shared.clone();
            let notified = shared.notify.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            match self.poll_arc() {
                Ok(Some(event)) => return Ok(event),
                Ok(None) => notified.await,
                Err(error) => return Err(error),
            }
        }
    }

    pub async fn recv(&mut self) -> Result<CoreEvent, broadcast::error::RecvError> {
        Ok((*self.recv_arc().await?).clone())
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
            // Filter on the shared Arc: a non-matching event is
            // discarded without the deep clone every other
            // agent's subscription would otherwise pay for it.
            // Lag/closed propagate unchanged.
            let event = self.rx.recv_arc().await?;
            if event.agent_id() == Some(self.agent_id.as_str()) {
                return Ok((*event).clone());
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
        assert_eq!(bus.queued_bytes(), 0, "no receiver: nothing retained");
    }

    #[tokio::test]
    async fn publish_without_receivers_no_charge_no_replay_no_lag() {
        let bus = EventBus::with_limits(1024, 250);
        // Oversize for the budget, but with no receiver it is
        // neither charged nor retained, however often published.
        for _ in 0..3 {
            assert_eq!(bus.publish(big_stream("a", 500)), 0);
        }
        assert_eq!(bus.queued_bytes(), 0);
        // The sequence advanced past those events, so a later
        // subscriber starts after them: no replay, and no lag
        // report for events it never could have received.
        let mut rx = bus.subscribe();
        assert!(matches!(
            rx.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
        bus.publish(CoreEvent::AgentState {
            agent_id: "after".into(),
        });
        assert_eq!(rx.recv().await.unwrap().agent_id(), Some("after"));
    }

    #[tokio::test]
    async fn publish_after_last_receiver_drops_clears_retained_ring() {
        let bus = EventBus::new();
        let rx = bus.subscribe();
        bus.publish(big_stream("a", 500));
        assert!(bus.queued_bytes() > 0);
        drop(rx);
        // Nobody can receive the retained ring now; the next
        // publish drops it instead of pinning its bytes, and
        // retains nothing of its own.
        assert_eq!(bus.publish(big_stream("a", 500)), 0);
        assert_eq!(bus.queued_bytes(), 0);
        let mut rx = bus.subscribe();
        assert!(matches!(
            rx.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
        bus.publish(CoreEvent::AgentState {
            agent_id: "after".into(),
        });
        assert_eq!(rx.recv().await.unwrap().agent_id(), Some("after"));
    }

    #[test]
    fn closed_without_replay_after_no_receiver_publish() {
        let bus = EventBus::new();
        bus.publish(CoreEvent::AgentState {
            agent_id: "before".into(),
        });
        let mut rx = bus.subscribe();
        drop(bus);
        assert!(matches!(
            rx.try_recv(),
            Err(broadcast::error::TryRecvError::Closed)
        ));
    }

    #[test]
    fn poll_arc_shares_the_retained_event() {
        // Both receivers get the ring's Arc itself; the deep
        // clone happens only in `poll`/`recv` (or, for an agent
        // subscription, only after the filter matches).
        let bus = EventBus::new();
        let mut rx1 = bus.subscribe();
        let mut rx2 = bus.subscribe();
        bus.publish(big_stream("a", 500));
        let first = rx1.poll_arc().unwrap().unwrap();
        let second = rx2.poll_arc().unwrap().unwrap();
        assert!(Arc::ptr_eq(&first, &second));
    }

    #[tokio::test]
    async fn agent_subscription_lag_then_resume_then_closed() {
        let bus = EventBus::with_limits(2, EVENT_CHANNEL_BYTES_BUDGET);
        let mut sub = bus.subscribe_agent("a1");
        // Capacity 2: the third publish evicts the first, which
        // the subscription had not read (matching or not, lag is
        // reported, then it resumes at the oldest retained).
        bus.publish(CoreEvent::AgentState {
            agent_id: "other".into(),
        });
        bus.publish(CoreEvent::AgentState {
            agent_id: "a1".into(),
        });
        bus.publish(CoreEvent::AgentState {
            agent_id: "a1".into(),
        });
        assert!(matches!(
            sub.recv().await,
            Err(broadcast::error::RecvError::Lagged(1))
        ));
        assert_eq!(sub.recv().await.unwrap().agent_id(), Some("a1"));
        assert_eq!(sub.recv().await.unwrap().agent_id(), Some("a1"));
        drop(bus);
        assert!(matches!(
            sub.recv().await,
            Err(broadcast::error::RecvError::Closed)
        ));
    }

    #[tokio::test]
    async fn agent_subscription_closed_after_filtering_nonmatching() {
        let bus = EventBus::new();
        let mut sub = bus.subscribe_agent("a1");
        bus.publish(CoreEvent::AgentState {
            agent_id: "other".into(),
        });
        drop(bus);
        // The non-matching event is consumed by the filter and
        // the close surfaces instead of waiting for a match
        // that can no longer arrive.
        assert!(matches!(
            sub.recv().await,
            Err(broadcast::error::RecvError::Closed)
        ));
    }

    fn big_stream(agent: &str, text_len: usize) -> CoreEvent {
        CoreEvent::ProviderSubagent {
            agent_id: agent.into(),
            event: serde_json::json!({ "text": "x".repeat(text_len) }),
        }
    }

    #[tokio::test]
    async fn byte_budget_evicts_oldest_and_reports_lagged() {
        // ~553 retained bytes per event, 1200-byte budget: the
        // third publish evicts the first.
        let bus = EventBus::with_limits(1024, 1200);
        let mut rx = bus.subscribe();
        bus.publish(big_stream("a", 100));
        bus.publish(big_stream("a", 100));
        bus.publish(big_stream("a", 100));
        assert!(bus.queued_bytes() <= 1200, "queued {}", bus.queued_bytes());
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
    async fn dense_value_event_charges_retained_not_serialized() {
        // 10k zeros serialize to ~20 KiB but retain ~640 KiB
        // of node slots: two such events cannot share a
        // 700 KiB ring even though their serialized form fits
        // many times over.
        let dense = || CoreEvent::ProviderSubagent {
            agent_id: "a".into(),
            event: serde_json::Value::Array(vec![serde_json::Value::from(0); 10_000]),
        };
        assert!(event_bytes(&dense()) >= 10_000 * 64);
        let bus = EventBus::with_limits(1024, 700 * 1024);
        let mut rx = bus.subscribe();
        bus.publish(dense());
        bus.publish(dense());
        assert!(
            matches!(rx.recv().await, Err(broadcast::error::RecvError::Lagged(1))),
            "first dense event evicted by retained charge"
        );
        assert!(rx.recv().await.is_ok());
        // Background-work items charge the same way.
        let work = CoreEvent::BackgroundWork {
            agent_id: "a".into(),
            items: Some(vec![serde_json::Value::Array(vec![
                serde_json::Value::Null;
                10_000
            ])]),
        };
        assert!(event_bytes(&work) >= 10_000 * 64);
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
