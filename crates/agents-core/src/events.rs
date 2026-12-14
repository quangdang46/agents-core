//! Event bus: the core's fan-out for agent state and stream events.
//!
//! Ports the `AgentManager.subscribe` → `AgentManagerEvent` surface from
//! `docs/paseo-core-boundary.md`:
//! `agent_state`, `agent_removed`, `agent_stream`, `timeline_retirement`,
//! `provider_subagent`, `background_work`.
//! Subscribers receive a broadcast channel; slow subscribers lag (and are
//! told so) rather than blocking the core.

use crate::provider::AgentStreamEvent;
use tokio::sync::broadcast;

pub const EVENT_CHANNEL_CAPACITY: usize = 1024;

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

/// Broadcast event bus.
#[derive(Debug, Clone)]
pub struct EventBus {
    tx: broadcast::Sender<CoreEvent>,
}

impl Default for EventBus {
    fn default() -> Self {
        EventBus::new()
    }
}

impl EventBus {
    pub fn new() -> Self {
        let (tx, _) = broadcast::channel(EVENT_CHANNEL_CAPACITY);
        EventBus { tx }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<CoreEvent> {
        self.tx.subscribe()
    }

    /// Subscribe to events for one agent only. The returned receiver
    /// yields only matching events (filtering happens at receive time;
    /// lagged messages surface as `RecvError::Lagged`).
    pub fn subscribe_agent(&self, agent_id: impl Into<String>) -> AgentSubscription {
        AgentSubscription {
            agent_id: agent_id.into(),
            rx: self.tx.subscribe(),
        }
    }

    /// Publish an event. Returns the number of receivers that saw it.
    /// Publishing never blocks and never fails when nobody listens.
    pub fn publish(&self, event: CoreEvent) -> usize {
        self.tx.send(event).unwrap_or(0)
    }

    pub fn receiver_count(&self) -> usize {
        self.tx.receiver_count()
    }
}

/// A filtered subscription for a single agent.
pub struct AgentSubscription {
    agent_id: String,
    rx: broadcast::Receiver<CoreEvent>,
}

impl AgentSubscription {
    pub async fn recv(&mut self) -> std::result::Result<CoreEvent, broadcast::error::RecvError> {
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
}
