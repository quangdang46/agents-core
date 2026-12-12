//! Tasks and the per-agent message queue.
//!
//! Port from the TS daemon:
//! * agent message queue — `packages/server/src/server/agent/agent-messages/`
//!   and `docs/agent-lifecycle.md` ("The queue track"): one ordered queue
//!   per recipient, behaviours `queue` / `steer` / `interrupt`, Stop holds
//!   (never drops) queued messages, max 100 messages, a message is saved
//!   before its receipt is sent, `messageId` dedupe/conflict.

use crate::error::{AgentsError, Result};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;

/// Max queued messages per recipient (see `docs/agent-lifecycle.md`).
pub const MAX_QUEUE_DEPTH: usize = 100;

// ---------------------------------------------------------------------------
// Message queue
// ---------------------------------------------------------------------------

/// How a message is delivered relative to a running turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ActiveTurnBehavior {
    /// Wait for the running/starting turn to settle, then deliver.
    Queue,
    /// Enter the running turn without cutting it (falls back to `Queue`
    /// when the provider cannot steer).
    Steer,
    /// Replace the running turn.
    Interrupt,
}

/// Who sent the message (decides the default behaviour; see
/// `docs/agent-lifecycle.md`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MessageSenderKind {
    /// Sent by another agent (default `steer`).
    Agent,
    /// Sent by a person / CLI / plugin / Hub (default `interrupt`).
    Human,
    /// System (finish notification, change-request update…).
    System,
}

impl MessageSenderKind {
    pub fn default_behavior(self) -> ActiveTurnBehavior {
        match self {
            MessageSenderKind::Agent => ActiveTurnBehavior::Steer,
            MessageSenderKind::Human => ActiveTurnBehavior::Interrupt,
            MessageSenderKind::System => ActiveTurnBehavior::Queue,
        }
    }
}

/// One queued message.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueuedMessage {
    /// Client-supplied idempotency key; retries with the same id are
    /// acknowledged again, a different payload under the same id conflicts.
    pub message_id: String,
    pub text: String,
    pub sender: MessageSenderKind,
    pub behavior: ActiveTurnBehavior,
    /// Monotonic sequence within the recipient's queue.
    pub seq: u64,
    /// A provider switch staged on this message (target provider id).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_switch: Option<String>,
    /// Set while the message is being dispatched to the provider.
    #[serde(default)]
    pub dispatching: bool,
}

/// One recipient's ordered queue.
#[derive(Debug, Default)]
pub struct MessageQueue {
    queue: VecDeque<QueuedMessage>,
    next_seq: u64,
    /// Held after Stop (or a refused turn start) until a direct prompt
    /// reopens the queue. Held messages are never dropped.
    held: bool,
}

impl MessageQueue {
    pub fn new() -> Self {
        MessageQueue::default()
    }

    pub fn len(&self) -> usize {
        self.queue.len()
    }

    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    pub fn is_held(&self) -> bool {
        self.held
    }

    /// Admit a message. Empty text is refused; a duplicate `message_id`
    /// with different text conflicts; the queue caps at 100.
    pub fn admit(&mut self, mut message: QueuedMessage) -> Result<()> {
        if message.text.trim().is_empty() {
            return Err(AgentsError::Other("cannot queue an empty message".into()));
        }
        if let Some(existing) = self
            .queue
            .iter()
            .find(|m| m.message_id == message.message_id)
        {
            if existing.text != message.text {
                return Err(AgentsError::DuplicateMessage(format!(
                    "messageId {} already queued with different text",
                    message.message_id
                )));
            }
            return Ok(()); // idempotent retry: acknowledge again
        }
        if self.queue.len() >= MAX_QUEUE_DEPTH {
            return Err(AgentsError::QueueFull {
                agent_id: String::new(),
                max: MAX_QUEUE_DEPTH,
            });
        }
        self.next_seq += 1;
        message.seq = self.next_seq;
        self.queue.push_back(message);
        Ok(())
    }

    /// Hold the queue (Stop): messages stay, dispatch pauses.
    pub fn hold(&mut self) {
        self.held = true;
    }

    /// Reopen a held queue (direct prompt, explicit Send now, new message).
    pub fn reopen(&mut self) {
        self.held = false;
    }

    /// Take the next batch to dispatch: everything up to (but excluding) a
    /// staged provider switch, or the whole queue when no switch is staged.
    /// Returns `None` while held or empty.
    pub fn take_dispatch_batch(&mut self) -> Option<Vec<QueuedMessage>> {
        if self.held || self.queue.is_empty() {
            return None;
        }
        let mut batch = Vec::new();
        while let Some(msg) = self.queue.front() {
            if msg.provider_switch.is_some() && !batch.is_empty() {
                break; // switch divides the queue: ahead goes to the current provider
            }
            let mut msg = self.queue.pop_front().unwrap();
            msg.dispatching = true;
            let is_switch = msg.provider_switch.is_some();
            batch.push(msg);
            if is_switch {
                break;
            }
        }
        Some(batch)
    }

    /// Return a failed batch to the front of the queue (transient failure:
    /// busy turn, run-start timeout, …). Order is preserved.
    pub fn return_batch(&mut self, mut batch: Vec<QueuedMessage>) {
        batch.reverse();
        for mut msg in batch {
            msg.dispatching = false;
            self.queue.push_front(msg);
        }
    }

    /// Withdraw one message by id (edit/cancel from the queue track).
    pub fn withdraw(&mut self, message_id: &str) -> Option<QueuedMessage> {
        let pos = self.queue.iter().position(|m| m.message_id == message_id)?;
        self.queue.remove(pos)
    }

    pub fn peek_all(&self) -> Vec<&QueuedMessage> {
        self.queue.iter().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn msg(id: &str, text: &str) -> QueuedMessage {
        QueuedMessage {
            message_id: id.into(),
            text: text.into(),
            sender: MessageSenderKind::Human,
            behavior: ActiveTurnBehavior::Queue,
            seq: 0,
            provider_switch: None,
            dispatching: false,
        }
    }

    #[test]
    fn queue_admit_dedupe_and_cap() {
        let mut q = MessageQueue::new();
        q.admit(msg("m1", "hello")).unwrap();
        q.admit(msg("m1", "hello")).unwrap(); // idempotent retry
        assert_eq!(q.len(), 1);
        assert!(matches!(
            q.admit(msg("m1", "different")),
            Err(AgentsError::DuplicateMessage(_))
        ));
        assert!(q.admit(msg("m2", "   ")).is_err()); // empty refused
    }

    #[test]
    fn queue_hold_and_reopen() {
        let mut q = MessageQueue::new();
        q.admit(msg("m1", "hello")).unwrap();
        q.hold();
        assert!(q.take_dispatch_batch().is_none());
        assert_eq!(q.len(), 1); // held, not dropped
        q.reopen();
        let batch = q.take_dispatch_batch().unwrap();
        assert_eq!(batch.len(), 1);
        assert!(batch[0].dispatching);
    }

    #[test]
    fn queue_switch_divides_batch() {
        let mut q = MessageQueue::new();
        q.admit(msg("m1", "one")).unwrap();
        let mut sw = msg("m2", "switch to codex");
        sw.provider_switch = Some("codex".into());
        q.admit(sw).unwrap();
        q.admit(msg("m3", "after")).unwrap();
        let batch = q.take_dispatch_batch().unwrap();
        assert_eq!(batch.len(), 1); // only m1: ahead of the switch
        let batch = q.take_dispatch_batch().unwrap();
        assert_eq!(batch.len(), 1); // the switch, alone
        assert_eq!(batch[0].provider_switch.as_deref(), Some("codex"));
    }

    #[test]
    fn queue_failed_batch_returns_in_order() {
        let mut q = MessageQueue::new();
        q.admit(msg("m1", "one")).unwrap();
        q.admit(msg("m2", "two")).unwrap();
        let batch = q.take_dispatch_batch().unwrap();
        q.return_batch(batch);
        assert_eq!(
            q.peek_all()
                .iter()
                .map(|m| m.message_id.as_str())
                .collect::<Vec<_>>(),
            vec!["m1", "m2"]
        );
    }

    #[test]
    fn sender_default_behaviors() {
        assert_eq!(
            MessageSenderKind::Agent.default_behavior(),
            ActiveTurnBehavior::Steer
        );
        assert_eq!(
            MessageSenderKind::Human.default_behavior(),
            ActiveTurnBehavior::Interrupt
        );
    }
}
