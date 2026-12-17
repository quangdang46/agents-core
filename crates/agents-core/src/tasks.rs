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

/// Aggregate serialized-byte cap per recipient queue. Derived
/// from the daemon's 64 MiB per-connection outbound budget: a
/// whole-queue snapshot fan-out/list frame must fit that budget
/// with headroom for the envelope and other queued frames, so
/// admission stops at half of it (32 MiB). The depth cap alone
/// allowed 100 arbitrarily large prompts. Restored queues over
/// the cap are grandfathered (never dropped); only new admissions
/// are refused until the queue drains below the cap, and an
/// idempotent retry of an already-queued message still acks.
pub const MAX_QUEUE_BYTES: usize = 32 * 1024 * 1024;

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

impl ActiveTurnBehavior {
    /// Wire name (`queue` / `steer` / `interrupt`).
    pub fn as_str(self) -> &'static str {
        match self {
            ActiveTurnBehavior::Queue => "queue",
            ActiveTurnBehavior::Steer => "steer",
            ActiveTurnBehavior::Interrupt => "interrupt",
        }
    }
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
    /// Wire name (`agent` / `human` / `system`).
    pub fn as_str(self) -> &'static str {
        match self {
            MessageSenderKind::Agent => "agent",
            MessageSenderKind::Human => "human",
            MessageSenderKind::System => "system",
        }
    }

    pub fn default_behavior(self) -> ActiveTurnBehavior {
        match self {
            MessageSenderKind::Agent => ActiveTurnBehavior::Steer,
            MessageSenderKind::Human => ActiveTurnBehavior::Interrupt,
            MessageSenderKind::System => ActiveTurnBehavior::Queue,
        }
    }
}

/// A provider switch staged on a queued message: the target provider
/// plus the session settings to apply on it. Settings are
/// provider-specific, so an absent field means "drop the current
/// provider's value", never "carry it across".
///
/// Persisted as an object (`{"targetProvider": …, "model": …}`); the
/// reader also accepts the legacy bare-string form (`"codex"`), which
/// is how the divider was first stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSwitch {
    pub target_provider: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_option_id: Option<String>,
}

impl ProviderSwitch {
    pub fn new(target_provider: impl Into<String>) -> Self {
        ProviderSwitch {
            target_provider: target_provider.into(),
            model: None,
            mode_id: None,
            thinking_option_id: None,
        }
    }
}

impl<'de> Deserialize<'de> for ProviderSwitch {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct ProviderSwitchObject {
            #[serde(alias = "provider")]
            target_provider: String,
            #[serde(default)]
            model: Option<String>,
            #[serde(default)]
            mode_id: Option<String>,
            #[serde(default)]
            thinking_option_id: Option<String>,
        }
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum ProviderSwitchWire {
            // COMPAT(provider-switch-string): rows persisted before
            // the switch carried settings stored the bare target id.
            Target(String),
            Object(ProviderSwitchObject),
        }
        Ok(match ProviderSwitchWire::deserialize(deserializer)? {
            ProviderSwitchWire::Target(target_provider) => ProviderSwitch::new(target_provider),
            ProviderSwitchWire::Object(object) => ProviderSwitch {
                target_provider: object.target_provider,
                model: object.model,
                mode_id: object.mode_id,
                thinking_option_id: object.thinking_option_id,
            },
        })
    }
}

/// Session settings for a provider switch, without the target.
/// Absent fields drop the current provider's value (see
/// [`ProviderSwitch`]).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSwitchSettings {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_option_id: Option<String>,
}

impl ProviderSwitchSettings {
    pub fn into_switch(self, target_provider: impl Into<String>) -> ProviderSwitch {
        ProviderSwitch {
            target_provider: target_provider.into(),
            model: self.model,
            mode_id: self.mode_id,
            thinking_option_id: self.thinking_option_id,
        }
    }
}

/// How a provider switch is admitted to the queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ProviderSwitchBehavior {
    /// Append behind everything already queued.
    Queue,
    /// Insert right behind the items queued for the current
    /// provider (ahead of any staged switch and what follows it),
    /// so current-provider items dispatch first and the switch
    /// does not wait behind target-provider items.
    Direct,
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
    /// A provider switch staged on this message. The message is the
    /// queue divider: it shares a prompt with nothing, items ahead
    /// of it go to the current provider, it and what follows go to
    /// the target.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_switch: Option<ProviderSwitch>,
    /// Set while the message is being dispatched to the provider.
    #[serde(default)]
    pub dispatching: bool,
    /// A durable idempotency receipt (`agent_request_receipts`)
    /// was claimed for this message id; dispatch transitions it
    /// `admitted -> dispatching -> completed`. Messages without a
    /// client-supplied id carry no receipt.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub has_receipt: bool,
}

fn serialized_message_bytes(message: &QueuedMessage) -> usize {
    serde_json::to_vec(message)
        .map(|v| v.len())
        .unwrap_or(usize::MAX / 2)
}

/// One recipient's ordered queue.
#[derive(Debug, Default)]
pub struct MessageQueue {
    queue: VecDeque<QueuedMessage>,
    next_seq: u64,
    /// Held after Stop (or a refused turn start) until a direct prompt
    /// reopens the queue. Held messages are never dropped.
    held: bool,
    /// Running serialized-byte total, maintained on every
    /// mutation so admission never re-serializes the whole
    /// queue (quadratic when filling toward the byte cap).
    cached_bytes: usize,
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
    /// with different text or a different staged switch conflicts; the
    /// queue caps at 100.
    pub fn admit(&mut self, mut message: QueuedMessage) -> Result<()> {
        if !self.check_admissible(&message)? {
            return Ok(()); // idempotent retry: acknowledge again
        }
        self.next_seq = self.next_seq.checked_add(1).ok_or_else(|| {
            AgentsError::Other("queue sequence exhausted; refusing to wrap".into())
        })?;
        message.seq = self.next_seq;
        self.cached_bytes = self
            .cached_bytes
            .saturating_add(serialized_message_bytes(&message));
        self.queue.push_back(message);
        Ok(())
    }

    /// Admit a direct provider switch: insert it right behind the
    /// items queued for the current provider — everything ahead of
    /// the first staged switch — so those items dispatch to the
    /// current provider first and the switch then runs alone.
    /// Items behind an earlier staged switch belong to that switch's
    /// target and stay behind the direct switch. Sequences of the
    /// shifted tail are renumbered so `seq` order stays queue order
    /// (the store's `insert_before_id` allocation does the same).
    pub fn admit_direct_switch(&mut self, mut message: QueuedMessage) -> Result<()> {
        if !self.check_admissible(&message)? {
            return Ok(()); // idempotent retry: acknowledge again
        }
        let pos = self
            .queue
            .iter()
            .position(|m| m.provider_switch.is_some())
            .unwrap_or(self.queue.len());
        // Pre-check the whole renumbering before mutating any
        // queued seq: overflow fails closed with the queue intact.
        {
            let mut probe = match self.queue.get(pos) {
                Some(next) => next.seq,
                None => self.next_seq.checked_add(1).ok_or_else(|| {
                    AgentsError::Other("queue sequence exhausted; refusing to wrap".into())
                })?,
            };
            for queued in self.queue.iter().skip(pos) {
                probe = probe.checked_add(1).ok_or_else(|| {
                    AgentsError::Other("queue sequence exhausted; refusing to wrap".into())
                })?;
                if queued.seq >= probe {
                    probe = queued.seq;
                }
            }
        }
        let mut seq = match self.queue.get(pos) {
            Some(next) => next.seq,
            None => self.next_seq + 1,
        };
        message.seq = seq;
        for queued in self.queue.iter_mut().skip(pos) {
            seq += 1;
            if queued.seq < seq {
                queued.seq = seq;
            } else {
                seq = queued.seq;
            }
        }
        self.next_seq = self.next_seq.max(seq).max(message.seq);
        self.queue.insert(pos, message);
        self.cached_bytes = self.queue.iter().map(serialized_message_bytes).sum();
        Ok(())
    }

    /// Shared admission checks. `Ok(false)` is an idempotent retry
    /// of an already-queued message (same id, text, and switch).
    fn check_admissible(&self, message: &QueuedMessage) -> Result<bool> {
        if message.text.trim().is_empty() {
            return Err(AgentsError::InvalidConfig(
                "prompt must be non-empty".into(),
            ));
        }
        if let Some(existing) = self
            .queue
            .iter()
            .find(|m| m.message_id == message.message_id)
        {
            if existing.text != message.text || existing.provider_switch != message.provider_switch
            {
                return Err(AgentsError::DuplicateMessage(format!(
                    "messageId {} already queued with different text",
                    message.message_id
                )));
            }
            return Ok(false);
        }
        if self.queue.len() >= MAX_QUEUE_DEPTH {
            return Err(AgentsError::QueueFull {
                agent_id: String::new(),
                max: MAX_QUEUE_DEPTH,
            });
        }
        // Aggregate byte cap, after the idempotent-retry ack
        // above: a retry of an already-queued message never
        // re-charges, even in a grandfathered over-cap queue.
        if self
            .serialized_bytes()
            .saturating_add(serialized_message_bytes(message))
            > MAX_QUEUE_BYTES
        {
            return Err(AgentsError::QueueBytesExceeded {
                max_bytes: MAX_QUEUE_BYTES,
            });
        }
        Ok(true)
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
            if msg.dispatching {
                // A steer attempt owns this row right now; it must
                // not also dispatch as a batch (and nothing behind
                // it overtakes it).
                break;
            }
            if msg.provider_switch.is_some() && !batch.is_empty() {
                break; // switch divides the queue: ahead goes to the current provider
            }
            let mut msg = self.queue.pop_front().unwrap();
            self.cached_bytes = self
                .cached_bytes
                .saturating_sub(serialized_message_bytes(&msg));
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
            self.cached_bytes = self
                .cached_bytes
                .saturating_add(serialized_message_bytes(&msg));
            self.queue.push_front(msg);
        }
    }

    /// Withdraw one message by id (edit/cancel from the queue track).
    pub fn withdraw(&mut self, message_id: &str) -> Option<QueuedMessage> {
        let pos = self.queue.iter().position(|m| m.message_id == message_id)?;
        let removed = self.queue.remove(pos);
        if let Some(msg) = &removed {
            self.cached_bytes = self
                .cached_bytes
                .saturating_sub(serialized_message_bytes(msg));
        }
        removed
    }

    /// Position of one message by id, for rollback reinsertion.
    pub fn position(&self, message_id: &str) -> Option<usize> {
        self.queue.iter().position(|m| m.message_id == message_id)
    }

    /// Reinsert a withdrawn message at its old position (persist
    /// rollback). The position clamps to the current length.
    pub fn insert_at(&mut self, pos: usize, message: QueuedMessage) {
        let pos = pos.min(self.queue.len());
        self.cached_bytes = self
            .cached_bytes
            .saturating_add(serialized_message_bytes(&message));
        self.queue.insert(pos, message);
    }

    /// Mark/unmark one row as dispatching (a steer attempt in
    /// flight). Returns false when the id is not queued.
    pub fn set_dispatching(&mut self, message_id: &str, dispatching: bool) -> bool {
        match self.queue.iter_mut().find(|m| m.message_id == message_id) {
            Some(message) => {
                let before = serialized_message_bytes(message);
                message.dispatching = dispatching;
                let after = serialized_message_bytes(message);
                self.cached_bytes = self
                    .cached_bytes
                    .saturating_sub(before)
                    .saturating_add(after);
                true
            }
            None => false,
        }
    }

    /// Restamp one row's behaviour (promote as steer/interrupt).
    /// Returns the previous behaviour, or `None` when not queued.
    pub fn set_behavior(
        &mut self,
        message_id: &str,
        behavior: ActiveTurnBehavior,
    ) -> Option<ActiveTurnBehavior> {
        let message = self.queue.iter_mut().find(|m| m.message_id == message_id)?;
        let before = serialized_message_bytes(message);
        let previous = std::mem::replace(&mut message.behavior, behavior);
        let after = serialized_message_bytes(message);
        self.cached_bytes = self
            .cached_bytes
            .saturating_sub(before)
            .saturating_add(after);
        Some(previous)
    }

    /// Restore a persisted queue (restart recovery): items in
    /// dispatch order, held state preserved, sequence continues
    /// past the restored maximum.
    pub fn restore(items: Vec<QueuedMessage>, held: bool) -> Self {
        let next_seq = items.iter().map(|m| m.seq).max().unwrap_or(0);
        let cached_bytes = items.iter().map(serialized_message_bytes).sum();
        MessageQueue {
            queue: items.into(),
            next_seq,
            held,
            cached_bytes,
        }
    }

    pub fn peek_all(&self) -> Vec<&QueuedMessage> {
        self.queue.iter().collect()
    }

    /// Aggregate serialized size of the queued rows, the unit
    /// [`MAX_QUEUE_BYTES`] charges.
    pub fn serialized_bytes(&self) -> usize {
        self.cached_bytes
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
            has_receipt: false,
        }
    }

    #[test]
    fn cached_bytes_track_mutations() {
        let mut q = MessageQueue::new();
        q.admit(msg("m1", "hello")).unwrap();
        q.admit(msg("m2", "world!")).unwrap();
        let sum = |q: &MessageQueue| q.queue.iter().map(serialized_message_bytes).sum::<usize>();
        assert_eq!(q.serialized_bytes(), sum(&q));
        let batch = q.take_dispatch_batch().unwrap();
        assert_eq!(q.serialized_bytes(), sum(&q));
        q.return_batch(batch);
        assert_eq!(q.serialized_bytes(), sum(&q));
        q.set_dispatching("m1", true);
        q.set_behavior("m2", ActiveTurnBehavior::Steer);
        assert_eq!(q.serialized_bytes(), sum(&q));
        q.withdraw("m1").unwrap();
        assert_eq!(q.serialized_bytes(), sum(&q));
        q.insert_at(0, msg("m3", "again"));
        assert_eq!(q.serialized_bytes(), sum(&q));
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
    fn queue_seq_exhaustion_fails_closed() {
        let mut q = MessageQueue::new();
        q.next_seq = u64::MAX;
        assert!(q.admit(msg("m1", "hello")).is_err());
        assert_eq!(q.len(), 0);
        assert_eq!(q.next_seq, u64::MAX);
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
        sw.provider_switch = Some(ProviderSwitch::new("codex"));
        q.admit(sw).unwrap();
        q.admit(msg("m3", "after")).unwrap();
        let batch = q.take_dispatch_batch().unwrap();
        assert_eq!(batch.len(), 1); // only m1: ahead of the switch
        let batch = q.take_dispatch_batch().unwrap();
        assert_eq!(batch.len(), 1); // the switch, alone
        assert_eq!(
            batch[0]
                .provider_switch
                .as_ref()
                .map(|s| s.target_provider.as_str()),
            Some("codex")
        );
        // What follows the switch is its own batch, never joined
        // with the switch prompt.
        let batch = q.take_dispatch_batch().unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].message_id, "m3");
    }

    #[test]
    fn provider_switch_serde_object_and_string_compat() {
        let switch = ProviderSwitch {
            target_provider: "codex".into(),
            model: Some("gpt-x".into()),
            mode_id: Some("plan".into()),
            thinking_option_id: Some("high".into()),
        };
        let value = serde_json::to_value(&switch).unwrap();
        assert_eq!(value["targetProvider"], "codex");
        assert_eq!(value["model"], "gpt-x");
        assert_eq!(value["modeId"], "plan");
        assert_eq!(value["thinkingOptionId"], "high");
        assert_eq!(
            serde_json::from_value::<ProviderSwitch>(value).unwrap(),
            switch
        );
        // Legacy bare-string form reads as a target-only switch.
        assert_eq!(
            serde_json::from_value::<ProviderSwitch>(serde_json::json!("codex")).unwrap(),
            ProviderSwitch::new("codex")
        );
        // A queued message carrying the legacy form reads too.
        let queued: QueuedMessage = serde_json::from_value(serde_json::json!({
            "messageId": "m1",
            "text": "go",
            "sender": "human",
            "behavior": "queue",
            "seq": 1,
            "providerSwitch": "codex",
        }))
        .unwrap();
        assert_eq!(queued.provider_switch, Some(ProviderSwitch::new("codex")));
    }

    #[test]
    fn direct_switch_inserts_behind_current_provider_items() {
        let mut q = MessageQueue::new();
        q.admit(msg("m1", "one")).unwrap();
        q.admit(msg("m2", "two")).unwrap();
        let mut staged = msg("m3", "switch later");
        staged.provider_switch = Some(ProviderSwitch::new("codex"));
        q.admit(staged).unwrap();
        q.admit(msg("m4", "for codex")).unwrap();
        let mut direct = msg("m5", "switch now");
        direct.provider_switch = Some(ProviderSwitch::new("pi"));
        q.admit_direct_switch(direct).unwrap();
        let order: Vec<(&str, u64)> = q
            .peek_all()
            .iter()
            .map(|m| (m.message_id.as_str(), m.seq))
            .collect();
        assert_eq!(
            order.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            vec!["m1", "m2", "m5", "m3", "m4"]
        );
        // seq order is queue order after the insertion shift.
        assert!(order.windows(2).all(|w| w[0].1 < w[1].1), "{order:?}");
        // Dispatch: current-provider items first, then the direct
        // switch alone.
        let batch = q.take_dispatch_batch().unwrap();
        assert_eq!(
            batch
                .iter()
                .map(|m| m.message_id.as_str())
                .collect::<Vec<_>>(),
            vec!["m1", "m2"]
        );
        let batch = q.take_dispatch_batch().unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].message_id, "m5");
    }

    #[test]
    fn duplicate_id_with_different_switch_conflicts() {
        let mut q = MessageQueue::new();
        let mut sw = msg("m1", "go");
        sw.provider_switch = Some(ProviderSwitch::new("codex"));
        q.admit(sw.clone()).unwrap();
        q.admit(sw).unwrap(); // idempotent retry
        let mut other = msg("m1", "go");
        other.provider_switch = Some(ProviderSwitch::new("pi"));
        assert!(matches!(
            q.admit(other),
            Err(AgentsError::DuplicateMessage(_))
        ));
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

    fn msg_of_serialized_len(id: &str, target: usize) -> QueuedMessage {
        let overhead = serialized_message_bytes(&msg(id, "x")) - 1;
        msg(id, &"x".repeat(target - overhead))
    }

    #[test]
    fn aggregate_byte_cap_refuses_past_32mib() {
        let mut q = MessageQueue::new();
        // Two rows that together fit exactly at the cap admit.
        q.admit(msg_of_serialized_len("a", MAX_QUEUE_BYTES / 2))
            .unwrap();
        q.admit(msg_of_serialized_len("b", MAX_QUEUE_BYTES / 2))
            .unwrap();
        assert_eq!(q.serialized_bytes(), MAX_QUEUE_BYTES);
        // One more byte of queue is refused, queue unchanged.
        let err = q.admit(msg("c", "x")).unwrap_err();
        assert!(
            matches!(err, AgentsError::QueueBytesExceeded { max_bytes } if max_bytes == MAX_QUEUE_BYTES),
            "unexpected: {err}"
        );
        assert_eq!(q.len(), 2);
        // A single message over the whole cap is refused too.
        let mut q2 = MessageQueue::new();
        assert!(q2
            .admit(msg_of_serialized_len("big", MAX_QUEUE_BYTES + 1))
            .is_err());
        assert!(q2.is_empty());
    }

    #[test]
    fn grandfathered_restore_acks_retry_but_refuses_new() {
        // Persisted before the cap (or by another writer): restore
        // keeps every row, an idempotent retry still acks, and
        // only new admissions are refused until it drains.
        let big = msg_of_serialized_len("a", MAX_QUEUE_BYTES + 1024);
        let mut q = MessageQueue::restore(vec![big.clone()], false);
        assert_eq!(q.len(), 1);
        q.admit(big).unwrap(); // retry ack, no double-charge
        assert_eq!(q.len(), 1);
        assert!(matches!(
            q.admit(msg("b", "x")).unwrap_err(),
            AgentsError::QueueBytesExceeded { .. }
        ));
        // Draining below the cap reopens admission.
        assert!(q.withdraw("a").is_some());
        q.admit(msg("b", "x")).unwrap();
    }
}
